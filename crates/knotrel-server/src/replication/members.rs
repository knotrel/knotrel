//! Leading a replicated graph: from the claim to its writes, and who must
//! confirm them ([ADR 0038] decision 6, [ADR 0041] decisions 4 and 6,
//! [ADR 0056] decisions 4 and 5).
//!
//! A graph that this node claims and that has replicas answers nothing until
//! its writes commit through [`Commits`], and until the leader knows that its
//! whole log is committed. Then one task per graph changes the in-sync set in
//! etcd: a replica that has caught up joins, one that lags or lost its copy
//! leaves.
//!
//! [ADR 0038]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0038-per-graph-replication-protocol.md
//! [ADR 0041]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0041-replica-lifecycle-and-placement.md
//! [ADR 0056]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0056-replicated-commits-and-the-turn.md

use std::sync::Arc;
use std::time::{Duration, Instant};

use knotrel_cluster::{
    CatalogEntry, Conflict, ControlPlaneError, Epoch, GraphId, GraphState as CatalogState,
    ReplicaAck, ReplicaSet, ReplicaSetChange, Versioned,
};

use knotrel_runtime::{CommitGate as _, GraphHandle, TenantId};
use knotrel_storage::backup::BackupKind;
use knotrel_storage::wal::CommitPosition;

use super::AckLevel;
use super::commit::Commits;
use super::leader::{Change, InSyncSet, Leader};
use super::serve::{Led, leads};
use crate::ServerConfig;
use crate::backup::replace::current_graph;
use crate::cluster::{ClusterNode, audit};
use crate::service::{GraphState, Service, WeakService};

/// How often the members of a graph are checked.
const EVERY: Duration = Duration::from_millis(200);

/// The pause before a graph that could not be led is tried again.
const RETRY: Duration = Duration::from_secs(1);

/// How long an unloaded graph may take to load.
const LOAD: Duration = Duration::from_secs(600);

/// What a leader knows of the commit position when it starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Start {
    /// Replication has just been turned on: every record of the graph was
    /// committed by this node alone.
    Enabled,
    /// The graph had replicas before this claim: its last records may never
    /// have been committed.
    Claimed,
    /// This node was a replica until this claim, and had learned that
    /// everything up to this position is committed.
    Promoted(CommitPosition),
}

/// Starts leading the replicated graphs that this node claims, in cluster
/// mode with background tasks.
pub(crate) fn start(service: &Service, config: &ServerConfig) {
    if !service.cluster().is_some_and(ClusterNode::runs_background) {
        return;
    }
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(run(service.downgrade(), config.clone()));
    }
}

/// Leads each graph that this node claimed.
async fn run(service: WeakService, config: ServerConfig) {
    loop {
        let Some(service) = service.upgrade() else {
            return;
        };
        let cluster = service.cluster().expect("only a cluster has replicas");
        for (graph, epoch, known) in cluster.leading().to_lead() {
            let start = known.map_or(Start::Claimed, Start::Promoted);
            match lead_claimed(&service, cluster, &config, &graph, epoch, start).await {
                Ok(()) => cluster.leading().settled(&graph, epoch),
                Err(reason) => {
                    if cluster.leading().failed(&graph, epoch) {
                        tracing::error!(
                            graph_id = graph.as_str(),
                            reason,
                            "a replicated graph cannot be led; it answers nothing, and this node keeps trying"
                        );
                    }
                }
            }
        }
        let claims = Arc::clone(cluster.leading());
        drop(service);
        // Also without news: a graph that failed is tried again, and the
        // task ends with the service.
        let _ = tokio::time::timeout(RETRY, claims.news()).await;
    }
}

async fn lead_claimed(
    service: &Service,
    cluster: &ClusterNode,
    config: &ServerConfig,
    graph: &GraphId,
    epoch: Epoch,
    mut start: Start,
) -> Result<(), String> {
    let entry = cluster.entry(graph.clone()).await;
    let entry = entry.map_err(|error| error.to_string())?;
    let Some(entry) = entry.filter(|entry| {
        cluster.owns_entry(&entry.value) && entry.value.state != CatalogState::Deleting
    }) else {
        // Gone, going, or another node's: there is nothing to lead.
        return Ok(());
    };
    if entry.value.epoch != epoch {
        // A later claim is on its way.
        return Ok(());
    }
    let tenant = crate::cluster::runtime_tenant(&entry.value.tenant);
    let handle = crate::graphs::graph_id(graph.as_str())
        .and_then(|id| service.runtime().get(&tenant, &id).ok());
    if let Some(handle) = handle.filter(GraphHandle::is_failed) {
        // Its log closes with the last user of the earlier leadership.
        if let Some(commit) = cluster.leading().remove(graph) {
            start = Start::Promoted(commit);
        }
        read_again(cluster, config, &tenant, handle).await?;
    }
    lead(service, cluster, &entry, start).await
}

/// Reads a graph that failed again from its files, as a restart would. A
/// commit that ended without its replicas fails the graph: the log has
/// records that the state does not (ADR 0056 decision 5).
async fn read_again(
    cluster: &ClusterNode,
    config: &ServerConfig,
    tenant: &TenantId,
    handle: GraphHandle<GraphState>,
) -> Result<(), String> {
    let data_dir = cluster.data_dir().clone();
    let graph = current_graph(data_dir.catalog(), &handle, tenant, BackupKind::Durable)
        .map_err(|_| "the local catalog does not have the graph")?;
    let settings = crate::persistence::settings(config, &graph)?;
    let config = config.clone();
    let id = handle.id().clone();
    let rebuilt = tokio::task::spawn_blocking(move || {
        handle.rebuild_failed(|state| {
            state.close_failed().map_err(|error| error.to_string())?;
            *state = crate::durable::open(&graph, &settings, &config)?;
            Ok::<_, String>(())
        })
    });
    rebuilt
        .await
        .map_err(|error| error.to_string())?
        .transpose()?;
    tracing::info!(
        graph_id = id.as_str(),
        "a failed graph was read again from its files"
    );
    Ok(())
}

/// Commits the graph of `entry` through its replicas from now on, and starts
/// the task that changes its in-sync set.
///
/// # Errors
///
/// The reason. A graph that was withheld stays so.
pub(crate) async fn lead(
    service: &Service,
    cluster: &ClusterNode,
    entry: &Versioned<CatalogEntry>,
    start: Start,
) -> Result<(), String> {
    let graph = entry.value.graph.clone();
    let Some(set) = entry.value.replica_set.clone() else {
        return Err("the graph has no replicas".into());
    };
    let tenant = crate::cluster::runtime_tenant(&entry.value.tenant);
    let handle = crate::graphs::graph_id(graph.as_str())
        .and_then(|id| service.runtime().get(&tenant, &id).ok())
        .ok_or("the graph is not on this node")?;
    // An earlier leadership of this node ends first: nothing more commits
    // through it.
    let before = cluster.leading().remove(&graph);
    let (node, epoch) = (cluster.node_id().clone(), entry.value.epoch);
    let in_sync = in_sync(entry);
    let limits = *cluster.replication_limits();
    let attached = handle.clone();
    let made = tokio::task::spawn_blocking(move || {
        attached.write_withheld(Instant::now() + LOAD, |state: &mut GraphState| {
            let stores = state.durable_stores()?;
            let log = state.durable.as_mut()?;
            let synced = stores.0.durable_position();
            let known = match (start, before) {
                (Start::Enabled, _) => log.position(),
                (Start::Promoted(known), _) => known,
                (Start::Claimed, Some(commit)) => commit,
                // A checkpoint holds committed records only.
                (Start::Claimed, None) => {
                    let newest = stores.1.checkpoints().ok()?.into_iter().next();
                    newest.map_or(stores.0.first_position(), |checkpoint| checkpoint.position)
                }
            };
            let leader = Leader::new(node, epoch, level(set.ack), in_sync, synced, known);
            let commits = Commits::new(epoch, leader, synced);
            let commits = Arc::new(commits.limited(limits, Arc::clone(&stores.0)).ok()?);
            log.replicate_through(Some(Arc::clone(&commits) as _));
            Some((commits, stores, set))
        })
    });
    let made = made.await.map_err(|error| error.to_string())?;
    let (commits, stores, set) = made
        .map_err(|_| "the graph failed or cannot be loaded")?
        .ok_or("the graph is not durable, or its stores cannot be read")?;
    let led = Arc::new(Led::new(commits, handle, stores, limits.max_retained_bytes));
    let replicas = Arc::clone(&led);
    tokio::task::spawn_blocking(move || replicas.set_replicas(Some(&set)))
        .await
        .map_err(|error| error.to_string())?;
    cluster.leading().insert(graph.clone(), Arc::clone(&led));
    cluster.leading().serve(cluster, &graph, &led);
    tracing::info!(
        graph_id = graph.as_str(),
        epoch = epoch.get(),
        in_doubt = led.commits().in_doubt(),
        "leading a replicated graph"
    );
    tokio::spawn(keep(service.downgrade(), graph, led));
    Ok(())
}

fn level(ack: ReplicaAck) -> AckLevel {
    match ack {
        ReplicaAck::InSync { min_in_sync } => AckLevel::InSync {
            min_in_sync: usize::from(min_in_sync),
        },
        ReplicaAck::Leader => AckLevel::Leader,
    }
}

/// The in-sync set of `entry`, empty if it has no replicas any more.
fn in_sync(entry: &Versioned<CatalogEntry>) -> InSyncSet {
    let set = entry.value.replica_set.as_ref();
    InSyncSet {
        revision: entry.revision,
        members: set.map(|set| set.in_sync.clone()).unwrap_or_default(),
    }
}

/// Audits the periods in which writes of a graph are refused because its
/// replicas lag (ADR 0039 decision 6).
#[derive(Debug, Default)]
struct Refusals {
    ongoing: bool,
}

impl Refusals {
    /// Writes the start of a period once a write was refused, and its end
    /// once writes are admitted again.
    fn check(&mut self, cluster: &ClusterNode, graph: &GraphId, commits: &Commits) {
        let event = |kind| {
            let event = audit::Event::new(kind, cluster);
            event.graph(graph.as_str()).epoch(commits.epoch())
        };
        if commits.take_refused() && !self.ongoing {
            self.ongoing = true;
            event(audit::Kind::ReplicationLag)
                .applied("the replicas are too far behind: writes are refused");
        }
        if self.ongoing && !commits.is_lagging() {
            self.ongoing = false;
            event(audit::Kind::ReplicationLagEnd).applied("writes are admitted again");
        }
    }
}

/// Changes the in-sync set of `graph` while this node leads it through `led`.
async fn keep(service: WeakService, graph: GraphId, led: Arc<Led>) {
    let mut failing = false;
    let mut refusals = Refusals::default();
    let mut draining: Option<Instant> = None;
    while let Some(service) = service.upgrade() {
        let cluster = service.cluster().expect("only a cluster has replicas");
        let leading = cluster.leading();
        let lag = cluster.replication_limits().lag_timeout;
        if !leading.leads_through(&graph, &led) {
            return;
        }
        if led.is_gone() {
            leading.remove(&graph);
            return;
        }
        let commits = led.commits();
        refusals.check(cluster, &graph, commits);
        let turn = led.change().await;
        let Some(ack) = led.ack() else {
            // The request that turned replication off could not finish.
            detach(cluster, &graph, &led).await;
            drop(turn);
            drop(service);
            tokio::time::sleep(EVERY).await;
            continue;
        };
        if !leads(cluster, &led) {
            // The lease may still be renewed. A lost claim ends the wait of a
            // commit by itself.
            commits.restart_lag();
        } else if let Some(change) = commits.next_change(&led.replicas(), lag) {
            match apply(cluster, &graph, &led, ack, &change).await {
                Ok(true) => failing = false,
                Ok(false) => {
                    changes(cluster, &graph, &led, &change)
                        .refused("this node no longer leads the graph");
                    tracing::warn!(
                        graph_id = graph.as_str(),
                        "this node no longer leads the graph"
                    );
                    commits.end();
                }
                // The next round sends the same change again.
                Err(error) => {
                    if !std::mem::replace(&mut failing, true) {
                        changes(cluster, &graph, &led, &change).failed(&error);
                        tracing::warn!(graph_id = graph.as_str(), %error, "the in-sync set cannot be changed; retrying");
                    }
                }
            }
        }
        drop(turn);
        leading.serve(cluster, &graph, &led);
        let limited = Arc::clone(&led);
        let _ = tokio::task::spawn_blocking(move || limited.limit_retained()).await;
        // A write that no replica can confirm must not hold up a shutdown.
        if service.is_draining()
            && !commits.accepts_writes()
            && draining.get_or_insert_with(Instant::now).elapsed() > lag
        {
            commits.end();
        }
        drop(service);
        tokio::time::sleep(EVERY).await;
    }
    led.commits().end();
}

/// Takes in the graph's replica set and level as `entry` holds them. The
/// caller holds the turn of [`Led::change`].
pub(super) async fn take_in(led: &Arc<Led>, entry: &Versioned<CatalogEntry>) {
    let set = entry.value.replica_set.clone();
    let ack = set.as_ref().map(|set| level(set.ack));
    let mut in_sync = in_sync(entry);
    in_sync.members.insert(entry.value.owner.clone());
    led.commits().observe_setting(in_sync, ack);
    let led = Arc::clone(led);
    // Blocking: it may remove segments of the log.
    let _ = tokio::task::spawn_blocking(move || led.set_replicas(set.as_ref())).await;
}

/// Ends the leadership of a graph that has no replicas any more: its writes
/// commit in its own log alone, as those of any durable graph. The caller
/// holds the turn of [`Led::change`]. Returns whether it is done.
pub(super) async fn detach(cluster: &ClusterNode, graph: &GraphId, led: &Arc<Led>) -> bool {
    let leading = cluster.leading();
    if !leading.leads_through(graph, led) {
        return true;
    }
    // In doubt until now, perhaps: the leader's own log decides.
    leading.serve(cluster, graph, led);
    let attached = Arc::clone(led);
    let detached = tokio::task::spawn_blocking(move || {
        attached
            .handle()
            .write_withheld(Instant::now() + LOAD, |state: &mut GraphState| {
                if let Some(log) = state.durable.as_mut() {
                    log.replicate_through(None);
                }
            })
    });
    // A failed graph commits nothing: there is no gate to take away.
    let done = matches!(detached.await, Ok(Ok(()))) || led.is_failed();
    if done && leading.leads_through(graph, led) {
        leading.remove(graph);
    }
    done
}

/// What `change` does, for its audit event.
fn reason(change: &Change) -> String {
    let node = change.node.as_str();
    if change.joins {
        format!("replica {node} has the whole log and joined the in-sync set")
    } else {
        format!("replica {node} lagged or lost its copy and left the in-sync set")
    }
}

/// The audit event of `change`.
fn changes<'a>(
    cluster: &'a ClusterNode,
    graph: &GraphId,
    led: &Led,
    change: &Change,
) -> audit::Event<'a> {
    let kind = if change.joins {
        audit::Kind::ReplicaJoin
    } else {
        audit::Kind::ReplicaLeave
    };
    audit::Event::new(kind, cluster)
        .graph(graph.as_str())
        .epoch(led.commits().epoch())
}

/// Sends `change` to etcd, and takes in the set that etcd holds. `false` if
/// this node does not lead the graph any more.
async fn apply(
    cluster: &ClusterNode,
    graph: &GraphId,
    led: &Arc<Led>,
    ack: ReplicaAck,
    change: &Change,
) -> Result<bool, ControlPlaneError> {
    let epoch = led.commits().epoch();
    let sent = cluster.plane().set_replicas(ReplicaSetChange {
        graph: graph.clone(),
        leader: cluster.node_id().clone(),
        epoch,
        expected: change.against,
        set: Some(ReplicaSet {
            replicas: led.replicas(),
            leaving: led.leaving(),
            in_sync: change.members.clone(),
            ack,
            epoch,
        }),
    });
    match sent.await {
        Ok(entry) => {
            led.commits().observe(in_sync(&entry));
            changes(cluster, graph, led, change)
                .revision(entry.revision)
                .applied(&reason(change));
            Ok(true)
        }
        // An earlier answer was lost, or something else in the entry changed.
        Err(ControlPlaneError::Conflict(Conflict::RevisionMismatch { .. })) => {
            let entry = cluster.entry(graph.clone()).await?;
            let ours = |entry: &Versioned<CatalogEntry>| {
                cluster.owns_entry(&entry.value) && entry.value.epoch == epoch
            };
            let Some(entry) = entry.filter(ours) else {
                return Ok(false);
            };
            let held = in_sync(&entry);
            if held.members == change.members {
                changes(cluster, graph, led, change)
                    .revision(entry.revision)
                    .applied(&reason(change));
            }
            // Also a new setting, whose request got no answer.
            take_in(led, &entry).await;
            Ok(true)
        }
        // Refused at the revision that the change compares: the claim or the
        // epoch is gone.
        Err(ControlPlaneError::Conflict(_)) => Ok(false),
        Err(error) => Err(error),
    }
}
