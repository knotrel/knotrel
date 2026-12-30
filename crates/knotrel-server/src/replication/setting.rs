//! The `replication` setting of a graph, as its leader applies it ([ADR 0041]
//! decisions 1, 2 and 8, [ADR 0039] decision 1).
//!
//! The catalog entry holds the setting: how many replicas and at which level.
//! Every check comes before the transaction that writes it, and the leader
//! acts on it only once it is written. If the leader stops in between, the
//! next claim of the graph reads the entry.
//!
//! [ADR 0039]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0039-replication-acknowledgement-levels.md
//! [ADR 0041]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0041-replica-lifecycle-and-placement.md

use std::collections::BTreeSet;
use std::time::Duration;

use knotrel_cluster::{
    CatalogEntry, ClusterNodeId, Conflict, ControlPlaneError, GraphId, GraphState as CatalogState,
    ReplicaAck, ReplicaSet, ReplicaSetChange, Versioned,
};

use super::members::{Start, detach, lead, take_in};
use crate::cluster::replicas::{NoPlace, Wanted, choose, every_node_can_replicate};
use crate::cluster::{ClusterNode, audit};
use crate::service::Service;

/// The pause before a transaction without an answer is looked up again.
const RETRY: Duration = Duration::from_millis(500);

/// What a graph's `replication` is to be.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Setting {
    /// The replicas besides the leader; 0 turns replication off.
    pub(crate) replicas: usize,
    pub(crate) ack: ReplicaAck,
}

/// Why the setting was not applied. Nothing changed, except after
/// [`Refused::Unavailable`], whose outcome may be unknown.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// The graph is not in the catalog, or is being deleted.
    NotFound,
    /// Another node leads the graph.
    NotOwner,
    NotDurable,
    /// This node runs without internal mutual TLS.
    NoMutualTls,
    /// The cluster cannot replicate, for this reason.
    Unsupported(String),
    NoPlace(NoPlace),
    /// The graph is moving.
    Moving,
    /// This node cannot apply it now.
    Unavailable(String),
}

impl From<ControlPlaneError> for Refused {
    fn from(error: ControlPlaneError) -> Self {
        let ControlPlaneError::Conflict(conflict) = &error else {
            return Self::Unavailable(error.to_string());
        };
        match conflict {
            Conflict::GraphNotFound | Conflict::GraphState { .. } => Self::NotFound,
            Conflict::NotOwner { .. } => Self::NotOwner,
            Conflict::MigrationOpen | Conflict::MoveRequested { .. } => Self::Moving,
            Conflict::ReplicationUnsupported => Self::Unsupported(
                "replication needs control-plane layout 2, and this cluster is on layout 1"
                    .to_owned(),
            ),
            _ => Self::Unavailable(error.to_string()),
        }
    }
}

/// Applies `setting` to `graph`, which this node must lead, and returns the
/// entry with it.
///
/// Runs in a task of its own, to its end: a caller that goes away does not
/// leave the setting written and not acted on.
///
/// # Errors
///
/// See [`Refused`].
pub(crate) async fn change(
    service: &Service,
    graph: GraphId,
    setting: Setting,
) -> Result<Versioned<CatalogEntry>, Refused> {
    let service = service.clone();
    let task = tokio::spawn(async move {
        let cluster = service.cluster().expect("only a cluster has replicas");
        let _one = cluster.leading().setting().await;
        apply(&service, cluster, &graph, setting).await
    });
    task.await
        .map_err(|error| Refused::Unavailable(error.to_string()))?
}

async fn apply(
    service: &Service,
    cluster: &ClusterNode,
    graph: &GraphId,
    setting: Setting,
) -> Result<Versioned<CatalogEntry>, Refused> {
    let leading = cluster.leading();
    let led = leading.get(graph);
    if led.is_none() && leading.is_waiting(graph) {
        return Err(Refused::Unavailable(
            "this node is taking over the replicated graph".to_owned(),
        ));
    }
    // The in-sync set does not change meanwhile.
    let turn = match &led {
        Some(led) => Some(led.change().await),
        None => None,
    };
    let entry = cluster.entry(graph.clone()).await?;
    let entry = entry.ok_or(Refused::NotFound)?;
    if !cluster.owns_entry(&entry.value) {
        return Err(Refused::NotOwner);
    }
    if entry.value.state != CatalogState::Active {
        return Err(Refused::NotFound);
    }
    let before = entry.value.replica_set.clone();
    let after = plan(service, cluster, &entry.value, setting).await?;
    // The epoch alone is no change: each claim writes its own.
    let same = |a: &ReplicaSet, b: &ReplicaSet| {
        (&a.replicas, &a.in_sync, a.ack) == (&b.replicas, &b.in_sync, b.ack)
    };
    let unchanged = match (&before, &after) {
        (Some(before), Some(after)) => same(before, after),
        (before, after) => before.is_none() && after.is_none(),
    };
    let done = if unchanged {
        entry
    } else {
        let written = write(cluster, &entry, after.clone()).await?;
        audited(cluster, &written, before.as_ref());
        written
    };
    match (&led, &after) {
        (Some(led), _) => {
            take_in(led, &done).await;
            if after.is_none() && !detach(cluster, graph, led).await {
                tracing::warn!(
                    graph_id = graph.as_str(),
                    "replication is off, and this node goes on retiring it"
                );
            }
        }
        // Until this moment every write was committed by this node alone.
        (None, Some(_)) => lead(service, cluster, &done, Start::Enabled)
            .await
            .map_err(Refused::Unavailable)?,
        (None, None) => {}
    }
    drop(turn);
    Ok(done)
}

/// The replica set that `setting` asks for, or why it cannot be.
async fn plan(
    service: &Service,
    cluster: &ClusterNode,
    entry: &CatalogEntry,
    setting: Setting,
) -> Result<Option<ReplicaSet>, Refused> {
    if setting.replicas == 0 {
        return Ok(None);
    }
    let record = crate::cluster::decode_record(&entry.record);
    if !record.is_some_and(|decoded| decoded.record.mode() == Some("durable")) {
        return Err(Refused::NotDurable);
    }
    if cluster.internal_tls().is_none() {
        return Err(Refused::NoMutualTls);
    }
    let nodes = cluster.plane().nodes().await?;
    every_node_can_replicate(&nodes)
        .map_err(|blocked| Refused::Unsupported(blocked.to_string()))?;
    let before = entry.replica_set.as_ref();
    let mut replicas = before.map(|set| set.replicas.clone()).unwrap_or_default();
    // Those that are not in sync go first.
    while replicas.len() > setting.replicas {
        let behind = |node: &&ClusterNodeId| before.is_some_and(|set| !set.in_sync.contains(*node));
        let gone = replicas.iter().find(behind).or(replicas.last()).cloned();
        replicas.remove(&gone.expect("there are replicas"));
    }
    let missing = setting.replicas - replicas.len();
    if missing > 0 {
        let tenant = crate::cluster::runtime_tenant(&entry.tenant);
        let handle = crate::graphs::graph_id(entry.graph.as_str())
            .and_then(|id| service.runtime().get(&tenant, &id).ok());
        let wanted = Wanted {
            leader: cluster.node_id(),
            count: missing,
            kept: &replicas,
            bytes: handle.and_then(|h| h.accounted_bytes()).unwrap_or(0),
            zones: cluster.replica_zones(),
        };
        let new = choose(&wanted, &nodes, &cluster.draining().await?).map_err(Refused::NoPlace)?;
        replicas.extend(new);
    }
    let in_sync = members(before, setting.ack, &replicas, cluster.node_id());
    Ok(Some(ReplicaSet {
        replicas,
        in_sync,
        ack: setting.ack,
        epoch: entry.epoch,
    }))
}

/// The in-sync set to start `ack` with. At level `leader` a member may lack
/// the newest writes, although they were acknowledged: level `in_sync` starts
/// from the leader alone, and each replica joins once it has everything.
fn members(
    before: Option<&ReplicaSet>,
    ack: ReplicaAck,
    replicas: &BTreeSet<ClusterNodeId>,
    leader: &ClusterNodeId,
) -> BTreeSet<ClusterNodeId> {
    let raised = |set: &ReplicaSet| {
        set.ack == ReplicaAck::Leader && matches!(ack, ReplicaAck::InSync { .. })
    };
    let kept = before.filter(|set| !raised(set)).into_iter();
    let kept = kept.flat_map(|set| set.in_sync.intersection(replicas));
    kept.chain([leader]).cloned().collect()
}

/// Writes `set` to the entry last read as `entry`, and goes on until the
/// outcome is known.
async fn write(
    cluster: &ClusterNode,
    entry: &Versioned<CatalogEntry>,
    set: Option<ReplicaSet>,
) -> Result<Versioned<CatalogEntry>, Refused> {
    let graph = &entry.value.graph;
    loop {
        let change = ReplicaSetChange {
            graph: graph.clone(),
            leader: cluster.node_id().clone(),
            epoch: entry.value.epoch,
            expected: entry.revision,
            set: set.clone(),
        };
        let error = match cluster.plane().set_replicas(change).await {
            Ok(written) => return Ok(written),
            Err(error) => error,
        };
        let changed = matches!(
            error,
            ControlPlaneError::Conflict(Conflict::RevisionMismatch { .. })
        );
        if !changed && !error.may_have_applied() {
            return Err(error.into());
        }
        // Applied, perhaps. The same transaction can apply only once, so it
        // is sent again until the entry is at another revision.
        match cluster.entry(graph.clone()).await {
            Ok(Some(now)) if now.revision != entry.revision => {
                let ours = cluster.owns_entry(&now.value)
                    && now.value.epoch == entry.value.epoch
                    && now.value.replica_set == set;
                return if ours {
                    Ok(now)
                } else {
                    Err(Refused::Unavailable(
                        "the graph's entry changed meanwhile; retry".to_owned(),
                    ))
                };
            }
            Ok(None) => return Err(Refused::NotFound),
            Ok(Some(_)) | Err(_) => tokio::time::sleep(RETRY).await,
        }
    }
}

/// Writes the audit event of the setting in `entry`.
fn audited(cluster: &ClusterNode, entry: &Versioned<CatalogEntry>, before: Option<&ReplicaSet>) {
    let set = entry.value.replica_set.as_ref();
    let kind = match (before, set) {
        (_, None) => audit::Kind::ReplicationDisable,
        (None, Some(_)) => audit::Kind::ReplicationEnable,
        (Some(_), Some(_)) => audit::Kind::ReplicationChange,
    };
    let reason = set.map_or("the graph has no replicas any more".to_owned(), |set| {
        let nodes: Vec<_> = set.replicas.iter().map(ClusterNodeId::as_str).collect();
        let level = match set.ack {
            ReplicaAck::InSync { min_in_sync } => format!("in_sync, min_in_sync {min_in_sync}"),
            ReplicaAck::Leader => "leader".to_owned(),
        };
        format!("replicas on {}; level {level}", nodes.join(" and "))
    });
    audit::Event::new(kind, cluster)
        .graph(entry.value.graph.as_str())
        .epoch(entry.value.epoch)
        .revision(entry.revision)
        .applied(&reason);
}
