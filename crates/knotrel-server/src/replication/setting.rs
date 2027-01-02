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
    MAX_REPLICAS, NodeRegistration, ReplicaAck, ReplicaSet, ReplicaSetChange, Versioned,
};

use super::members::{Start, detach, lead, take_in};
use crate::cluster::replicas::{NoPlace, Wanted, choose, every_node_can_replicate};
use crate::cluster::{ClusterNode, audit};
use crate::service::Service;
use knotrel_runtime::GraphRecord;

/// The pause before a transaction without an answer is looked up again.
const RETRY: Duration = Duration::from_millis(500);

/// Why a cluster on control-plane layout 1 cannot replicate.
pub(crate) const NEEDS_LAYOUT_2: &str =
    "replication needs control-plane layout 2, and this cluster is on layout 1";

/// What a graph's `replication` is to be.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Setting {
    /// The replicas besides the leader; 0 turns replication off.
    pub(crate) replicas: usize,
    pub(crate) ack: ReplicaAck,
}

impl Setting {
    /// What the merge patch `patch` of a graph's `replication`, now `set`,
    /// asks for.
    ///
    /// # Errors
    ///
    /// The rule it breaks.
    pub(crate) fn merged(
        set: Option<&ReplicaSet>,
        patch: &serde_json::Value,
    ) -> Result<Self, String> {
        const OFF: Setting = Setting {
            replicas: 0,
            ack: ReplicaAck::InSync { min_in_sync: 2 },
        };
        let members = match patch {
            serde_json::Value::Null => return Ok(OFF),
            serde_json::Value::Object(members) => members,
            _ => return Err("replication must be an object or null".into()),
        };
        let known = ["replicas", "ack", "min_in_sync"];
        if members.keys().any(|key| !known.contains(&key.as_str())) {
            return Err("replication has only replicas, ack and min_in_sync".into());
        }
        // `null` asks for the default, as if the member had never been set.
        let given = |name: &str| members.get(name).filter(|value| !value.is_null());
        let kept = |name: &str| set.filter(|_| !members.contains_key(name));
        let replicas = match given("replicas") {
            Some(value) => value
                .as_u64()
                .and_then(|replicas| usize::try_from(replicas).ok())
                .filter(|replicas| *replicas <= MAX_REPLICAS)
                .ok_or("replication.replicas must be 0, 1 or 2")?,
            None => kept("replicas").map_or(0, ReplicaSet::count),
        };
        if replicas == 0 {
            if given("ack").or(given("min_in_sync")).is_some() {
                return Err("replication.ack and min_in_sync need replicas of 1 or 2".into());
            }
            return Ok(OFF);
        }
        let leader = match given("ack") {
            Some(ack) => match ack.as_str() {
                Some("in_sync") => false,
                Some("leader") => true,
                _ => return Err("replication.ack must be in_sync or leader".into()),
            },
            None => kept("ack").is_some_and(|set| set.ack == ReplicaAck::Leader),
        };
        if leader {
            if given("min_in_sync").is_some() {
                return Err("replication.min_in_sync needs ack in_sync".into());
            }
            let ack = ReplicaAck::Leader;
            return Ok(Self { replicas, ack });
        }
        let min_in_sync = match given("min_in_sync") {
            Some(value) => value.as_u64().and_then(|min| u8::try_from(min).ok()),
            None => Some(match kept("min_in_sync").map(|set| set.ack) {
                Some(ReplicaAck::InSync { min_in_sync }) => min_in_sync,
                _ => 2,
            }),
        };
        let min_in_sync = min_in_sync
            .filter(|min| (2..=replicas + 1).contains(&usize::from(*min)))
            .ok_or(
                "replication.min_in_sync must be from 2 to replicas + 1: it counts the leader",
            )?;
        let ack = ReplicaAck::InSync { min_in_sync };
        Ok(Self { replicas, ack })
    }
}

/// A graph's `replication`, as its resource shows it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub(crate) struct View {
    replicas: usize,
    ack: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    min_in_sync: Option<u8>,
}

impl View {
    pub(crate) fn of(set: &ReplicaSet) -> Self {
        let (ack, min_in_sync) = match set.ack {
            ReplicaAck::InSync { min_in_sync } => ("in_sync", Some(min_in_sync)),
            ReplicaAck::Leader => ("leader", None),
        };
        Self {
            replicas: set.count(),
            ack,
            min_in_sync,
        }
    }
}

/// Why the setting was not applied. Nothing changed, except after
/// [`Refused::Unavailable`], whose outcome may be unknown.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// The request breaks this rule.
    Invalid(String),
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
            Conflict::ReplicationUnsupported => Self::Unsupported(NEEDS_LAYOUT_2.to_owned()),
            _ => Self::Unavailable(error.to_string()),
        }
    }
}

/// Applies the setting that `wanted` makes of the current one to `graph`,
/// which this node must lead, and returns the entry with it. Settings are
/// applied one at a time, so none is made of an old one.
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
    wanted: impl FnOnce(Option<&ReplicaSet>) -> Result<Setting, String> + Send + 'static,
) -> Result<Versioned<CatalogEntry>, Refused> {
    let service = service.clone();
    let task = tokio::spawn(async move {
        let cluster = service.cluster().expect("only a cluster has replicas");
        let _one = cluster.leading().setting().await;
        apply(&service, cluster, &graph, wanted).await
    });
    task.await
        .map_err(|error| Refused::Unavailable(error.to_string()))?
}

async fn apply(
    service: &Service,
    cluster: &ClusterNode,
    graph: &GraphId,
    wanted: impl FnOnce(Option<&ReplicaSet>) -> Result<Setting, String>,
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
    let setting = wanted(before.as_ref()).map_err(Refused::Invalid)?;
    let after = plan(service, cluster, &entry.value, setting).await?;
    // The epoch alone is no change: each claim writes its own.
    let same = |a: &ReplicaSet, b: &ReplicaSet| {
        (&a.replicas, &a.leaving, &a.in_sync, a.ack) == (&b.replicas, &b.leaving, &b.in_sync, b.ack)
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
    let nodes = ready(cluster, record.as_ref().map(|decoded| &decoded.record)).await?;
    let before = entry.replica_set.as_ref();
    // Those that leave go on leaving, whatever the new number is.
    let leaving = before.map(|set| set.leaving.clone()).unwrap_or_default();
    let mut replicas = before.map(kept).unwrap_or_default();
    // Those that are not in sync go first.
    while replicas.len() > setting.replicas {
        let behind = |node: &&ClusterNodeId| before.is_some_and(|set| !set.in_sync.contains(*node));
        let gone = replicas.iter().find(behind).or(replicas.last()).cloned();
        replicas.remove(&gone.expect("there are replicas"));
    }
    let missing = setting.replicas - replicas.len();
    if missing > 0 {
        let mut passed = cluster.draining().await?;
        passed.extend(leaving.iter().cloned());
        let new = place(service, cluster, entry, &replicas, missing, &nodes, &passed);
        replicas.extend(new.map_err(Refused::NoPlace)?);
    }
    replicas.extend(leaving.iter().cloned());
    let in_sync = members(before, setting.ack, &replicas, cluster.node_id());
    Ok(Some(ReplicaSet {
        replicas,
        leaving,
        in_sync,
        ack: setting.ack,
        epoch: entry.epoch,
    }))
}

/// Checks that this node and its cluster can replicate the graph of `record`,
/// and returns the registered nodes.
async fn ready(
    cluster: &ClusterNode,
    record: Option<&GraphRecord>,
) -> Result<Vec<Versioned<NodeRegistration>>, Refused> {
    if record.and_then(GraphRecord::mode) != Some(crate::durable::MODE) {
        return Err(Refused::NotDurable);
    }
    if cluster.internal_tls().is_none() {
        return Err(Refused::NoMutualTls);
    }
    let nodes = cluster.plane().nodes().await?;
    every_node_can_replicate(&nodes)
        .map_err(|blocked| Refused::Unsupported(blocked.to_string()))?;
    Ok(nodes)
}

/// The replica set that a new graph of `record`, which takes `bytes` and
/// which this node creates, starts with. `setting` has replicas.
///
/// # Errors
///
/// Why it cannot be; see [`Refused`].
pub(crate) async fn at_creation(
    cluster: &ClusterNode,
    record: &GraphRecord,
    bytes: u64,
    setting: Setting,
) -> Result<ReplicaSet, Refused> {
    let nodes = ready(cluster, Some(record)).await?;
    let wanted = Wanted {
        leader: cluster.node_id(),
        count: setting.replicas,
        kept: &BTreeSet::new(),
        bytes,
        zones: cluster.replica_zones(),
    };
    let passed = cluster.draining().await?;
    let replicas = choose(&wanted, &nodes, &passed).map_err(Refused::NoPlace)?;
    Ok(ReplicaSet {
        replicas,
        leaving: BTreeSet::new(),
        in_sync: BTreeSet::from([cluster.node_id().clone()]),
        ack: setting.ack,
        epoch: knotrel_cluster::Epoch::ZERO,
    })
}

/// The replicas of `set` that stay.
pub(super) fn kept(set: &ReplicaSet) -> BTreeSet<ClusterNodeId> {
    set.replicas.difference(&set.leaving).cloned().collect()
}

/// Chooses `count` nodes for new replicas of the graph of `entry`, which this
/// node leads and which has those in `kept` already.
pub(super) fn place(
    service: &Service,
    cluster: &ClusterNode,
    entry: &CatalogEntry,
    kept: &BTreeSet<ClusterNodeId>,
    count: usize,
    nodes: &[Versioned<NodeRegistration>],
    passed: &[ClusterNodeId],
) -> Result<BTreeSet<ClusterNodeId>, NoPlace> {
    let tenant = crate::cluster::runtime_tenant(&entry.tenant);
    let handle = crate::graphs::graph_id(entry.graph.as_str())
        .and_then(|id| service.runtime().get(&tenant, &id).ok());
    let wanted = Wanted {
        leader: cluster.node_id(),
        count,
        kept,
        bytes: handle.and_then(|h| h.accounted_bytes()).unwrap_or(0),
        zones: cluster.replica_zones(),
    };
    choose(&wanted, nodes, passed)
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
pub(super) async fn write(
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
pub(crate) fn audited(
    cluster: &ClusterNode,
    entry: &Versioned<CatalogEntry>,
    before: Option<&ReplicaSet>,
) {
    let set = entry.value.replica_set.as_ref();
    let kind = match (before, set) {
        (_, None) => audit::Kind::ReplicationDisable,
        (None, Some(_)) => audit::Kind::ReplicationEnable,
        (Some(_), Some(_)) => audit::Kind::ReplicationChange,
    };
    let reason = set.map_or("the graph has no replicas any more".to_owned(), |set| {
        let kept = kept(set);
        let nodes: Vec<_> = kept.iter().map(ClusterNodeId::as_str).collect();
        let level = match set.ack {
            ReplicaAck::InSync { min_in_sync } => format!("in_sync, min_in_sync {min_in_sync}"),
            ReplicaAck::Leader => "leader".to_owned(),
        };
        let mut text = format!("replicas on {}; level {level}", nodes.join(" and "));
        for node in &set.leaving {
            text.push_str(&format!("; {node} leaves once they are in sync"));
        }
        text
    });
    audit::Event::new(kind, cluster)
        .graph(entry.value.graph.as_str())
        .epoch(entry.value.epoch)
        .revision(entry.revision)
        .applied(&reason);
}
