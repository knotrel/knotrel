//! Where a new graph goes in cluster mode ([ADR 0030] decision 4): each
//! node advertises its capacity in its registration, and the node that
//! receives a creation chooses the owner from those advertisements,
//! preferring itself when it has room.
//!
//! [ADR 0030]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use knotrel_cluster::{
    CatalogEntry, ClusterNodeId, ControlPlaneError, CreateOutcome, Epoch, GraphState, LeaseId,
    NodeRegistration, ReservationRequest, Revision, Room, TenantId, Versioned,
};
use serde::{Deserialize, Serialize};

use super::ClusterNode;
use super::copies::CopyState;
use super::replicas::{Hosting, Support};

/// Pages of a tenant's catalog read to count its graphs per node under
/// anti-affinity, and the entries per page: at most 4000 entries per
/// creation.
const SPREAD_PAGES: usize = 4;
const SPREAD_PAGE: usize = 1000;

/// Memory figures are advertised in whole mebibytes (used rounded up), so
/// that a node registers again only when its use moves by a mebibyte.
const MEMORY_GRAIN: u64 = 1 << 20;

/// The capacity a node advertises for placement
/// ([`NodeRegistration::advertised`]): its persisted graphs and the copies
/// it keeps without serving them against `KNOTREL_MAX_GRAPHS`, its
/// per-tenant graph quota `KNOTREL_TENANT_MAX_GRAPHS`, and its accounted
/// memory against `KNOTREL_MEMORY_BUDGET` when one is set.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Capacity {
    /// Persisted (catalogued) graphs on the node, without the copies it
    /// keeps without serving them: what a drain empties.
    pub(crate) graphs: u64,
    /// Copies the node keeps without serving them, quarantined or foreign
    /// ([`super::copies`]). Each still holds a slot of the local catalog,
    /// which `KNOTREL_MAX_GRAPHS` bounds, until the operator removes it.
    #[serde(default)]
    pub(crate) kept_copies: u64,
    /// `KNOTREL_MAX_GRAPHS`.
    pub(crate) max_graphs: u64,
    /// `KNOTREL_TENANT_MAX_GRAPHS`: how many graphs of one tenant the node
    /// takes. `None` in an advertisement without it, whose tenant room is
    /// then not counted.
    #[serde(default)]
    pub(crate) tenant_max_graphs: Option<u64>,
    /// `KNOTREL_MEMORY_BUDGET`, or `None` without memory accounting.
    pub(crate) memory_budget: Option<u64>,
    /// Accounted bytes, reservations included, rounded up to a mebibyte.
    pub(crate) memory_used: u64,
}

impl Capacity {
    /// The capacity of a node with `graphs` of `max_graphs` persisted graphs
    /// and the accounted memory `memory` (`(budget, used)`), if any, keeping
    /// no copy without serving it.
    pub(crate) fn new(graphs: u64, max_graphs: u64, memory: Option<(u64, u64)>) -> Self {
        let (memory_budget, memory_used) = match memory {
            Some((budget, used)) => (Some(budget), used.div_ceil(MEMORY_GRAIN) * MEMORY_GRAIN),
            None => (None, 0),
        };
        Self {
            graphs,
            kept_copies: 0,
            max_graphs,
            tenant_max_graphs: None,
            memory_budget,
            memory_used,
        }
    }

    /// This capacity, with `kept_copies` copies kept without serving them.
    pub(crate) fn keeping(self, kept_copies: u64) -> Self {
        Self {
            kept_copies,
            ..self
        }
    }

    /// This capacity, with the per-tenant graph quota `tenant_max_graphs`.
    pub(crate) fn with_tenant_quota(self, tenant_max_graphs: u64) -> Self {
        Self {
            tenant_max_graphs: Some(tenant_max_graphs),
            ..self
        }
    }

    /// The advertised text: a JSON object with a format version `v`.
    #[cfg(test)]
    pub(crate) fn encode(&self) -> String {
        advertisement(*self, None, None)
    }

    /// The capacity a node advertised; `None` for text this release does
    /// not read (no advertisement yet, or a newer format): such a node is
    /// not chosen for another node's graph.
    pub(crate) fn decode(text: &str) -> Option<Self> {
        let advertised: Advertised = serde_json::from_str(text).ok()?;
        (advertised.v == 1).then_some(advertised.capacity)
    }

    /// The room left for a new graph: the free slots of the local catalog,
    /// which kept copies hold too, and bytes when a memory budget is set.
    pub(crate) fn room(&self) -> Room {
        let used = self.graphs.saturating_add(self.kept_copies);
        Room {
            graphs: Some(self.max_graphs.saturating_sub(used)),
            bytes: self
                .memory_budget
                .map(|budget| budget.saturating_sub(self.memory_used)),
        }
    }

    /// The room left for a new graph of a tenant that already has
    /// `tenant_graphs` graphs on the node: [`Self::room`], with at most the
    /// graphs its tenant quota still takes.
    pub(crate) fn room_for(&self, tenant_graphs: u64) -> Room {
        let mut room = self.room();
        if let Some(quota) = self.tenant_max_graphs {
            let left = quota.saturating_sub(tenant_graphs);
            room.graphs = Some(room.graphs.map_or(left, |graphs| graphs.min(left)));
        }
        room
    }
}

/// One tenant's graphs per node, for placing another of its graphs.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TenantGraphs {
    /// How many of the tenant's catalogued graphs each node owns
    /// ([`ClusterNode::tenant_graphs`]); a node's room for the tenant is
    /// bounded by its tenant quota less this count.
    pub(crate) counts: BTreeMap<ClusterNodeId, u64>,
    /// Whether the tenant's graphs are spread, under
    /// [`AntiAffinity::Tenant`]: the node with the fewest of them first.
    ///
    /// [`AntiAffinity::Tenant`]: crate::AntiAffinity::Tenant
    pub(crate) spread: bool,
}

impl TenantGraphs {
    /// How many of the tenant's graphs `node` owns.
    pub(crate) fn on(&self, node: &ClusterNodeId) -> u64 {
        self.counts.get(node).copied().unwrap_or(0)
    }

    /// Counts one more of the tenant's graphs on `node`: a move or a
    /// creation placed there.
    pub(crate) fn add(&mut self, node: ClusterNodeId) {
        *self.counts.entry(node).or_insert(0) += 1;
    }
}

#[derive(Serialize, Deserialize)]
struct Advertised {
    v: u32,
    #[serde(flatten)]
    capacity: Capacity,
    /// Releases that do not replicate neither write nor read it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replication: Option<Support>,
    /// As `replication`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replicas: Option<Hosting>,
}

/// The text a node advertises: a JSON object with a format version `v`, its
/// capacity, what it states about replication and which replicas it takes.
pub(crate) fn advertisement(
    capacity: Capacity,
    replication: Option<Support>,
    replicas: Option<Hosting>,
) -> String {
    serde_json::to_string(&Advertised {
        v: 1,
        capacity,
        replication,
        replicas,
    })
    .expect("an advertisement always encodes")
}

/// What a node's advertisement states about replication; `None` for a node
/// that states nothing, or for text this release does not read.
pub(super) fn replication(text: &str) -> Option<Support> {
    let advertised: Advertised = serde_json::from_str(text).ok()?;
    advertised.replication.filter(|_| advertised.v == 1)
}

/// Which replicas a node takes, as it advertised it; `None` as in
/// [`replication`].
pub(super) fn hosting(text: &str) -> Option<Hosting> {
    let advertised: Advertised = serde_json::from_str(text).ok()?;
    advertised.replicas.filter(|_| advertised.v == 1)
}

/// Where a new persisted graph goes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Choice {
    /// On the node that received the creation, which has room for it.
    Here,
    /// No node has room for the graph: the node that received the creation
    /// answers it by its own limits.
    NoRoom {
        /// Whether a node would have room if the graph's tenant were not at
        /// its quota there.
        tenant_quota: bool,
    },
    /// On another node, whose room at `registration` the creation reserves
    /// in.
    On {
        node: ClusterNodeId,
        registration: Revision,
        room: Room,
    },
}

/// Chooses the owner of a new persisted graph of `bytes` of a tenant that
/// has `tenant`'s graphs, among the nodes with room for it: this node (when
/// its own capacity `here` has room) and the registered nodes, other than
/// those in `full`, whose advertised room has it. A node's room counts its
/// tenant quota too ([`Capacity::room_for`]). Without spreading, this node
/// when it has room, else the node with the most room (graphs first, then
/// bytes, then the smaller identifier). Spreading the tenant's graphs, the
/// node with the fewest of them first, then the same order. Without any
/// room, [`Choice::NoRoom`]: this node's own limits then answer the creation
/// as in 1.4.
///
/// Time `O(n log t)` for `n` registrations and `t` counted nodes.
pub(crate) fn choose(
    this: &ClusterNodeId,
    here: Capacity,
    nodes: &[Versioned<NodeRegistration>],
    full: &[ClusterNodeId],
    bytes: u64,
    tenant: &TenantGraphs,
) -> Choice {
    let held = |node: &ClusterNodeId| if tenant.spread { tenant.on(node) } else { 0 };
    let unbounded = |room: &Room| room.bytes.unwrap_or(u64::MAX);
    let best = nodes
        .iter()
        .filter(|node| node.value.node != *this && !full.contains(&node.value.node))
        .filter_map(|node| {
            let capacity = Capacity::decode(&node.value.advertised)?;
            let room = capacity.room_for(tenant.on(&node.value.node));
            room.fits(1, bytes).then_some((node, room))
        })
        .min_by(|(a, a_room), (b, b_room)| {
            held(&a.value.node)
                .cmp(&held(&b.value.node))
                .then_with(|| {
                    (b_room.graphs, unbounded(b_room)).cmp(&(a_room.graphs, unbounded(a_room)))
                })
                .then_with(|| a.value.node.cmp(&b.value.node))
        });
    let fits_here = here.room_for(tenant.on(this)).fits(1, bytes);
    match best {
        Some((node, room)) if !fits_here || held(&node.value.node) < held(this) => Choice::On {
            node: node.value.node.clone(),
            registration: node.revision,
            room,
        },
        None if !fits_here => {
            let others = nodes
                .iter()
                .filter(|node| node.value.node != *this && !full.contains(&node.value.node))
                .filter_map(|node| Capacity::decode(&node.value.advertised));
            let tenant_quota = std::iter::once(here)
                .chain(others)
                .any(|capacity| capacity.room().fits(1, bytes));
            Choice::NoRoom { tenant_quota }
        }
        _ => Choice::Here,
    }
}

/// How the persisted graphs' slots of a node (`KNOTREL_MAX_GRAPHS`) are
/// used: what its capacity advertises, told apart by kind of copy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Slots {
    /// Persisted graphs of the node.
    pub(crate) graphs: u64,
    /// Quarantined copies it keeps.
    pub(crate) quarantined: u64,
    /// Copies it keeps that another node recorded.
    pub(crate) foreign: u64,
    /// Slots left for new graphs.
    pub(crate) free: u64,
}

/// Where a graph is created.
pub(crate) enum Site {
    /// On this node, with these replicas, if any.
    Here(Option<knotrel_cluster::ReplicaSet>),
    /// On another node.
    Node(Owner),
}

/// The node a creation names as owner, and the room it reserves in there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Owner {
    pub(crate) node: ClusterNodeId,
    pub(crate) registration: Revision,
    pub(crate) room: Room,
}

/// What became of a creation placed on another node
/// ([`ClusterNode::confirmation`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Confirmation {
    /// The owner activated the entry.
    Active(Versioned<CatalogEntry>),
    /// The entry is gone or being deleted: the owner did not create the
    /// graph, or the creation was deleted before it finished.
    Abandoned,
    /// Still `loading` (or unreadable) when the wait ended.
    Unknown,
}

/// A creation this node is finishing as its owner; dropping it lets the
/// creation be finished again (after a failure).
pub(crate) struct Creating {
    node: ClusterNode,
    graph: Arc<str>,
}

impl Drop for Creating {
    fn drop(&mut self) {
        self.node.inner.creating.lock().remove(&self.graph);
    }
}

impl ClusterNode {
    /// This node's capacity now. Reads the local catalog: `O(graphs on this
    /// node)`.
    pub(crate) fn capacity(&self) -> Capacity {
        let catalog = self.inner.persistence.catalog();
        let memory = self
            .inner
            .runtime
            .memory_usage()
            .map(|usage| (usage.budgets.global(), usage.accounted_bytes));
        let slots = self.slots();
        let tenant_max_graphs = self.inner.runtime.config().tenant_quotas().max_graphs();
        Capacity::new(slots.graphs, catalog.max_graphs(), memory)
            .keeping(slots.quarantined + slots.foreign)
            .with_tenant_quota(tenant_max_graphs as u64)
    }

    /// What this node advertises now.
    pub(super) fn advertisement(&self) -> String {
        let support = Support::of(self.inner.link.etcd_auth);
        advertisement(self.capacity(), support, Some(self.hosting()))
    }

    /// How this node's graph slots are used now. Reads the local catalog:
    /// `O(graphs on this node)`.
    pub(crate) fn slots(&self) -> Slots {
        let catalog = self.inner.persistence.catalog();
        let snapshot = catalog.snapshot();
        let mut slots = Slots::default();
        for graph in snapshot.graphs() {
            match self.copy_state(graph) {
                Some(CopyState::Quarantined) => slots.quarantined += 1,
                Some(CopyState::Foreign) => slots.foreign += 1,
                None => slots.graphs += 1,
            }
        }
        let used = slots.graphs + slots.quarantined + slots.foreign;
        slots.free = catalog.max_graphs().saturating_sub(used);
        slots
    }

    /// This node's registration under `lease`, advertising `advertised`.
    pub(super) fn registration(&self, lease: LeaseId, advertised: String) -> NodeRegistration {
        NodeRegistration {
            node: self.inner.node.clone(),
            lease,
            client_url: self.inner.client_url.clone(),
            internal_url: self.inner.internal_url.clone(),
            advertised,
        }
    }

    /// Registers again, under the held lease, when this node's capacity
    /// changed since its last registration. Does nothing without a lease.
    ///
    /// # Errors
    ///
    /// The control plane's error; the previous registration stays.
    pub(crate) async fn advertise(&self) -> Result<(), ControlPlaneError> {
        let _membership = self.inner.membership.lock().await;
        let Some((lease, _)) = self.lease() else {
            return Ok(());
        };
        let advertised = self.advertisement();
        if self.inner.registration.lock().1 == advertised {
            return Ok(());
        }
        let registered = self
            .inner
            .link
            .plane
            .register_node(self.registration(lease, advertised))
            .await?;
        *self.inner.registration.lock() = (registered.revision, registered.value.advertised);
        Ok(())
    }

    /// Chooses the owner of a new persisted graph of `tenant` and `bytes`,
    /// passing over the nodes in `full` and the draining nodes ([`choose`]),
    /// counting each node's tenant quota, and spreading the tenant's graphs
    /// under [`AntiAffinity::Tenant`].
    ///
    /// # Errors
    ///
    /// The control plane's error reading the registrations or the tenant's
    /// graphs.
    ///
    /// [`AntiAffinity::Tenant`]: crate::AntiAffinity::Tenant
    pub(crate) async fn placement(
        &self,
        tenant: &TenantId,
        full: &[ClusterNodeId],
        bytes: u64,
    ) -> Result<Choice, ControlPlaneError> {
        let nodes = self.inner.link.plane.nodes().await?;
        let tenant = match self.tenant_graphs(tenant).await {
            Ok(tenant) => tenant,
            // Without spreading, the counts only bound each node's tenant
            // room: placed without them, as before the tenant quota was
            // counted, a graph a node cannot hold is refused by that node.
            Err(error) if !matches!(self.inner.anti_affinity, crate::AntiAffinity::Tenant) => {
                tracing::warn!(%error, "the tenant's graphs cannot be counted; placing without the tenant quota");
                TenantGraphs::default()
            }
            Err(error) => return Err(error),
        };
        // Draining nodes, this one included, take no new graph.
        let mut passed = full.to_vec();
        passed.extend(self.draining().await?);
        let mut here = self.capacity();
        if passed.contains(&self.inner.node) {
            here.graphs = here.max_graphs;
        }
        Ok(choose(
            &self.inner.node,
            here,
            &nodes,
            &passed,
            bytes,
            &tenant,
        ))
    }

    /// How many of `tenant`'s graphs each node owns
    /// ([`Self::tenant_spread`]), and whether they are spread, under
    /// [`AntiAffinity::Tenant`].
    ///
    /// # Errors
    ///
    /// The control plane's error reading the tenant's graphs.
    ///
    /// [`AntiAffinity::Tenant`]: crate::AntiAffinity::Tenant
    pub(crate) async fn tenant_graphs(
        &self,
        tenant: &TenantId,
    ) -> Result<TenantGraphs, ControlPlaneError> {
        Ok(TenantGraphs {
            counts: self.tenant_spread(tenant).await?,
            spread: matches!(self.inner.anti_affinity, crate::AntiAffinity::Tenant),
        })
    }

    /// The nodes being drained.
    ///
    /// # Errors
    ///
    /// The control plane's error.
    pub(crate) async fn draining(&self) -> Result<Vec<ClusterNodeId>, ControlPlaneError> {
        let drains = self.inner.link.plane.drains().await?;
        Ok(drains.into_iter().map(|drain| drain.value.node).collect())
    }

    /// How many of `tenant`'s catalogued graphs each node owns, counted over
    /// at most [`SPREAD_PAGES`] pages of [`SPREAD_PAGE`] entries. Graph
    /// identifiers are random, so beyond that the counts are those of a
    /// uniform sample, and a node chosen for a tenant whose count was
    /// sampled may still refuse the graph by its own tenant quota.
    async fn tenant_spread(
        &self,
        tenant: &TenantId,
    ) -> Result<BTreeMap<ClusterNodeId, u64>, ControlPlaneError> {
        let mut counts = BTreeMap::new();
        let mut after = None;
        for _ in 0..SPREAD_PAGES {
            let page = self
                .inner
                .link
                .plane
                .list_graphs(tenant.clone(), after, SPREAD_PAGE)
                .await?;
            for entry in page.entries {
                *counts.entry(entry.value.owner).or_insert(0) += 1;
            }
            after = page.next_after;
            if after.is_none() {
                break;
            }
        }
        Ok(counts)
    }

    /// Creates `graph`'s catalog entry, in state `Loading` and naming
    /// the owner of `site`, with its creation key checked and
    /// `bytes` reserved on the owner in the same transaction ([ADR 0030]
    /// decision 1), and the cluster-wide tenant quota
    /// (`KNOTREL_CLUSTER_TENANT_MAX_GRAPHS`) checked. On this node the room
    /// is not bounded: its own limits apply when it creates the graph.
    ///
    /// # Errors
    ///
    /// The control plane's error; only
    /// [`ControlPlaneError::OutcomeUnknown`] may have created the entry.
    ///
    /// [ADR 0030]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md
    pub(crate) async fn place(
        &self,
        tenant: TenantId,
        graph: knotrel_cluster::GraphId,
        record: String,
        creation: Option<knotrel_cluster::CreationRequest>,
        bytes: u64,
        site: Site,
    ) -> Result<CreateOutcome, ControlPlaneError> {
        let now_ms = wall_clock_ms();
        // Without a registration since this node joined, the control plane
        // refuses the stale revision here: no effect.
        let (owner, replica_set) = match site {
            Site::Node(owner) => (owner, None),
            Site::Here(replica_set) => {
                let owner = Owner {
                    node: self.inner.node.clone(),
                    registration: self.inner.registration.lock().0,
                    room: Room::UNBOUNDED,
                };
                (owner, replica_set)
            }
        };
        let event = super::audit::Event::new(super::audit::Kind::CreatePlace, self).graph(&graph);
        let target = owner.node.clone();
        let placed = self
            .inner
            .link
            .plane
            .create_graph(knotrel_cluster::NewGraph {
                graph,
                tenant,
                record,
                owner: owner.node,
                creation,
                tenant_max_graphs: self.inner.tenant_max_graphs,
                reservation: ReservationRequest {
                    bytes,
                    registration: owner.registration,
                    room: owner.room,
                },
                replica_set,
                now_ms,
            })
            .await;
        match &placed {
            Ok(CreateOutcome::Created(entry)) => event
                .revision(entry.revision)
                .applied(&format!("catalog entry created, owner {target}")),
            Ok(_) => event.applied("creation key replayed"),
            Err(error) => event.failed(error),
        }
        placed
    }

    /// What an earlier creation with the key of `creation` came to, or `None`
    /// if there was none. Creates nothing: the transaction checks the key
    /// before the tenant's quota, which here admits no graph.
    ///
    /// # Errors
    ///
    /// The control plane's error, among them
    /// [`Conflict::CreationKeyReused`](knotrel_cluster::Conflict::CreationKeyReused).
    pub(crate) async fn earlier_creation(
        &self,
        tenant: TenantId,
        graph: knotrel_cluster::GraphId,
        creation: knotrel_cluster::CreationRequest,
    ) -> Result<Option<CreateOutcome>, ControlPlaneError> {
        let request = knotrel_cluster::NewGraph {
            graph,
            tenant,
            record: String::new(),
            owner: self.inner.node.clone(),
            creation: Some(creation),
            tenant_max_graphs: Some(0),
            reservation: ReservationRequest {
                bytes: 0,
                registration: self.inner.registration.lock().0,
                room: Room::UNBOUNDED,
            },
            replica_set: None,
            now_ms: wall_clock_ms(),
        };
        match self.inner.link.plane.create_graph(request).await {
            Ok(outcome) => Ok(Some(outcome)),
            Err(ControlPlaneError::Conflict(
                knotrel_cluster::Conflict::TenantQuotaExceeded { .. }
                | knotrel_cluster::Conflict::CreationWindowFull,
            )) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Confirms a creation this node holds at `epoch`: advertises its new
    /// capacity first (so other nodes never count on room the graph took),
    /// then activates the entry ([`Self::activate`]).
    ///
    /// # Errors
    ///
    /// As [`Self::activate`]; an advertisement that fails is only logged.
    pub(crate) async fn confirm(
        &self,
        graph: knotrel_cluster::GraphId,
        epoch: Epoch,
    ) -> Result<(), ControlPlaneError> {
        if let Err(error) = self.advertise().await {
            tracing::warn!(%error, "capacity advertisement failed");
        }
        self.activate(graph, epoch).await
    }

    /// Waits, at most `wait`, for the owner of `graph` to activate it.
    pub(crate) async fn confirmation(
        &self,
        graph: &knotrel_cluster::GraphId,
        wait: Duration,
    ) -> Confirmation {
        let deadline = tokio::time::Instant::now() + wait;
        let mut pause = Duration::from_millis(10);
        loop {
            match self.entry(graph.clone()).await {
                Ok(Some(entry)) if entry.value.state == GraphState::Active => {
                    return Confirmation::Active(entry);
                }
                Ok(Some(entry)) if entry.value.state == GraphState::Loading => {}
                Ok(_) => return Confirmation::Abandoned,
                Err(error) => tracing::debug!(%error, "a creation's entry cannot be read"),
            }
            if tokio::time::Instant::now() + pause >= deadline {
                return Confirmation::Unknown;
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_millis(200));
        }
    }

    /// Marks `graph` as being finished by this node, unless it already is.
    pub(crate) fn begin_creation(&self, graph: &str) -> Option<Creating> {
        let graph: Arc<str> = Arc::from(graph);
        self.inner
            .creating
            .lock()
            .insert(Arc::clone(&graph))
            .then(|| Creating {
                node: self.clone(),
                graph,
            })
    }

    /// Whether `entry` is a creation placed on this node that it has not
    /// claimed yet ([`awaits`]).
    pub(crate) fn awaits_here(&self, entry: &CatalogEntry) -> bool {
        awaits(&self.inner.node, entry)
    }

    /// Gives up a creation placed on this node that it cannot finish: if
    /// `graph`'s entry is still `loading` and names this node, marks it
    /// `Deleting`, then removes it (with this node's claim, if any), which
    /// ends its reservation. The node that received the creation then
    /// answers 503 `unavailable`. Failures are logged: the entry then stays
    /// `loading` until it is deleted ([ADR 0031]).
    ///
    /// [ADR 0031]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0031-owner-loss-and-catalog-cleanup.md
    pub(crate) async fn abandon(&self, graph: &knotrel_cluster::GraphId) {
        let removed: Result<(), ControlPlaneError> = async {
            let Some(entry) = self.entry(graph.clone()).await?.filter(|entry| {
                entry.value.state == GraphState::Loading && entry.value.owner == self.inner.node
            }) else {
                return Ok(());
            };
            let deleting = self.mark_deleting(graph.clone(), entry.revision).await?;
            self.remove(graph.clone(), deleting.revision).await
        }
        .await;
        if let Err(error) = removed {
            tracing::warn!(%error, graph_id = graph.as_str(), "an abandoned creation was not removed");
        }
    }
}

/// The wall clock, in milliseconds since the Unix epoch: the time a
/// creation or a move request records.
pub(crate) fn wall_clock_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

/// Whether `entry` is a creation placed on `node` that it has not claimed
/// yet: `loading`, naming `node`, at epoch 0.
pub(crate) fn awaits(node: &ClusterNodeId, entry: &CatalogEntry) -> bool {
    entry.state == GraphState::Loading && entry.owner == *node && entry.epoch == Epoch::ZERO
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registered(node: &str, revision: u64, advertised: &str) -> Versioned<NodeRegistration> {
        Versioned {
            value: NodeRegistration {
                node: ClusterNodeId::new(node).unwrap(),
                lease: knotrel_cluster::LeaseId::new(1),
                client_url: format!("http://{node}"),
                internal_url: format!("http://{node}:1"),
                advertised: advertised.to_owned(),
            },
            revision: Revision::new(revision),
        }
    }

    fn id(node: &str) -> ClusterNodeId {
        ClusterNodeId::new(node).unwrap()
    }

    /// The tenant's graphs `counts`, spread.
    fn spread(counts: &BTreeMap<ClusterNodeId, u64>) -> TenantGraphs {
        TenantGraphs {
            counts: counts.clone(),
            spread: true,
        }
    }

    #[test]
    fn a_node_at_its_tenant_quota_has_no_room_for_the_tenant() {
        let capacity = Capacity::new(16, 100, None).with_tenant_quota(16);
        assert_eq!(Capacity::decode(&capacity.encode()), Some(capacity));
        assert_eq!(capacity.room().graphs, Some(84));
        assert_eq!(capacity.room_for(3).graphs, Some(13));
        assert_eq!(capacity.room_for(16).graphs, Some(0));
        assert_eq!(capacity.room_for(20).graphs, Some(0));
        // The smaller of the two rooms bounds the tenant.
        let crowded = Capacity::new(98, 100, None).with_tenant_quota(16);
        assert_eq!(crowded.room_for(3).graphs, Some(2));
        // An advertisement without the quota does not count it.
        assert_eq!(Capacity::new(16, 100, None).room_for(16).graphs, Some(84));
        // The node with the most room holds the tenant's maximum: the other
        // one is chosen, with the tenant's room reserved.
        let this = id("n3");
        let draining = Capacity::new(1, 1, None);
        let nodes = [
            registered(
                "n1",
                1,
                &Capacity::new(16, 100, None).with_tenant_quota(16).encode(),
            ),
            registered(
                "n2",
                2,
                &Capacity::new(17, 100, None).with_tenant_quota(20).encode(),
            ),
        ];
        let tenant = TenantGraphs {
            counts: BTreeMap::from([(id("n1"), 16), (id("n2"), 17)]),
            spread: false,
        };
        assert_eq!(
            choose(&this, draining, &nodes, &[], 0, &tenant),
            Choice::On {
                node: id("n2"),
                registration: Revision::new(2),
                room: Room {
                    graphs: Some(3),
                    bytes: None
                }
            }
        );
        // A tenant without graphs there fits on both: its room is the
        // smaller of the two, so n2's higher quota gives it the most.
        let other = TenantGraphs::default();
        assert!(matches!(
            choose(&this, draining, &nodes, &[], 0, &other),
            Choice::On { node, room, .. } if node == id("n2") && room.graphs == Some(20)
        ));
        // A node at its tenant quota places the tenant's graph elsewhere.
        let mut counted = tenant.clone();
        counted.add(id("n3"));
        assert_eq!(counted.on(&id("n3")), 1);
        let here = Capacity::new(1, 100, None).with_tenant_quota(1);
        assert!(matches!(
            choose(&this, here, &nodes, &[], 0, &counted),
            Choice::On { node, .. } if node == id("n2")
        ));
        // With no room for the tenant anywhere, this node answers.
        let everyone = TenantGraphs {
            counts: BTreeMap::from([(id("n1"), 16), (id("n2"), 20), (id("n3"), 1)]),
            spread: false,
        };
        assert_eq!(
            choose(&this, here, &nodes, &[], 0, &everyone),
            Choice::NoRoom { tenant_quota: true }
        );
    }

    #[test]
    fn capacities_round_trip_and_give_their_room() {
        let capacity = Capacity::new(3, 10, Some((10 << 20, 1)));
        assert_eq!(capacity.memory_used, 1 << 20);
        assert_eq!(Capacity::decode(&capacity.encode()), Some(capacity));
        assert_eq!(
            capacity.room(),
            Room {
                graphs: Some(7),
                bytes: Some(9 << 20)
            }
        );
        let unbudgeted = Capacity::new(12, 10, None);
        assert_eq!(
            unbudgeted.room(),
            Room {
                graphs: Some(0),
                bytes: None
            }
        );
        assert_eq!(Capacity::decode(&unbudgeted.encode()), Some(unbudgeted));
        for text in [
            "{}",
            "",
            r#"{"v":2,"graphs":0,"max_graphs":1,"memory_budget":null,"memory_used":0}"#,
        ] {
            assert_eq!(Capacity::decode(text), None, "{text}");
        }
    }

    #[test]
    fn kept_copies_are_not_graphs_but_hold_catalog_slots() {
        let plain = Capacity::new(2, 10, None);
        // An advertisement without the field reads as keeping no copy.
        let older = r#"{"v":1,"graphs":2,"max_graphs":10,"memory_budget":null,"memory_used":0}"#;
        assert_eq!(Capacity::decode(older), Some(plain));
        let keeping = plain.keeping(3);
        assert_eq!((keeping.graphs, keeping.kept_copies), (2, 3));
        assert_eq!(Capacity::decode(&keeping.encode()), Some(keeping));
        assert_eq!(keeping.room().graphs, Some(5));
        assert_eq!(Capacity::new(2, 4, None).keeping(3).room().graphs, Some(0));
        // Placement sees the slots a removed copy frees.
        let this = id("n1");
        let full = Capacity::new(10, 10, None);
        let nodes = [
            registered("n2", 2, &Capacity::new(1, 10, None).keeping(8).encode()),
            registered("n3", 3, &Capacity::new(5, 10, None).encode()),
        ];
        assert!(matches!(
            choose(&this, full, &nodes, &[], 1, &TenantGraphs::default()),
            Choice::On { node, .. } if node == id("n3")
        ));
        let nodes = [
            registered("n2", 4, &Capacity::new(1, 10, None).encode()),
            registered("n3", 3, &Capacity::new(5, 10, None).encode()),
        ];
        assert!(matches!(
            choose(&this, full, &nodes, &[], 1, &TenantGraphs::default()),
            Choice::On { node, .. } if node == id("n2")
        ));
    }

    #[test]
    fn placement_prefers_this_node_then_the_most_room() {
        let this = id("n1");
        let roomy = Capacity::new(0, 10, None);
        let full = Capacity::new(10, 10, None);
        let nodes = [
            registered("n1", 1, &full.encode()),
            registered("n2", 2, &Capacity::new(5, 10, None).encode()),
            registered("n3", 3, &Capacity::new(2, 10, Some((100, 0))).encode()),
            registered("n4", 4, &Capacity::new(2, 10, None).encode()),
            registered("n5", 5, "{}"),
            registered("n6", 6, &full.encode()),
            registered("n7", 7, &Capacity::new(2, 10, Some((100, 0))).encode()),
        ];
        assert_eq!(
            choose(&this, roomy, &nodes, &[], 1, &TenantGraphs::default()),
            Choice::Here
        );
        // Without room here: the most graphs, then unbounded bytes, then
        // the smaller identifier.
        assert_eq!(
            choose(&this, full, &nodes, &[], 1, &TenantGraphs::default()),
            Choice::On {
                node: id("n4"),
                registration: Revision::new(4),
                room: Room {
                    graphs: Some(8),
                    bytes: None
                }
            }
        );
        assert!(matches!(
            choose(&this, full, &nodes, &[id("n4")], 1, &TenantGraphs::default()),
            Choice::On { node, .. } if node == id("n3")
        ));
        // A node whose bytes cannot hold the graph is passed over.
        assert!(matches!(
            choose(&this, full, &nodes, &[id("n4")], 101, &TenantGraphs::default()),
            Choice::On { node, .. } if node == id("n2")
        ));
        // With no room anywhere, this node answers.
        let everyone = [id("n2"), id("n3"), id("n4"), id("n7")];
        assert_eq!(
            choose(&this, full, &nodes, &everyone, 1, &TenantGraphs::default()),
            Choice::NoRoom {
                tenant_quota: false
            }
        );
        // Spread: the node with the fewest of the tenant's graphs, this node
        // on a tie; a node without room is passed over even with fewer.
        let counts = BTreeMap::from([(id("n1"), 2), (id("n2"), 1), (id("n4"), 2), (id("n7"), 1)]);
        assert!(matches!(
            choose(&this, roomy, &nodes, &[], 1, &spread(&counts)),
            Choice::On { node, .. } if node == id("n3")
        ));
        let even = BTreeMap::from([
            (id("n1"), 1),
            (id("n2"), 1),
            (id("n3"), 1),
            (id("n4"), 1),
            (id("n6"), 0),
            (id("n7"), 1),
        ]);
        assert_eq!(
            choose(&this, roomy, &nodes, &[], 1, &spread(&even)),
            Choice::Here
        );
        assert!(matches!(
            choose(&this, full, &nodes, &[], 1, &spread(&counts)),
            Choice::On { node, .. } if node == id("n3")
        ));
    }
}
