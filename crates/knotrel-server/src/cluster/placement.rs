//! Where a new graph goes in cluster mode ([ADR 0030] decision 4): each
//! node advertises its capacity in its registration, and the node that
//! receives a creation chooses the owner from those advertisements,
//! preferring itself when it has room.
//!
//! [ADR 0030]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md

use std::sync::Arc;
use std::time::Duration;

use knotrel_cluster::{
    CatalogEntry, ClusterNodeId, ControlPlaneError, CreateOutcome, Epoch, GraphState, LeaseId,
    NodeRegistration, ReservationRequest, Revision, Room, TenantId, Versioned,
};
use serde::{Deserialize, Serialize};

use super::ClusterNode;

/// Memory figures are advertised in whole mebibytes (used rounded up), so
/// that a node registers again only when its use moves by a mebibyte.
const MEMORY_GRAIN: u64 = 1 << 20;

/// The capacity a node advertises for placement
/// ([`NodeRegistration::advertised`]): its persisted graphs against
/// `KNOTREL_MAX_GRAPHS`, and its accounted memory against
/// `KNOTREL_MEMORY_BUDGET` when one is set.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Capacity {
    /// Persisted (catalogued) graphs on the node.
    pub(crate) graphs: u64,
    /// `KNOTREL_MAX_GRAPHS`.
    pub(crate) max_graphs: u64,
    /// `KNOTREL_MEMORY_BUDGET`, or `None` without memory accounting.
    pub(crate) memory_budget: Option<u64>,
    /// Accounted bytes, reservations included, rounded up to a mebibyte.
    pub(crate) memory_used: u64,
}

impl Capacity {
    /// The capacity of a node with `graphs` of `max_graphs` persisted graphs
    /// and the accounted memory `memory` (`(budget, used)`), if any.
    pub(crate) fn new(graphs: u64, max_graphs: u64, memory: Option<(u64, u64)>) -> Self {
        let (memory_budget, memory_used) = match memory {
            Some((budget, used)) => (Some(budget), used.div_ceil(MEMORY_GRAIN) * MEMORY_GRAIN),
            None => (None, 0),
        };
        Self {
            graphs,
            max_graphs,
            memory_budget,
            memory_used,
        }
    }

    /// The advertised text: a JSON object with a format version `v`.
    pub(crate) fn encode(&self) -> String {
        serde_json::to_string(&Advertised {
            v: 1,
            capacity: *self,
        })
        .expect("a capacity always encodes")
    }

    /// The capacity a node advertised; `None` for text this release does
    /// not read (no advertisement yet, or a newer format): such a node is
    /// not chosen for another node's graph.
    pub(crate) fn decode(text: &str) -> Option<Self> {
        let advertised: Advertised = serde_json::from_str(text).ok()?;
        (advertised.v == 1).then_some(advertised.capacity)
    }

    /// The room left for a new graph: persisted graphs, and bytes when a
    /// memory budget is set.
    pub(crate) fn room(&self) -> Room {
        Room {
            graphs: Some(self.max_graphs.saturating_sub(self.graphs)),
            bytes: self
                .memory_budget
                .map(|budget| budget.saturating_sub(self.memory_used)),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Advertised {
    v: u32,
    #[serde(flatten)]
    capacity: Capacity,
}

/// Where a new persisted graph goes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Choice {
    /// On the node that received the creation.
    Here,
    /// On another node, whose room at `registration` the creation reserves
    /// in.
    On {
        node: ClusterNodeId,
        registration: Revision,
        room: Room,
    },
}

/// Chooses the owner of a new persisted graph of `bytes`: this node when
/// its own capacity `here` has room, else the registered node, other than
/// this one and those in `full`, whose advertised room is the largest
/// (graphs first, then bytes, then the smaller identifier), else this node
/// anyway, whose own limits then answer the creation as in 1.4.
pub(crate) fn choose(
    this: &ClusterNodeId,
    here: Capacity,
    nodes: &[Versioned<NodeRegistration>],
    full: &[ClusterNodeId],
    bytes: u64,
) -> Choice {
    if here.room().fits(1, bytes) {
        return Choice::Here;
    }
    nodes
        .iter()
        .filter(|node| node.value.node != *this && !full.contains(&node.value.node))
        .filter_map(|node| {
            let room = Capacity::decode(&node.value.advertised)?.room();
            room.fits(1, bytes).then_some((node, room))
        })
        .max_by(|(a, a_room), (b, b_room)| {
            (a_room.graphs, a_room.bytes.unwrap_or(u64::MAX))
                .cmp(&(b_room.graphs, b_room.bytes.unwrap_or(u64::MAX)))
                .then_with(|| b.value.node.cmp(&a.value.node))
        })
        .map_or(Choice::Here, |(node, room)| Choice::On {
            node: node.value.node.clone(),
            registration: node.revision,
            room,
        })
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
    /// This node's capacity now.
    pub(crate) fn capacity(&self) -> Capacity {
        let catalog = self.inner.persistence.catalog();
        let memory = self
            .inner
            .runtime
            .memory_usage()
            .map(|usage| (usage.budgets.global(), usage.accounted_bytes));
        Capacity::new(catalog.len() as u64, catalog.max_graphs(), memory)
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
        let advertised = self.capacity().encode();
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

    /// Chooses the owner of a new persisted graph of `bytes`, passing over
    /// the nodes in `full` ([`choose`]).
    ///
    /// # Errors
    ///
    /// The control plane's error reading the registrations.
    pub(crate) async fn placement(
        &self,
        full: &[ClusterNodeId],
        bytes: u64,
    ) -> Result<Choice, ControlPlaneError> {
        let nodes = self.inner.link.plane.nodes().await?;
        Ok(choose(
            &self.inner.node,
            self.capacity(),
            &nodes,
            full,
            bytes,
        ))
    }

    /// Creates `graph`'s catalog entry, in state `Loading` and naming
    /// `owner` (this node when `None`), with its creation key checked and
    /// `bytes` reserved on the owner in the same transaction ([ADR 0030]
    /// decision 1). On this node the room is not bounded: its own limits
    /// apply when it creates the graph. No cluster-wide tenant quota is
    /// applied yet: `KNOTREL_TENANT_MAX_GRAPHS` keeps counting each node's
    /// graphs.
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
        owner: Option<Owner>,
    ) -> Result<CreateOutcome, ControlPlaneError> {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| {
                u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
            });
        // Without a registration since this node joined, the control plane
        // refuses the stale revision here: no effect.
        let owner = owner.unwrap_or_else(|| Owner {
            node: self.inner.node.clone(),
            registration: self.inner.registration.lock().0,
            room: Room::UNBOUNDED,
        });
        self.inner
            .link
            .plane
            .create_graph(knotrel_cluster::NewGraph {
                graph,
                tenant,
                record,
                owner: owner.node,
                creation,
                tenant_max_graphs: None,
                reservation: ReservationRequest {
                    bytes,
                    registration: owner.registration,
                    room: owner.room,
                },
                now_ms,
            })
            .await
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
        let removed = match self.entry(graph.clone()).await {
            Ok(Some(entry))
                if entry.value.state == GraphState::Loading
                    && entry.value.owner == self.inner.node =>
            {
                match self.mark_deleting(graph.clone(), entry.revision).await {
                    Ok(deleting) => self.remove(graph.clone(), deleting.revision).await,
                    Err(error) => Err(error),
                }
            }
            Ok(_) => Ok(()),
            Err(error) => Err(error),
        };
        if let Err(error) = removed {
            tracing::warn!(%error, graph_id = graph.as_str(), "an abandoned creation was not removed");
        }
    }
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
        assert_eq!(choose(&this, roomy, &nodes, &[], 1), Choice::Here);
        // Without room here: the most graphs, then unbounded bytes, then
        // the smaller identifier.
        assert_eq!(
            choose(&this, full, &nodes, &[], 1),
            Choice::On {
                node: id("n4"),
                registration: Revision::new(4),
                room: Room {
                    graphs: Some(8),
                    bytes: None
                }
            }
        );
        let Choice::On { node, .. } = choose(&this, full, &nodes, &[id("n4")], 1) else {
            panic!("another node has room");
        };
        assert_eq!(node, id("n3"));
        // A node whose bytes cannot hold the graph is passed over.
        let Choice::On { node, .. } = choose(&this, full, &nodes, &[id("n4")], 101) else {
            panic!("another node has room");
        };
        assert_eq!(node, id("n2"));
        // With no room anywhere, this node answers.
        let everyone = [id("n2"), id("n3"), id("n4"), id("n7")];
        assert_eq!(choose(&this, full, &nodes, &everyone, 1), Choice::Here);
    }
}
