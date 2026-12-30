//! A deterministic multi-node harness on the in-memory control plane, for
//! migration and fault-injection tests.
//!
//! Each simulated node has its own [`MemoryClient`] (so it can be cut off or
//! given faults alone) and its own lease. Time moves only through
//! [`Harness::advance`], which moves the control plane's clock and the
//! monotonic instant passed to the coordinator together, after renewing the
//! leases of the nodes that are up. A crashed node stops renewing, so its
//! lease, and every claim bound to it, expires one TTL later.

#![allow(dead_code)] // Each test binary uses part of the harness.

pub mod etcd;
pub mod scripted;

use std::future::Future;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use knotrel_cluster::{
    CatalogEntry, Claim, ClaimRequest, ClusterNodeId, ControlPlane, Epoch, GraphId, LeaseId,
    LeaseTtl, MemoryClient, MemoryControlPlane, MigrationRecord, NewGraph, NodeRegistration,
    ReservationRequest, Room, TenantId, Versioned,
};

/// Lease time-to-live of every simulated node.
pub const TTL: Duration = Duration::from_secs(10);

/// Runs an in-memory control-plane future to completion. Every operation of
/// [`MemoryControlPlane`] completes when called, so one poll is enough.
pub fn ready<T>(future: impl Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("in-memory operations complete at once"),
    }
}

/// One simulated node.
#[derive(Debug)]
pub struct Node {
    /// Its identifier.
    pub id: ClusterNodeId,
    /// Its connection to the control plane.
    pub cp: MemoryClient,
    /// Its current lease.
    pub lease: LeaseId,
    /// Whether its process runs (and renews its lease).
    pub up: bool,
}

/// Several nodes and one created graph, owned by node 0 at epoch 1.
#[derive(Debug)]
pub struct Harness {
    /// The shared control plane.
    pub plane: MemoryControlPlane,
    /// The nodes, `n0`, `n1`, ...
    pub nodes: Vec<Node>,
    /// The graph.
    pub graph: GraphId,
    /// A connection of the test itself, never cut off, for inspection.
    inspector: MemoryClient,
    base: Instant,
    elapsed: Duration,
}

impl Harness {
    /// `count` registered nodes and a graph created, claimed at epoch 1 and
    /// activated by node 0.
    pub fn new(count: usize) -> Self {
        let plane = MemoryControlPlane::new();
        let mut nodes = Vec::new();
        for index in 0..count {
            let id = ClusterNodeId::new(format!("n{index}")).unwrap();
            let cp = plane.connect();
            let lease = register(&cp, &id);
            nodes.push(Node {
                id,
                cp,
                lease,
                up: true,
            });
        }
        let graph = GraphId::new("g_moving").unwrap();
        let this = Self {
            inspector: plane.connect(),
            plane,
            nodes,
            graph,
            base: Instant::now(),
            elapsed: Duration::ZERO,
        };
        let owner = &this.nodes[0];
        ready(
            owner.cp.create_graph(NewGraph {
                graph: this.graph.clone(),
                tenant: TenantId::named("acme").unwrap(),
                record: "{}".into(),
                owner: owner.id.clone(),
                creation: None,
                tenant_max_graphs: None,
                reservation: ReservationRequest {
                    bytes: 1,
                    registration: ready(owner.cp.node(owner.id.clone()))
                        .unwrap()
                        .expect("node 0 is registered")
                        .revision,
                    room: Room::UNBOUNDED,
                },
                replica_set: None,
                now_ms: 0,
            }),
        )
        .unwrap();
        let claim = ready(owner.cp.claim(ClaimRequest {
            graph: this.graph.clone(),
            node: owner.id.clone(),
            lease: owner.lease,
            expected_epoch: Epoch::ZERO,
        }))
        .unwrap();
        assert_eq!(claim.value.epoch, Epoch::new(1));
        ready(
            owner
                .cp
                .activate_graph(this.graph.clone(), owner.id.clone(), Epoch::new(1)),
        )
        .unwrap();
        this
    }

    /// Node `index`.
    pub fn node(&self, index: usize) -> &Node {
        &self.nodes[index]
    }

    /// Node `index`'s connection.
    pub fn cp(&self, index: usize) -> &MemoryClient {
        &self.nodes[index].cp
    }

    /// The monotonic time passed to the coordinator.
    pub fn now(&self) -> Instant {
        self.base + self.elapsed
    }

    /// Renews the lease of every node that is up and reachable, then moves
    /// time forward by `by` (which expires the leases of the others when
    /// due). Keep `by` below [`TTL`] to keep live nodes' leases.
    pub fn advance(&mut self, by: Duration) {
        for node in &self.nodes {
            if node.up {
                // A node cut off from the control plane cannot renew.
                let _ = ready(node.cp.keep_alive(node.lease));
            }
        }
        self.plane.advance(by);
        self.elapsed += by;
    }

    /// Stops node `index`'s process: it no longer renews its lease. Its
    /// in-process move state is the caller's to drop.
    pub fn crash(&mut self, index: usize) {
        self.nodes[index].up = false;
    }

    /// Restarts node `index`: waits, in steps that keep the other nodes'
    /// leases, until its old lease expired, then grants a new lease and
    /// registers again (ADR 0026 decision 5).
    pub fn restart(&mut self, index: usize) {
        self.nodes[index].up = false;
        let step = TTL / 2;
        for _ in 0..3 {
            self.advance(step);
        }
        let node = &mut self.nodes[index];
        node.lease = register(&node.cp, &node.id);
        node.up = true;
    }

    /// A scripted connection over node `index`'s link (cut off and given
    /// faults with it).
    pub fn scripted(&self, index: usize) -> scripted::Scripted {
        scripted::Scripted::new(self.nodes[index].cp.clone())
    }

    /// The graph's catalog entry.
    pub fn entry(&self) -> Versioned<CatalogEntry> {
        ready(self.inspector.graph(self.graph.clone()))
            .unwrap()
            .unwrap()
    }

    /// The graph's claim, if any.
    pub fn claim(&self) -> Option<Claim> {
        ready(self.inspector.claim_of(self.graph.clone()))
            .unwrap()
            .map(|claim| claim.value)
    }

    /// The graph's migration record, if any.
    pub fn record(&self) -> Option<Versioned<MigrationRecord>> {
        ready(self.inspector.migration(self.graph.clone())).unwrap()
    }

    /// Re-claims the graph for node `index` at the next epoch after a
    /// restart (the catalog must name it and no claim may remain).
    pub fn reclaim(&self, index: usize) -> Result<Epoch, knotrel_cluster::ControlPlaneError> {
        let node = &self.nodes[index];
        let entry = self.entry();
        ready(node.cp.claim(ClaimRequest {
            graph: self.graph.clone(),
            node: node.id.clone(),
            lease: node.lease,
            expected_epoch: entry.value.epoch,
        }))
        .map(|claim| claim.value.epoch)
    }
}

fn register(cp: &MemoryClient, id: &ClusterNodeId) -> LeaseId {
    let lease = ready(cp.grant_lease(LeaseTtl::from_secs(TTL.as_secs()).unwrap()))
        .unwrap()
        .lease;
    ready(cp.register_node(NodeRegistration {
        node: id.clone(),
        lease,
        client_url: format!("https://{id}.example"),
        internal_url: format!("http://{id}.internal"),
        advertised: String::new(),
    }))
    .unwrap();
    lease
}
