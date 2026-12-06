//! This node's membership in a cluster (experimental, new in 1.5,
//! [ADR 0024] to [ADR 0027]).
//!
//! In cluster mode ([`crate::ServerConfig::with_cluster`]) a [`ClusterNode`]
//! connects the server to the control plane:
//!
//! - **Lease and registration.** It holds one node lease, registered with
//!   this node's identifier and advertised client URL, and renews it. Its
//!   local lease deadline is the instant the last successful renewal was
//!   *sent*, plus the time-to-live, minus a drift margin ([ADR 0026]
//!   decision 4), on the monotonic [`LeaseClock`].
//! - **Claims.** It remembers the ownership claims it holds, all bound to its
//!   lease, and the newest epoch it claimed for each graph (the in-memory
//!   record of decision 3, valid for the life of the process).
//! - **Fencing.** It is the runtime's [`OwnershipProvider`]: a created graph
//!   is [`Ownership::Owned`] only while this node holds its claim and the
//!   lease deadline has not passed. The answer comes from memory, under a
//!   short mutex, as the runtime requires.
//! - **Creation.** A graph created through this node is placed on it
//!   ([`ClusterNode::place`]): its catalog entry is created naming this
//!   node, the node claims it at epoch 1, creates it locally and activates
//!   the entry ([ADR 0030] decisions 1 and 2, without placement on another
//!   node, which is planned).
//! - **Routing.** [`ClusterNode::locate`] reads a graph's catalog entry and
//!   its owner's registration, so the HTTP layer can answer a request for a
//!   graph this node does not serve ([ADR 0027]).
//!
//! # Lease maintenance
//!
//! A background task (started when the node is built inside a Tokio
//! runtime) joins the cluster, then renews the lease every
//! [`LeaseTiming::renew_every`]. When a renewal fails with
//! [`Conflict::LeaseNotFound`] the lease expired: every claim bound to it is
//! gone, so the node forgets them at once (it already stopped serving, since
//! the local deadline ends before the control plane's expiry by the drift
//! margin), joins again with a new lease and claims again each graph whose
//! catalog entry still names it at the epoch it recorded ([ADR 0026]
//! decision 5). A graph whose entry names another owner or an unexpected
//! epoch is quarantined. Any other failure leaves the lease as it is: the
//! deadline passes by itself if renewals keep failing.
//!
//! Restarting a node is not covered here: a restarted node holds no claim,
//! so its created graphs answer 503 `graph_owner_unavailable` until claims
//! are recovered from the data directory (planned with the catalog epoch
//! record of #161).
//!
//! [ADR 0024]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0024-whole-graph-distribution.md
//! [ADR 0026]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md
//! [ADR 0027]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0027-owner-routing-and-no-effect-answers.md
//! [ADR 0030]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use knotrel_cluster::{
    CatalogEntry, ClaimRequest, ClusterNodeId, Conflict, ControlPlane, ControlPlaneError, Epoch,
    GraphState as CatalogState, LeaseId, LeaseTtl, MigrationState, NodeRegistration, TenantId,
};
use knotrel_runtime::{
    LeaseClock, Ownership, OwnershipLease, OwnershipProvider, Runtime, SystemClock,
};
use parking_lot::Mutex;

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

use crate::ClusterSettings;
use crate::api::{ErrorCode, error_response};
use crate::service::GraphState;

/// The lease time-to-live and renewal pacing of a node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LeaseTiming {
    /// Time-to-live requested for the node lease.
    pub(crate) ttl: LeaseTtl,
    /// Interval between renewals: a third of the time-to-live, so two
    /// renewals can fail before the deadline passes.
    pub(crate) renew_every: Duration,
    /// Margin subtracted from each deadline for clock-rate drift between
    /// this node and the control plane ([ADR 0029] condition 5).
    ///
    /// [ADR 0029]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md
    pub(crate) drift: Duration,
}

impl LeaseTiming {
    /// The production timing: a 10 s lease renewed every 3 s, with a 1 s
    /// drift margin (a clock-rate error of up to 10 % is tolerated).
    pub(crate) fn standard() -> Self {
        Self {
            ttl: LeaseTtl::from_secs(10).expect("10 s is a valid lease time-to-live"),
            renew_every: Duration::from_secs(3),
            drift: Duration::from_secs(1),
        }
    }
}

/// How a node reaches the control plane: the etcd implementation in
/// production, any [`ControlPlane`] for embedded callers' tests.
#[derive(Clone)]
pub(crate) struct ControlPlaneLink {
    pub(crate) plane: Arc<dyn ControlPlane>,
    pub(crate) clock: Arc<dyn LeaseClock>,
    pub(crate) timing: LeaseTiming,
    /// Whether the background task renews the lease; tests that drive the
    /// lease by hand turn it off.
    pub(crate) background: bool,
}

impl std::fmt::Debug for ControlPlaneLink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlPlaneLink")
            .field("plane", &self.plane)
            .field("timing", &self.timing)
            .field("background", &self.background)
            .finish_non_exhaustive()
    }
}

impl PartialEq for ControlPlaneLink {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.plane, &other.plane)
            && Arc::ptr_eq(&self.clock, &other.clock)
            && self.timing == other.timing
            && self.background == other.background
    }
}

impl Eq for ControlPlaneLink {}

// `ServerConfig` and `ClusterSettings` hold a link and must stay unwind
// safe, as they were in 1.4. The control plane and the clock are shared
// trait objects used through `&self`; their implementations keep their own
// state consistent under their locks, so observing them after a caught
// panic breaks no invariant of the link itself.
impl std::panic::UnwindSafe for ControlPlaneLink {}
impl std::panic::RefUnwindSafe for ControlPlaneLink {}

impl ControlPlaneLink {
    /// The etcd control plane of `settings`, on the system clock.
    ///
    /// # Errors
    ///
    /// The control plane's error when the TLS files cannot be loaded.
    pub(crate) fn etcd(settings: &ClusterSettings) -> Result<Self, ControlPlaneError> {
        let etcd = settings
            .etcd()
            .expect("with_cluster refuses settings without a control plane");
        let config = knotrel_cluster::EtcdConfig::new(
            etcd.endpoints.clone(),
            &etcd.ca_file,
            &etcd.cert_file,
            &etcd.key_file,
        );
        Ok(Self {
            plane: Arc::new(knotrel_cluster::EtcdControlPlane::connect(config)?),
            clock: Arc::new(SystemClock),
            timing: LeaseTiming::standard(),
            background: true,
        })
    }
}

/// Where a new graph goes ([`ClusterNode::placement`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Placement {
    /// On this node, which creates the catalog entry naming itself, claims
    /// the graph and creates it locally.
    Here,
}

/// The node lease, as this node knows it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LeaseState {
    /// No lease: before joining, or after the lease expired.
    None,
    /// A registered lease and its local deadline.
    Held { lease: LeaseId, deadline: Instant },
}

/// What a node knows about its own claims.
#[derive(Debug, Default)]
struct Claims {
    /// Claims held under the current lease, by graph identifier.
    held: HashMap<Arc<str>, Epoch>,
    /// The newest epoch this process recorded before claiming each graph
    /// ([ADR 0026] decision 3), with the graph's tenant; kept across lease
    /// losses.
    recorded: HashMap<Arc<str>, (knotrel_runtime::TenantId, Epoch)>,
}

/// Where a graph lives, as this node reads the catalog.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Located {
    /// The catalog has no entry, or the entry is being deleted (answered
    /// like an unknown graph).
    Missing,
    /// The catalog names another node, registered with a client URL.
    Elsewhere { tenant: TenantId, hint: OwnerHint },
    /// The graph is moving to this node: the move committed, and this node
    /// has not claimed it yet (503 `graph_moving`).
    Arriving { tenant: TenantId },
    /// Nobody can answer for the graph now: its owner is not registered, or
    /// this node is the owner but holds no claim (503
    /// `graph_owner_unavailable`).
    Unavailable { tenant: TenantId },
    /// The catalog could not be read (503 `graph_owner_unavailable`; the
    /// tenant is unknown, so nothing is revealed).
    Unreachable,
}

/// The `owner` object of a 421 `graph_not_owned` answer.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub(crate) struct OwnerHint {
    /// The owner's node identifier.
    pub(crate) node: String,
    /// The client URL the owner registered under its own identity.
    pub(crate) url: String,
    /// The catalog epoch, as a decimal string.
    pub(crate) epoch: String,
}

/// This node's view of its cluster membership; cheap to clone.
#[derive(Clone)]
pub(crate) struct ClusterNode {
    inner: Arc<Inner>,
}

struct Inner {
    node: ClusterNodeId,
    client_url: String,
    internal_url: String,
    link: ControlPlaneLink,
    cutover: Duration,
    runtime: Runtime<GraphState>,
    /// The lease and claims, shared with the runtime's fencing. Kept apart
    /// from the node so the runtime never holds the node (and through it
    /// itself).
    state: Arc<Ownerships>,
    /// Serializes joining and renewing, so a renewal never races a rejoin.
    membership: tokio::sync::Mutex<()>,
}

/// The lease and claims of a node: its [`OwnershipProvider`].
#[derive(Debug)]
pub(crate) struct Ownerships {
    lease: Mutex<LeaseState>,
    claims: Mutex<Claims>,
}

impl OwnershipProvider for Ownerships {
    fn ownership(&self, graph: &knotrel_runtime::GraphId) -> Ownership {
        let LeaseState::Held { deadline, .. } = *self.lease.lock() else {
            return Ownership::Unavailable;
        };
        match self.claims.lock().held.get(graph.as_str()) {
            Some(epoch) => Ownership::Owned(OwnershipLease::new(epoch.get(), deadline)),
            None => Ownership::Unavailable,
        }
    }
}

impl std::fmt::Debug for ClusterNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterNode")
            .field("node", &self.inner.node)
            .field("lease", &*self.inner.state.lease.lock())
            .finish_non_exhaustive()
    }
}

impl ClusterNode {
    /// A node of `settings` on `runtime`, reaching the control plane through
    /// `link`. It has no lease yet: [`Self::join`] (or the background task
    /// started by [`Self::start`]) registers it.
    pub(crate) fn new(
        settings: &ClusterSettings,
        link: ControlPlaneLink,
        runtime: Runtime<GraphState>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                node: settings.cluster_node_id().clone(),
                client_url: settings.advertise_url().to_owned(),
                internal_url: internal_url(settings),
                link,
                cutover: settings.cutover_timeout(),
                runtime,
                state: Arc::new(Ownerships {
                    lease: Mutex::new(LeaseState::None),
                    claims: Mutex::new(Claims::default()),
                }),
                membership: tokio::sync::Mutex::new(()),
            }),
        }
    }

    /// Starts the background lease maintenance when the node was built
    /// inside a Tokio runtime and its link asks for it. The task holds a
    /// weak reference and ends with the node.
    pub(crate) fn start(&self) {
        if !self.inner.link.background {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let weak = Arc::downgrade(&self.inner);
        let every = self.inner.link.timing.renew_every;
        handle.spawn(async move {
            loop {
                let Some(inner) = weak.upgrade() else { return };
                let node = ClusterNode { inner };
                let pause = match node.maintain().await {
                    Ok(()) => every,
                    // Retry sooner after a failure, while the deadline lasts.
                    Err(_) => every / 3,
                };
                drop(node);
                tokio::time::sleep(pause).await;
            }
        });
    }

    /// One maintenance step: join when there is no lease, else renew.
    pub(crate) async fn maintain(&self) -> Result<(), ControlPlaneError> {
        let held = matches!(*self.inner.state.lease.lock(), LeaseState::Held { .. });
        if held {
            self.renew().await
        } else {
            self.join().await
        }
    }

    /// The runtime fencing of this node: its claims and lease, on its
    /// lease clock.
    pub(crate) fn fencing(&self) -> knotrel_runtime::Fencing {
        knotrel_runtime::Fencing::new(
            Arc::clone(&self.inner.state) as Arc<dyn OwnershipProvider>,
            Arc::clone(&self.inner.link.clock),
        )
    }

    /// Whether this node may serve `graph` now: it holds the graph's claim
    /// and its lease deadline has not passed.
    pub(crate) fn serves(&self, graph: &knotrel_runtime::GraphId) -> bool {
        match self.inner.state.ownership(graph) {
            Ownership::Owned(lease) => self.inner.link.clock.now() < lease.deadline,
            _ => false,
        }
    }

    /// The bound of a planned move's write cutover
    /// (`KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS`).
    pub(crate) fn cutover(&self) -> Duration {
        self.inner.cutover
    }

    /// Grants a lease, registers this node under it and claims again the
    /// graphs this process recorded. Does nothing while a lease is held.
    ///
    /// # Errors
    ///
    /// The control plane's error; nothing is held then, and a lease granted
    /// before a failed registration is revoked (best effort).
    pub(crate) async fn join(&self) -> Result<(), ControlPlaneError> {
        let _membership = self.inner.membership.lock().await;
        if matches!(*self.inner.state.lease.lock(), LeaseState::Held { .. }) {
            return Ok(());
        }
        let plane = &self.inner.link.plane;
        let sent = self.inner.link.clock.now();
        let grant = plane.grant_lease(self.inner.link.timing.ttl).await?;
        let registration = NodeRegistration {
            node: self.inner.node.clone(),
            lease: grant.lease,
            client_url: self.inner.client_url.clone(),
            internal_url: self.inner.internal_url.clone(),
            // Capacity advertisement is planned with placement (#161).
            advertised: "{}".to_owned(),
        };
        if let Err(error) = plane.register_node(registration).await {
            let _ = plane.revoke_lease(grant.lease).await;
            return Err(error);
        }
        *self.inner.state.lease.lock() = LeaseState::Held {
            lease: grant.lease,
            deadline: self.deadline_from(sent, grant.ttl),
        };
        tracing::info!(node = %self.inner.node, lease = grant.lease.get(), "joined the cluster");
        self.reclaim(grant.lease).await;
        Ok(())
    }

    /// Renews the lease. On [`Conflict::LeaseNotFound`] the lease and every
    /// claim are dropped, and the next [`Self::maintain`] joins again.
    ///
    /// # Errors
    ///
    /// The control plane's error.
    pub(crate) async fn renew(&self) -> Result<(), ControlPlaneError> {
        let _membership = self.inner.membership.lock().await;
        let LeaseState::Held { lease, .. } = *self.inner.state.lease.lock() else {
            return Ok(());
        };
        let sent = self.inner.link.clock.now();
        match self.inner.link.plane.keep_alive(lease).await {
            Ok(ttl) => {
                let deadline = self.deadline_from(sent, ttl);
                let mut state = self.inner.state.lease.lock();
                if let LeaseState::Held {
                    lease: current,
                    deadline: previous,
                } = *state
                    && current == lease
                {
                    // Deadlines only move forward while the lease is held.
                    *state = LeaseState::Held {
                        lease,
                        deadline: deadline.max(previous),
                    };
                }
                Ok(())
            }
            Err(ControlPlaneError::Conflict(Conflict::LeaseNotFound { .. })) => {
                self.lose_lease(lease);
                Ok(())
            }
            Err(error) => {
                tracing::warn!(node = %self.inner.node, %error, "lease renewal failed");
                Err(error)
            }
        }
    }

    /// Forgets `lease` and the claims bound to it.
    fn lose_lease(&self, lease: LeaseId) {
        let mut state = self.inner.state.lease.lock();
        if matches!(*state, LeaseState::Held { lease: current, .. } if current == lease) {
            *state = LeaseState::None;
            drop(state);
            self.inner.state.claims.lock().held.clear();
            tracing::warn!(node = %self.inner.node, "node lease expired; claims dropped");
        }
    }

    /// The local deadline of a renewal sent at `sent` that granted `ttl`.
    fn deadline_from(&self, sent: Instant, ttl: LeaseTtl) -> Instant {
        (sent + ttl.as_duration())
            .checked_sub(self.inner.link.timing.drift)
            .unwrap_or(sent)
    }

    /// The current lease and its deadline, if one is held.
    fn lease(&self) -> Option<(LeaseId, Instant)> {
        match *self.inner.state.lease.lock() {
            LeaseState::Held { lease, deadline } => Some((lease, deadline)),
            LeaseState::None => None,
        }
    }

    /// Whether this node's lease deadline is valid now.
    pub(crate) fn has_valid_lease(&self) -> bool {
        self.lease()
            .is_some_and(|(_, deadline)| self.inner.link.clock.now() < deadline)
    }

    /// Claims `graph` at the epoch after `expected`, recording the epoch
    /// first ([ADR 0026] decision 3).
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Unavailable`] without a valid lease; otherwise
    /// the control plane's error. After [`ControlPlaneError::OutcomeUnknown`]
    /// the epoch stays recorded, so a later claim accepts the catalog at
    /// either epoch.
    pub(crate) async fn claim(
        &self,
        tenant: &knotrel_runtime::TenantId,
        graph: &knotrel_cluster::GraphId,
        expected: Epoch,
    ) -> Result<Epoch, ControlPlaneError> {
        let Some((lease, _)) = self.lease().filter(|_| self.has_valid_lease()) else {
            return Err(ControlPlaneError::Unavailable(
                "this node holds no valid lease".into(),
            ));
        };
        let next = expected
            .next()
            .ok_or(ControlPlaneError::Conflict(Conflict::EpochExhausted))?;
        let key: Arc<str> = graph.as_str().into();
        self.inner
            .state
            .claims
            .lock()
            .recorded
            .insert(Arc::clone(&key), (tenant.clone(), next));
        let claimed = self
            .inner
            .link
            .plane
            .claim(ClaimRequest {
                graph: graph.clone(),
                node: self.inner.node.clone(),
                lease,
                expected_epoch: expected,
            })
            .await?;
        let epoch = claimed.value.epoch;
        let mut claims = self.inner.state.claims.lock();
        // A lease lost while the claim was in flight dropped every claim.
        if matches!(*self.inner.state.lease.lock(), LeaseState::Held { lease: current, .. } if current == lease)
        {
            claims.held.insert(key, epoch);
        }
        Ok(epoch)
    }

    /// Forgets the claim of `graph` (after a release or a deletion).
    pub(crate) fn forget(&self, graph: &str) {
        let mut claims = self.inner.state.claims.lock();
        claims.held.remove(graph);
        claims.recorded.remove(graph);
    }

    /// Claims again, under the new `lease`, every graph whose catalog entry
    /// still names this node at the epoch it recorded, or one less (a claim
    /// recorded whose transaction failed). A graph catalogued under another
    /// owner or epoch is quarantined; one the catalog no longer has is
    /// forgotten; one whose entry cannot be read is retried at the next
    /// join.
    async fn reclaim(&self, lease: LeaseId) {
        let recorded: Vec<(Arc<str>, knotrel_runtime::TenantId, Epoch)> = self
            .inner
            .state
            .claims
            .lock()
            .recorded
            .iter()
            .map(|(graph, (tenant, epoch))| (Arc::clone(graph), tenant.clone(), *epoch))
            .collect();
        for (key, tenant, epoch) in recorded {
            let Ok(graph) = knotrel_cluster::GraphId::new(&*key) else {
                continue;
            };
            let entry = match self.inner.link.plane.graph(graph.clone()).await {
                Ok(Some(entry)) => entry.value,
                Ok(None) => {
                    self.forget(&key);
                    continue;
                }
                Err(_) => continue,
            };
            let accepted = epoch.get().checked_sub(1).map(Epoch::new);
            if entry.owner != self.inner.node
                || (entry.epoch != epoch && Some(entry.epoch) != accepted)
            {
                tracing::error!(
                    graph = %key,
                    owner = %entry.owner,
                    epoch = entry.epoch.get(),
                    recorded = epoch.get(),
                    "the catalog names another owner or epoch; quarantining this copy"
                );
                self.quarantine(&tenant, &key);
                self.forget(&key);
                continue;
            }
            if self.lease().map(|(current, _)| current) != Some(lease) {
                return;
            }
            if let Err(error) = self.claim(&tenant, &graph, entry.epoch).await {
                tracing::warn!(graph = %key, %error, "claiming the graph again failed");
            }
        }
    }

    /// Quarantines the local copy of `graph`, if this node has one.
    fn quarantine(&self, tenant: &knotrel_runtime::TenantId, graph: &str) {
        let Ok(id) = knotrel_runtime::GraphId::parse(graph) else {
            return;
        };
        if let Ok(handle) = self.inner.runtime.get(tenant, &id) {
            handle.quarantine();
        }
    }

    /// Chooses the node a new graph is placed on ([ADR 0030] decision 1).
    ///
    /// The single seam of placement: today every graph is placed on the
    /// node that receives the creation. Placement on another node, by
    /// capacity, replaces this function (planned).
    ///
    /// [ADR 0030]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md
    pub(crate) fn placement(
        &self,
        _tenant: &TenantId,
        _record: &knotrel_runtime::GraphRecord,
    ) -> Placement {
        Placement::Here
    }

    /// Creates `graph`'s catalog entry, in state `Loading` and naming this
    /// node as its owner, with its creation key checked in the same
    /// transaction ([ADR 0030] decision 1). No cluster-wide tenant quota is
    /// applied yet (a separate cluster setting, planned):
    /// `KNOTREL_TENANT_MAX_GRAPHS` keeps counting this node's graphs.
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
        record: &knotrel_runtime::GraphRecord,
        creation: Option<knotrel_cluster::CreationRequest>,
    ) -> Result<knotrel_cluster::CreateOutcome, ControlPlaneError> {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| {
                u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
            });
        self.inner
            .link
            .plane
            .create_graph(knotrel_cluster::NewGraph {
                graph,
                tenant,
                record: encode_record(record),
                owner: self.inner.node.clone(),
                creation,
                tenant_max_graphs: None,
                now_ms,
            })
            .await
    }

    /// Marks `graph` `Active` once this node holds it at `epoch`: the
    /// owner's confirmation of a creation ([ADR 0030] decision 2).
    ///
    /// # Errors
    ///
    /// The control plane's error.
    ///
    /// [ADR 0030]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md
    pub(crate) async fn activate(
        &self,
        graph: knotrel_cluster::GraphId,
        epoch: Epoch,
    ) -> Result<(), ControlPlaneError> {
        self.inner
            .link
            .plane
            .activate_graph(graph, self.inner.node.clone(), epoch)
            .await
            .map(drop)
    }

    /// Whether the catalog entry `entry` names this node as the owner.
    pub(crate) fn owns_entry(&self, entry: &CatalogEntry) -> bool {
        entry.owner == self.inner.node
    }

    /// Reads where `graph` lives, for a request this node does not serve.
    ///
    /// Two linearizable reads at most: the catalog entry, then the owner's
    /// registration when another node owns it.
    pub(crate) async fn locate(&self, graph: &knotrel_cluster::GraphId) -> Located {
        let plane = &self.inner.link.plane;
        let entry: CatalogEntry = match plane.graph(graph.clone()).await {
            Ok(Some(entry)) => entry.value,
            Ok(None) => return Located::Missing,
            Err(_) => return Located::Unreachable,
        };
        let tenant = entry.tenant.clone();
        match entry.state {
            CatalogState::Deleting => return Located::Missing,
            CatalogState::Loading | CatalogState::Active => {}
        }
        if entry.owner == self.inner.node {
            // Owned here, yet not served: a committed move awaiting this
            // node's claim, or no claim (lease lost, or not yet claimed).
            return match plane.migration(graph.clone()).await {
                Ok(Some(record))
                    if record.value.destination == self.inner.node
                        && matches!(record.value.state, MigrationState::Committed { .. }) =>
                {
                    Located::Arriving { tenant }
                }
                _ => Located::Unavailable { tenant },
            };
        }
        match plane.node(entry.owner.clone()).await {
            Ok(Some(registration)) => Located::Elsewhere {
                tenant,
                hint: OwnerHint {
                    node: entry.owner.as_str().to_owned(),
                    url: registration.value.client_url,
                    epoch: entry.epoch.get().to_string(),
                },
            },
            Ok(None) => Located::Unavailable { tenant },
            Err(_) => Located::Unreachable,
        }
    }
}

/// How long a client waits before retrying a graph that is moving: the
/// cutover bound, rounded up to whole seconds (`Retry-After`).
fn retry_after(cutover: Duration) -> axum::http::HeaderValue {
    let secs = cutover.as_millis().div_ceil(1000).max(1);
    axum::http::HeaderValue::from_str(&secs.to_string()).expect("digits are a valid header value")
}

/// 503 `graph_owner_unavailable`: this node cannot answer for the graph and
/// applied nothing ([ADR 0027] decision 4).
///
/// [ADR 0027]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0027-owner-routing-and-no-effect-answers.md
pub(crate) fn owner_unavailable() -> Response {
    error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::GraphOwnerUnavailable,
        "this node cannot answer for the graph now and applied nothing; retry later, on this or \
         another node"
            .into(),
    )
}

/// 503 `graph_moving` with `Retry-After`: the graph is moving and nothing
/// was applied ([ADR 0027] decision 4, [ADR 0028] decision 5).
///
/// [ADR 0027]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0027-owner-routing-and-no-effect-answers.md
/// [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md
pub(crate) fn moving(cutover: Duration) -> Response {
    let mut response = error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::GraphMoving,
        "the graph is moving to another node and nothing was applied; retry after Retry-After"
            .into(),
    );
    response
        .headers_mut()
        .insert(axum::http::header::RETRY_AFTER, retry_after(cutover));
    response
}

/// The body of a 421 `graph_not_owned` answer: the usual error body and the
/// owner hint.
#[derive(serde::Serialize)]
struct NotOwnedBody {
    result: &'static str,
    code: ErrorCode,
    message: &'static str,
    owner: OwnerHint,
}

/// 421 `graph_not_owned`: another node owns the graph, named by `hint`, and
/// nothing was applied here ([ADR 0027] decision 4).
///
/// [ADR 0027]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0027-owner-routing-and-no-effect-answers.md
pub(crate) fn not_owned(hint: OwnerHint) -> Response {
    (
        StatusCode::MISDIRECTED_REQUEST,
        axum::Json(NotOwnedBody {
            result: "error",
            code: ErrorCode::GraphNotOwned,
            message: "another node owns the graph and nothing was applied here; send the same \
                      request to owner.url",
            owner: hint,
        }),
    )
        .into_response()
}

/// The answer to a request for a created graph that this node does not
/// serve, once the catalog says where it lives: `None` when the graph is
/// unknown in `tenant`'s scope (the caller answers 404 `graph_not_found`).
pub(crate) fn answer(located: Located, tenant: &TenantId, cutover: Duration) -> Option<Response> {
    let in_scope = |owner_tenant: &TenantId| owner_tenant == tenant;
    match located {
        Located::Missing => None,
        Located::Unreachable => Some(owner_unavailable()),
        Located::Elsewhere {
            tenant: owner,
            hint,
        } => in_scope(&owner).then(|| not_owned(hint)),
        Located::Arriving { tenant: owner } => in_scope(&owner).then(|| moving(cutover)),
        Located::Unavailable { tenant: owner } => in_scope(&owner).then(owner_unavailable),
    }
}

/// Looks up a created graph for a route that only its owner serves (data,
/// feeder, snapshot, backup and replace routes), after the caller resolved
/// and authorized `tenant` ([ADR 0027] decision 2).
///
/// Without cluster mode this is the registry lookup of 1.4: the handle, or
/// 404 `graph_not_found`. In cluster mode a graph is served only while this
/// node holds its claim and a valid lease; otherwise the catalog decides the
/// answer ([`answer`]): 421 with the owner hint, 503 `graph_moving`, 503
/// `graph_owner_unavailable`, or 404 when the graph is not in the tenant's
/// scope. A local copy the catalog does not know is never served (503).
///
/// [ADR 0027]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0027-owner-routing-and-no-effect-answers.md
pub(crate) async fn owned_graph(
    service: &crate::service::Service,
    tenant: &knotrel_runtime::TenantId,
    id: &str,
) -> Result<knotrel_runtime::GraphHandle<GraphState>, Box<Response>> {
    let parsed = crate::graphs::graph_id(id);
    let local = parsed
        .as_ref()
        .and_then(|id| service.runtime().get(tenant, id).ok());
    let Some(cluster) = service.cluster() else {
        return local.ok_or_else(|| Box::new(crate::graphs::not_found()));
    };
    if let Some(handle) = &local
        && cluster.serves(handle.id())
    {
        return Ok(handle.clone());
    }
    let (Some(graph), Some(scope)) = (
        parsed.and_then(|id| knotrel_cluster::GraphId::new(id.as_str()).ok()),
        cluster_tenant(tenant),
    ) else {
        return Err(Box::new(crate::graphs::not_found()));
    };
    match answer(cluster.locate(&graph).await, &scope, cluster.cutover()) {
        Some(response) => Err(Box::new(response)),
        // A local copy the catalog does not know (or no longer knows in this
        // tenant) is not served, and not hidden either.
        None if local.is_some() => Err(Box::new(owner_unavailable())),
        None => Err(Box::new(crate::graphs::not_found())),
    }
}

/// The record of a graph as its catalog entry stores it: a JSON object with
/// the record's fields (`created_at`, `revision`, and `engine`, `mode`,
/// `persistence`, `name`, `description`, `environment` when set, and
/// `metadata`). The control plane treats it as opaque text; any node serves
/// the graph's resource from it.
pub(crate) fn encode_record(record: &knotrel_runtime::GraphRecord) -> String {
    let mut object = serde_json::Map::new();
    object.insert("created_at".into(), record.created_at().into());
    object.insert("revision".into(), record.revision().into());
    for (name, value) in [
        ("engine", record.engine()),
        ("mode", record.mode()),
        ("persistence", record.persistence()),
        ("name", record.name()),
        ("description", record.description()),
        ("environment", record.environment()),
    ] {
        if let Some(value) = value {
            object.insert(name.into(), value.into());
        }
    }
    object.insert(
        "metadata".into(),
        serde_json::Value::Object(
            record
                .metadata()
                .iter()
                .map(|(key, value)| (key.clone(), value.clone().into()))
                .collect(),
        ),
    );
    serde_json::Value::Object(object).to_string()
}

/// The runtime's tenant as the control plane's.
pub(crate) fn cluster_tenant(tenant: &knotrel_runtime::TenantId) -> Option<TenantId> {
    match tenant.name() {
        None => Some(TenantId::local_default()),
        Some(name) => TenantId::named(name).ok(),
    }
}

/// The URL other nodes use to reach this node's internal listener: the
/// configured `KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL`, else the
/// listener's address, or, when it listens on every interface, the
/// advertised host with the listener's port, over plain HTTP (the internal
/// network is trusted by deployment, [ADR 0029]).
///
/// [ADR 0029]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md
fn internal_url(settings: &ClusterSettings) -> String {
    if let Some(url) = settings.internal_advertise_url() {
        return url.to_owned();
    }
    let listen = settings.internal_listen();
    if !listen.ip().is_unspecified() {
        return format!("http://{listen}");
    }
    let origin = settings.advertise_url();
    let authority = origin.split_once("://").map_or(origin, |(_, rest)| rest);
    let host = match authority.strip_prefix('[') {
        Some(bracketed) => bracketed
            .split_once(']')
            .map_or(authority, |(host, _)| host),
        None => authority.split(':').next().unwrap_or(authority),
    };
    match host.parse::<IpAddr>() {
        Ok(ip) => format!("http://{}", SocketAddr::new(ip, listen.port())),
        Err(_) => format!("http://{host}:{}", listen.port()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(advertise: &str, listen: &str) -> ClusterSettings {
        ClusterSettings::new("n1", advertise, listen.parse().unwrap()).unwrap()
    }

    #[test]
    fn the_internal_url_reaches_the_internal_listener() {
        assert_eq!(
            internal_url(&settings("https://n1.example:8080", "10.0.0.1:7000")),
            "http://10.0.0.1:7000"
        );
        assert_eq!(
            internal_url(&settings("https://n1.example:8080", "0.0.0.0:7000")),
            "http://n1.example:7000"
        );
        assert_eq!(
            internal_url(&settings("https://10.0.0.2", "0.0.0.0:7000")),
            "http://10.0.0.2:7000"
        );
        assert_eq!(
            internal_url(&settings("https://[fd00::2]:8080", "[::]:7000")),
            "http://[fd00::2]:7000"
        );
        let explicit = settings("https://n1.example:8080", "0.0.0.0:7000")
            .with_internal_advertise_url("https://n1.internal:7443")
            .unwrap();
        assert_eq!(internal_url(&explicit), "https://n1.internal:7443");
    }

    #[test]
    fn tenants_map_to_the_control_planes() {
        assert!(
            cluster_tenant(&knotrel_runtime::TenantId::local_default())
                .unwrap()
                .is_local_default()
        );
        let named = knotrel_runtime::TenantId::new("acme").unwrap();
        assert_eq!(cluster_tenant(&named).unwrap().name(), Some("acme"));
    }
}

/// Two in-process nodes on one in-memory control plane.
#[cfg(test)]
mod node_tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use tower::ServiceExt;

    use crate::service::Service;
    use crate::{Lifecycle, ServerConfig};

    struct Node {
        service: Service,
        app: axum::Router,
        dir: std::path::PathBuf,
    }

    impl Drop for Node {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    async fn node(plane: &knotrel_cluster::MemoryControlPlane, name: &str, test: &str) -> Node {
        let dir = std::env::temp_dir().join(format!(
            "knotrel-cluster-{test}-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let settings = ClusterSettings::new(
            name,
            &format!("https://{name}.example:8080"),
            "127.0.0.1:0".parse().unwrap(),
        )
        .unwrap()
        .with_control_plane_for_test(
            Arc::new(plane.connect()),
            Arc::new(SystemClock),
            false,
        );
        let config = ServerConfig::default()
            .with_storage_format_upgrade(true)
            .with_data_dir(&dir)
            .unwrap()
            .with_cluster(settings)
            .unwrap();
        let lifecycle = Lifecycle::ready();
        let service = Service::with_config(
            crate::empty_graph(&config),
            config.max_pending_jobs(),
            lifecycle.clone(),
            &config,
        );
        service.cluster().unwrap().join().await.unwrap();
        let app = crate::build_router_from_service(service.clone(), config, lifecycle);
        Node { service, app, dir }
    }

    async fn send(
        node: &Node,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<serde_json::Value>,
    ) -> (StatusCode, axum::http::HeaderMap, serde_json::Value) {
        let mut request = Request::builder().method(method).uri(path);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let body = match body {
            Some(body) => {
                request = request.header("content-type", "application/json");
                Body::from(body.to_string())
            }
            None => Body::empty(),
        };
        let response = node
            .app
            .clone()
            .oneshot(request.body(body).unwrap())
            .await
            .unwrap();
        let (status, headers) = (response.status(), response.headers().clone());
        let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        let value = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        (status, headers, value)
    }

    fn link() -> serde_json::Value {
        serde_json::json!({"op": "link", "source": "1", "target": "2"})
    }

    #[tokio::test]
    async fn a_graph_is_created_on_its_node_and_found_from_the_others() {
        let plane = knotrel_cluster::MemoryControlPlane::new();
        let n1 = node(&plane, "n1", "create").await;
        let n2 = node(&plane, "n2", "create").await;

        // An in-memory graph and a catalogued (durable) one.
        for request in [
            serde_json::json!({}),
            serde_json::json!({"mode": "durable"}),
        ] {
            let (status, _, body) = send(&n1, "POST", "/v1/graphs", &[], Some(request)).await;
            assert_eq!(status, StatusCode::CREATED, "{body}");
            let id = body["id"].as_str().unwrap().to_owned();
            let entry = plane
                .connect()
                .graph(knotrel_cluster::GraphId::new(&id).unwrap())
                .await
                .unwrap()
                .unwrap()
                .value;
            assert_eq!(entry.owner.as_str(), "n1");
            assert_eq!(entry.epoch.get(), 1);
            assert_eq!(entry.state, CatalogState::Active);

            let path = format!("/v1/graphs/{id}/operations");
            let (status, _, body) = send(&n1, "POST", &path, &[], Some(link())).await;
            assert_eq!(status, StatusCode::OK, "{body}");

            let (status, _, body) = send(&n2, "POST", &path, &[], Some(link())).await;
            assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{body}");
            assert_eq!(body["code"], "graph_not_owned");
            assert_eq!(
                body["owner"],
                serde_json::json!({"node": "n1", "url": "https://n1.example:8080", "epoch": "1"})
            );
            // Nothing was applied on n2, which has no copy of the graph.
            let local = knotrel_runtime::GraphId::parse(&id).unwrap();
            let tenant = knotrel_runtime::TenantId::local_default();
            assert!(n2.service.runtime().get(&tenant, &local).is_err());
        }

        // An unknown graph is not found anywhere.
        let (status, _, body) = send(
            &n2,
            "POST",
            "/v1/graphs/g_0123456789abcdef0123456789abcdef/operations",
            &[],
            Some(link()),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(body["code"], "graph_not_found");
    }

    #[tokio::test]
    async fn a_creation_key_is_decided_cluster_wide() {
        let plane = knotrel_cluster::MemoryControlPlane::new();
        let n1 = node(&plane, "n1", "key").await;
        let n2 = node(&plane, "n2", "key").await;
        let key = [("idempotency-key", "create-1")];
        let body = Some(serde_json::json!({"name": "orders"}));

        let (status, _, first) = send(&n1, "POST", "/v1/graphs", &key, body.clone()).await;
        assert_eq!(status, StatusCode::CREATED, "{first}");
        let (status, _, again) = send(&n1, "POST", "/v1/graphs", &key, body.clone()).await;
        assert_eq!(status, StatusCode::CREATED, "{again}");
        assert_eq!(again["id"], first["id"]);
        let created: Vec<_> = n1
            .service
            .runtime()
            .list(&knotrel_runtime::TenantId::local_default())
            .into_iter()
            .filter(|id| id.as_str() != "default")
            .collect();
        assert_eq!(created.len(), 1, "{created:?}");

        // Elsewhere the retry is sent to the owner, and creates nothing.
        let (status, _, elsewhere) = send(&n2, "POST", "/v1/graphs", &key, body).await;
        assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{elsewhere}");
        assert_eq!(elsewhere["owner"]["node"], "n1");
        let (status, _, reused) = send(
            &n2,
            "POST",
            "/v1/graphs",
            &key,
            Some(serde_json::json!({"name": "other"})),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{reused}");
        assert_eq!(reused["code"], "idempotency_key_reused");
    }

    #[tokio::test]
    async fn a_lost_lease_stops_serving_with_no_effect() {
        let plane = knotrel_cluster::MemoryControlPlane::new();
        let n1 = node(&plane, "n1", "lease").await;
        let n2 = node(&plane, "n2", "lease").await;
        let (_, _, body) = send(&n1, "POST", "/v1/graphs", &[], Some(serde_json::json!({}))).await;
        let id = body["id"].as_str().unwrap().to_owned();
        let path = format!("/v1/graphs/{id}/operations");

        // The control plane expires n1's lease; n1 learns it on renewal.
        plane.advance(Duration::from_secs(11));
        for node in [&n1, &n2] {
            node.service.cluster().unwrap().renew().await.unwrap();
            assert!(!node.service.cluster().unwrap().has_valid_lease());
        }
        // n2 joins again; n1 stays out, so its graph has no live owner.
        n2.service.cluster().unwrap().join().await.unwrap();

        for node in [&n1, &n2] {
            let (status, _, body) = send(node, "POST", &path, &[], Some(link())).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
            assert_eq!(body["code"], "graph_owner_unavailable");
        }
        let (status, _, body) =
            send(&n1, "POST", "/v1/graphs", &[], Some(serde_json::json!({}))).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["code"], "graph_owner_unavailable");
    }
}
