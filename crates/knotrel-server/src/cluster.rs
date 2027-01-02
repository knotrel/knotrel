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
//! - **Creation.** The node that receives a creation chooses its owner
//!   from the capacities the nodes advertise, itself first when it has room
//!   ([`placement`]). It creates the catalog entry naming the owner, with a
//!   capacity reservation on it; the owner claims the graph at epoch 1,
//!   creates it locally and activates the entry, and the receiving node
//!   answers once it sees the activation ([ADR 0030] decisions 1 and 2).
//! - **Routing.** [`ClusterNode::locate`] reads a graph's catalog entry and
//!   its owner's registration, so the HTTP layer can answer a request for a
//!   graph this node does not serve ([ADR 0027]). The owner hints are cached
//!   while a catalog watch proves them current ([`owners`]).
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
//! Once a graceful shutdown drained, the node leaves the cluster
//! ([`ClusterNode::leave`]): it stops serving, then revokes its lease, so a
//! restart on the same data directory claims its graphs again at once
//! instead of waiting for the lease to expire.
//!
//! # Epoch records and restarts
//!
//! Before each claim the node records the epoch it is about to claim, with
//! its node identifier, in the local catalog of the graph's data directory
//! (an ownership stamp, catalog format version 2; [ADR 0026] decision 3). A
//! graph created here gets the stamp of its first claim with its creation
//! ([`ClusterNode::stamp_of`]). A copy the cluster gave to another node is
//! quarantined in the catalog too ([`ClusterNode::quarantine_durably`]), so no
//! later startup loads it.
//!
//! A restarted node holds no claim. [`crate::migration::recovery`] first
//! resolves the planned moves it took part in, then adopts each local graph
//! with [`ClusterNode::adopt_read`]: the node claims it again when the catalog names
//! this node at the stamped epoch, or one less, and quarantines its copy
//! when the catalog names another owner or epoch, or has no entry for the
//! graph ([ADR 0026] decision 5, [ADR 0031]). A local copy is deleted only
//! on a deletion record, never because an entry is missing.
//! The `standalone` graphs of the earlier process, which have no local copy,
//! are removed from the catalog ([`leftovers`]).
//!
//! # The etcd cluster of a data directory
//!
//! The ownership stamps only mean something to the etcd cluster that
//! granted the epochs. At its first join the node records that cluster's ID
//! in the local catalog, and before every later join it compares the two
//! ([`pin_etcd_cluster`]): another cluster, such as a wrong endpoint or a
//! rebuilt etcd, is refused, at startup
//! ([`crate::ServerConfig::verify_etcd_cluster`]) and at every join.
//!
//! [ADR 0024]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0024-whole-graph-distribution.md
//! [ADR 0026]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md
//! [ADR 0027]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0027-owner-routing-and-no-effect-answers.md
//! [ADR 0030]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md
//! [ADR 0031]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0031-owner-loss-and-catalog-cleanup.md

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use knotrel_cluster::{
    AuthProbe, CatalogEntry, ClaimRequest, ClusterNodeId, Conflict, ControlPlane,
    ControlPlaneError, Epoch, EtcdClusterId, GraphState as CatalogState, LeaseId, LeaseTtl,
    MigrationState, TenantId,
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

pub(crate) mod admin;
pub(crate) mod audit;
pub(crate) mod copies;
pub(crate) mod layout;
pub(crate) mod leftovers;
pub(crate) mod owners;
pub(crate) mod placement;
pub(crate) mod readiness;
pub(crate) mod rebuild;
pub(crate) mod replicas;
pub(crate) mod reservations;
pub(crate) mod telemetry;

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
    ///
    /// The time-to-live is [`knotrel_cluster::EXCLUSION_LEASE_TTL`], the one
    /// the operator's exclusion wait of layout 2 assumes: with
    /// [`ClusterNode::deadline_from`] clamping every deadline to it, an
    /// excluded node's last deadline ends within that wait.
    pub(crate) fn standard() -> Self {
        Self {
            ttl: LeaseTtl::from_secs(knotrel_cluster::EXCLUSION_LEASE_TTL.as_secs())
                .expect("the exclusion lease TTL is a valid lease time-to-live"),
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
    /// Whether background tasks run (lease renewal, completion of marked
    /// deletions); tests that drive them by hand turn them off.
    pub(crate) background: bool,
    /// How the node authenticates to etcd (`KNOTREL_CLUSTER_ETCD_AUTH`):
    /// a `transition` node records in its data directory that it saw
    /// authentication on.
    pub(crate) etcd_auth: crate::EtcdAuthMode,
    /// The cluster metrics, which the etcd client reports its requests to.
    pub(crate) telemetry: telemetry::ClusterTelemetry,
    /// Internal mutual TLS (`KNOTREL_CLUSTER_INTERNAL_TLS=mutual`), loaded
    /// by [`crate::ServerConfig::with_cluster`]; `None` with `off`.
    pub(crate) internal_tls: Option<Arc<crate::internal::InternalTls>>,
    /// The layout selection of an etcd control plane ([`layout`]), the same
    /// object as `plane`; `None` for a test's control plane.
    pub(crate) layout: Option<Arc<layout::LayoutPlane>>,
    /// Whether the internal client connects every peer at 127.0.0.1.
    #[cfg(test)]
    pub(crate) internal_loopback: bool,
}

impl std::fmt::Debug for ControlPlaneLink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlPlaneLink")
            .field("plane", &self.plane)
            .field("timing", &self.timing)
            .field("background", &self.background)
            .field("etcd_auth", &self.etcd_auth)
            .finish_non_exhaustive()
    }
}

impl PartialEq for ControlPlaneLink {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.plane, &other.plane)
            && Arc::ptr_eq(&self.clock, &other.clock)
            && self.timing == other.timing
            && self.background == other.background
            && self.etcd_auth == other.etcd_auth
            && self.internal_tls.as_ref().map(Arc::as_ptr)
                == other.internal_tls.as_ref().map(Arc::as_ptr)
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
    /// The etcd control plane of `settings`, on the system clock, for the
    /// node whose data directory is `data_dir` (where a `transition` node
    /// records that it saw authentication on), with its signing key `key`
    /// (layout 2). It runs on the layout etcd's data has ([`layout`]).
    ///
    /// # Errors
    ///
    /// The control plane's error when the TLS files or the password file
    /// cannot be loaded.
    pub(crate) fn etcd(
        settings: &ClusterSettings,
        data_dir: &std::path::Path,
        key: Option<knotrel_cluster::NodeSigningKey>,
    ) -> Result<Self, ControlPlaneError> {
        let etcd = settings
            .etcd()
            .expect("with_cluster refuses settings without a control plane");
        let config = knotrel_cluster::EtcdConfig::new(
            etcd.endpoints.clone(),
            &etcd.ca_file,
            &etcd.cert_file,
            &etcd.key_file,
        );
        let user = settings.node_id();
        let auth = match (settings.etcd_auth(), settings.etcd_password_file()) {
            (crate::EtcdAuthMode::Password, Some(file)) => {
                knotrel_cluster::EtcdAuth::password(user, file)
            }
            (crate::EtcdAuthMode::Transition, Some(file)) => {
                knotrel_cluster::EtcdAuth::transition(user, file, auth_seen(data_dir))
            }
            _ => knotrel_cluster::EtcdAuth::none(),
        };
        let telemetry = telemetry::ClusterTelemetry::new();
        let plane = Arc::new(layout::LayoutPlane::new(layout::LayoutSettings {
            config,
            auth,
            mode: settings.etcd_auth(),
            node: settings.cluster_node_id().clone(),
            max_txn_ops: settings.etcd_max_txn_ops(),
            key,
            observer: Arc::new(telemetry.clone()),
        })?);
        Ok(Self {
            plane: Arc::clone(&plane) as Arc<dyn ControlPlane>,
            layout: Some(plane),
            clock: Arc::new(SystemClock),
            timing: LeaseTiming::standard(),
            background: true,
            etcd_auth: settings.etcd_auth(),
            telemetry,
            internal_tls: None,
            #[cfg(test)]
            internal_loopback: false,
        })
    }
}

/// Interval of the authentication probe ([ADR 0035] decision 1).
///
/// [ADR 0035]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md
pub(crate) const AUTH_PROBE_INTERVAL: Duration = Duration::from_secs(5);

/// Bound of one authentication probe: the etcd request timeout (ADR 0025).
/// A probe cut at this bound proves nothing and is repeated at the next
/// interval, so a disable applied while etcd is reachable is detected at
/// most [`AUTH_PROBE_INTERVAL`] plus this bound after etcd applied it.
pub(crate) const AUTH_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// The file whose presence records that a `transition` node authenticated
/// to etcd once: from then on it behaves as `password` ([ADR 0035]
/// decision 1). It sits in the data directory, next to the catalog.
///
/// [ADR 0035]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md
const AUTH_SEEN_FILE: &str = "etcd-auth-seen";

/// Whether the data directory records that this node saw etcd
/// authentication on.
pub(crate) fn auth_seen(data_dir: &std::path::Path) -> bool {
    data_dir.join(AUTH_SEEN_FILE).exists()
}

/// Records durably that this node saw etcd authentication on.
fn record_auth_seen(data_dir: &std::path::Path) -> std::io::Result<()> {
    use std::io::Write as _;
    let path = data_dir.join(AUTH_SEEN_FILE);
    let mut file = std::fs::File::create(&path)?;
    file.write_all(
        b"this node authenticated to etcd; KNOTREL_CLUSTER_ETCD_AUTH=none removes this file\n",
    )?;
    file.sync_all()?;
    #[cfg(unix)]
    std::fs::File::open(data_dir)?.sync_all()?;
    Ok(())
}

/// Deletes the record of [`record_auth_seen`]; whether there was one.
fn forget_auth_seen(data_dir: &std::path::Path) -> std::io::Result<bool> {
    match std::fs::remove_file(data_dir.join(AUTH_SEEN_FILE)) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

/// What a node in mode `none` says when etcd has authentication on: the
/// mode it runs, and the modes that sign in. `reason` is etcd's answer.
fn auth_required(reason: &str) -> String {
    format!(
        "{reason}, and this node runs with KNOTREL_CLUSTER_ETCD_AUTH=none, which sends no \
         credentials: it can read neither the control-plane layout nor its keys. Set \
         KNOTREL_CLUSTER_ETCD_AUTH=password with KNOTREL_CLUSTER_ETCD_PASSWORD_FILE, or \
         transition while the cluster is still on layout 1 and authentication is being turned \
         on (see turning authentication on in the deployment guide)"
    )
}

/// How often a running node in mode `none` repeats why it cannot join
/// while etcd has authentication on.
const AUTH_REQUIRED_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// The startup check of etcd authentication ([ADR 0035] decision 1), for
/// the node whose data directory is `data_dir`:
///
/// - `none` refuses to start while etcd has authentication on (etcd
///   answers its requests without credentials with "user name is empty"),
///   and otherwise deletes the record that a `transition` node saw
///   authentication on;
/// - `password`, or a `transition` node that saw authentication on,
///   refuses to start while etcd has authentication off;
/// - a `transition` node that finds authentication on records it.
///
/// An etcd that cannot be reached proves nothing: the node's probe checks
/// again every [`AUTH_PROBE_INTERVAL`].
///
/// # Errors
///
/// The reason the node must not start.
///
/// [ADR 0035]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md
pub(crate) async fn verify_etcd_auth(
    link: &ControlPlaneLink,
    data_dir: &std::path::Path,
) -> Result<(), String> {
    if link.etcd_auth == crate::EtcdAuthMode::None {
        // etcd with authentication on refuses every request of a node
        // without credentials: the layout cannot even be read. An etcd
        // that does not answer proves nothing, and the node starts.
        let probe = tokio::time::timeout(AUTH_PROBE_TIMEOUT, link.plane.probe_auth()).await;
        if let Ok(Err(ControlPlaneError::Invalid(reason))) = probe {
            return Err(auth_required(&reason));
        }
        return match forget_auth_seen(data_dir) {
            Ok(true) => {
                tracing::info!(
                    "etcd authentication is off; the record that it was seen on is deleted"
                );
                Ok(())
            }
            Ok(false) => Ok(()),
            Err(error) => Err(format!(
                "the record that etcd authentication was seen on cannot be deleted: {error}"
            )),
        };
    }
    let probe = tokio::time::timeout(AUTH_PROBE_TIMEOUT, link.plane.probe_auth()).await;
    match probe {
        Ok(Ok(AuthProbe::Disabled)) => Err(format!(
            "etcd has authentication off, so any client could write the cluster's keys; \
             not starting with {}. Turn etcd authentication on, or follow the rollback \
             procedure of the deployment guide",
            link.etcd_auth.as_str()
        )),
        Ok(Ok(AuthProbe::Migrating)) => {
            tracing::warn!(
                "etcd has authentication off; this transition node works without a token until it is on"
            );
            Ok(())
        }
        Ok(Ok(AuthProbe::Enabled { .. })) => {
            if link.etcd_auth == crate::EtcdAuthMode::Transition && !auth_seen(data_dir) {
                record_auth_seen(data_dir).map_err(|error| {
                    format!(
                        "the record that etcd authentication was seen on cannot be written: {error}"
                    )
                })?;
            }
            Ok(())
        }
        Ok(Ok(AuthProbe::Refused)) => {
            // Not a startup failure: during a password change the file may
            // hold the new password before etcd does.
            tracing::error!(
                "etcd refused this node's user name and password; the node retries every \
                 5 seconds. Check KNOTREL_CLUSTER_ETCD_PASSWORD_FILE and the node's etcd user"
            );
            Ok(())
        }
        Ok(Ok(AuthProbe::NotUsed | AuthProbe::RolledBack)) => Ok(()),
        Ok(Err(error)) => {
            tracing::warn!(%error, "etcd authentication cannot be checked yet; the node checks it every 5 seconds");
            Ok(())
        }
        Err(_) => {
            tracing::warn!(
                "etcd authentication cannot be checked yet; the node checks it every 5 seconds"
            );
            Ok(())
        }
    }
}

/// What this node knows about etcd authentication ([ADR 0035]).
///
/// [ADR 0035]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md
#[derive(Debug, Default)]
struct AuthState {
    /// Authentication was turned off without a rollback record: the node
    /// stopped serving and writing, and reports not ready.
    fenced: bool,
    /// The lease the node held when it was fenced. It is revoked (best
    /// effort) before the node joins again, so its claims go at once.
    abandoned: Option<LeaseId>,
    /// The last rollback record read with authentication on.
    rollback_record: bool,
    /// Authentication was turned off after a rollback record.
    rolled_back: bool,
    /// etcd refuses this node's user name and password.
    refused: bool,
    /// When this node, in mode `none`, last logged that etcd has
    /// authentication on ([`AUTH_REQUIRED_LOG_INTERVAL`]).
    required_logged: Option<Instant>,
    /// The operator excluded this node from control-plane layout 2 (its
    /// write role was revoked): it stopped serving and writing for good,
    /// and reports not ready ([`ClusterNode::exclude`]).
    excluded: bool,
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

/// A [`ClusterNode`] that does not keep it alive
/// ([`ClusterNode::downgrade`]).
#[derive(Clone)]
pub(crate) struct WeakClusterNode(std::sync::Weak<Inner>);

impl std::fmt::Debug for WeakClusterNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WeakClusterNode").finish_non_exhaustive()
    }
}

// The public `Lifecycle` holds a `WeakClusterNode` and must stay unwind
// safe, as it was in 1.5.0. The handle only upgrades to the node, whose
// state stays consistent under its own locks, as for `ControlPlaneLink`.
impl std::panic::UnwindSafe for WeakClusterNode {}
impl std::panic::RefUnwindSafe for WeakClusterNode {}

impl WeakClusterNode {
    /// The node, while it lives.
    pub(crate) fn upgrade(&self) -> Option<ClusterNode> {
        self.0.upgrade().map(|inner| ClusterNode { inner })
    }
}

/// The right to carry out or settle the move of one graph to this node
/// ([`ClusterNode::hold_move`]), given back when dropped.
#[derive(Debug)]
pub(crate) struct MoveHold<'a> {
    held: &'a Mutex<HashMap<knotrel_runtime::GraphId, bool>>,
    id: knotrel_runtime::GraphId,
}

impl MoveHold<'_> {
    /// Records that nothing of an earlier move is left: what the graph has
    /// here from now on is the holder's new move
    /// ([`ClusterNode::earlier_move_settled`]).
    pub(crate) fn settled(&self) {
        self.held.lock().insert(self.id.clone(), true);
    }
}

impl Drop for MoveHold<'_> {
    fn drop(&mut self) {
        self.held.lock().remove(&self.id);
    }
}

struct Inner {
    node: ClusterNodeId,
    client_url: String,
    internal_url: String,
    link: ControlPlaneLink,
    cutover: Duration,
    /// `KNOTREL_CLUSTER_TENANT_MAX_GRAPHS`, checked by each creation.
    tenant_max_graphs: Option<u64>,
    /// `KNOTREL_CLUSTER_ANTI_AFFINITY`, applied by each placement.
    anti_affinity: crate::AntiAffinity,
    replication_limits: crate::ReplicationLimits,
    zone: Option<String>,
    max_replicas: Option<u64>,
    replica_zones: crate::ReplicaZones,
    /// The replicas of other nodes' graphs on this node.
    replicas_held: std::sync::atomic::AtomicU64,
    runtime: Runtime<GraphState>,
    /// The lease and claims, shared with the runtime's fencing. Kept apart
    /// from the node so the runtime never holds the node (and through it
    /// itself).
    state: Arc<Ownerships>,
    /// Serializes joining and renewing, so a renewal never races a rejoin.
    membership: tokio::sync::Mutex<()>,
    /// Set once this node left the cluster at the end of a graceful
    /// shutdown ([`ClusterNode::leave`]): it never joins again.
    left: std::sync::atomic::AtomicBool,
    /// The revision and advertised capacity of this node's latest
    /// registration ([`placement`]).
    registration: Mutex<(knotrel_cluster::Revision, String)>,
    /// The creations this node is finishing as their owner, so each is
    /// finished once.
    creating: Mutex<std::collections::HashSet<Arc<str>>>,
    /// The registry places reserved for graphs moving to this node, until
    /// each is installed or its move ends without it ([`ClusterNode::reserve_move`]).
    move_slots: Mutex<HashMap<knotrel_runtime::GraphId, knotrel_runtime::LoadingGraph<GraphState>>>,
    /// The graphs whose move to this node is being carried out or settled,
    /// one task at a time for each ([`ClusterNode::hold_move`]), and whether
    /// nothing of an earlier move is left ([`MoveHold::settled`]).
    held_moves: Mutex<HashMap<knotrel_runtime::GraphId, bool>>,
    /// The write gates of planned moves from this node.
    gates: Arc<crate::migration::source::Gates>,
    /// The replicated graphs this node leads (ADR 0056).
    leading: Arc<crate::replication::serve::Leading>,
    held_replicas: crate::replication::memory::HeldReplicas,
    /// The data directory, whose catalog records the epochs and the
    /// quarantined copies, and whose graphs this node's capacity counts.
    persistence: Arc<crate::persistence::Persistence>,
    /// The owner hints of the graphs other nodes own ([`owners`]).
    owners: Arc<owners::OwnerCache>,
    /// Etcd authentication, as the probe found it.
    auth: Mutex<AuthState>,
    /// What the background tasks report for `GET /ready/cluster`
    /// ([`readiness`]).
    readiness: readiness::Signals,
    /// The client of other nodes' internal listeners, shared by planned
    /// moves and backup discovery ([`crate::internal`]).
    internal: crate::internal::InternalClient,
}

/// Why [`pin_etcd_cluster`] refused the etcd cluster.
#[derive(Debug)]
pub(crate) enum PinError {
    /// The cluster ID cannot be read.
    Plane(ControlPlaneError),
    /// The data directory belongs to another etcd cluster.
    Mismatch {
        /// The ID recorded in the data directory.
        recorded: u64,
        /// The ID of the cluster the endpoints reach.
        found: EtcdClusterId,
    },
    /// The ID cannot be recorded in the data directory.
    Record(String),
}

impl std::fmt::Display for PinError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Plane(error) => write!(f, "the etcd cluster ID cannot be read: {error}"),
            Self::Mismatch { recorded, found } => write!(
                f,
                "the data directory belongs to etcd cluster {recorded:016x}, but \
                 KNOTREL_CLUSTER_ETCD_ENDPOINTS reach etcd cluster {found}: check the \
                 endpoints. A rebuilt or restored etcd is another cluster, which this \
                 node's ownership records do not apply to: if the old etcd is lost, rebuild \
                 the catalog (docs/cluster-operations.md, `knotrel-server cluster \
                 rebuild-catalog` and `cluster repin`)"
            ),
            Self::Record(error) => write!(
                f,
                "the etcd cluster ID cannot be recorded in the data directory: {error}"
            ),
        }
    }
}

impl From<PinError> for ControlPlaneError {
    fn from(error: PinError) -> Self {
        match error {
            PinError::Plane(error) => error,
            other => Self::Unavailable(other.to_string()),
        }
    }
}

/// Compares the ID of the etcd cluster `plane` reaches with the one
/// recorded in the data directory of `persistence`, and records it when
/// none is (the node's first join). Returns the ID.
///
/// # Errors
///
/// [`PinError`]: the IDs differ, or the ID cannot be read or recorded.
pub(crate) async fn pin_etcd_cluster(
    plane: &dyn ControlPlane,
    persistence: &Arc<crate::persistence::Persistence>,
) -> Result<EtcdClusterId, PinError> {
    let found = plane.cluster_id().await.map_err(PinError::Plane)?;
    let persistence = Arc::clone(persistence);
    crate::graphs::joined(
        tokio::task::spawn_blocking(move || {
            let mut txn = persistence.catalog().transaction();
            if let Some(recorded) = txn.etcd_cluster_id()
                && recorded != found.get()
            {
                return Err(PinError::Mismatch { recorded, found });
            }
            txn.publish_etcd_cluster_id(found.get())
                .map_err(|error| PinError::Record(error.to_string()))?;
            Ok(found)
        })
        .await,
    )
}

/// What [`ClusterNode::adopt_read`] did with a local graph after a restart.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Adoption {
    /// Claimed again at this epoch.
    Claimed(Epoch),
    /// The catalog names another owner or epoch, or has no entry for the
    /// graph: the copy is quarantined.
    Quarantined,
    /// The graph is marked for deletion on this node: complete it.
    Deleting(knotrel_cluster::Versioned<CatalogEntry>),
    /// The copy was recorded by another node: only the operator may adopt
    /// it ([ADR 0031] decision 2); left untouched.
    Foreign,
    /// Not settled yet (the catalog cannot be read, the previous claim is
    /// still alive, a move is in cutover): try again later.
    Retry,
}

/// The lease and claims of a node: its [`OwnershipProvider`].
#[derive(Debug)]
pub(crate) struct Ownerships {
    lease: Mutex<LeaseState>,
    claims: Mutex<Claims>,
}

impl Ownerships {
    /// The graphs whose claims this node holds.
    fn held(&self) -> Vec<Arc<str>> {
        self.claims.lock().held.keys().cloned().collect()
    }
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
        persistence: Arc<crate::persistence::Persistence>,
    ) -> Self {
        let internal = internal_client(&link);
        let node = Self {
            inner: Arc::new(Inner {
                node: settings.cluster_node_id().clone(),
                client_url: settings.advertise_url().to_owned(),
                internal_url: internal_url(settings),
                link,
                cutover: settings.cutover_timeout(),
                tenant_max_graphs: settings.tenant_max_graphs(),
                anti_affinity: settings.anti_affinity(),
                replication_limits: settings.replication_limits(),
                zone: settings.zone().map(str::to_owned),
                max_replicas: settings.max_replicas(),
                replica_zones: settings.replica_zones(),
                replicas_held: std::sync::atomic::AtomicU64::new(0),
                runtime,
                state: Arc::new(Ownerships {
                    lease: Mutex::new(LeaseState::None),
                    claims: Mutex::new(Claims::default()),
                }),
                membership: tokio::sync::Mutex::new(()),
                left: std::sync::atomic::AtomicBool::new(false),
                registration: Mutex::new((knotrel_cluster::Revision::ZERO, String::new())),
                creating: Mutex::default(),
                move_slots: Mutex::default(),
                held_moves: Mutex::default(),
                gates: Arc::default(),
                leading: Arc::default(),
                held_replicas: Default::default(),
                persistence,
                owners: Arc::default(),
                auth: Mutex::default(),
                readiness: readiness::Signals::default(),
                internal,
            }),
        };
        if let Some(layout) = &node.inner.link.layout {
            let weak = Arc::downgrade(&node.inner);
            layout.on_exclusion(Box::new(move || {
                if let Some(inner) = weak.upgrade() {
                    ClusterNode { inner }.exclude();
                }
            }));
        }
        node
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
        self.watch_owners(&handle);
        self.probe_auth_every(&handle);
        self.check_write_role_every(&handle);
        if let Some(tls) = self.internal_tls() {
            crate::internal::InternalTls::reload_every(tls, &handle);
        }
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

    /// Starts the task that keeps the owner hints of 421 answers current
    /// ([`owners`]) on `handle`. [`Self::start`] starts it with the other
    /// background tasks. It watches the whole
    /// store, watches again a second after the watch breaks, and ends with
    /// the node.
    pub(crate) fn watch_owners(&self, handle: &tokio::runtime::Handle) {
        let weak = Arc::downgrade(&self.inner);
        let plane = Arc::clone(&self.inner.link.plane);
        let cache = Arc::clone(&self.inner.owners);
        handle.spawn(async move {
            let live = || weak.strong_count() > 0;
            while live() {
                match owners::follow(plane.as_ref(), &cache, live).await {
                    Ok(false) => return,
                    Ok(true) => {}
                    Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
                }
            }
        });
    }

    /// Starts the authentication probe on `handle`: every
    /// [`AUTH_PROBE_INTERVAL`], at a fixed rate, each probe bounded by
    /// [`AUTH_PROBE_TIMEOUT`], on its own task, apart from the lease
    /// renewals and the catalog traffic. It ends with the node, or at once
    /// when the node uses no etcd authentication.
    fn probe_auth_every(&self, handle: &tokio::runtime::Handle) {
        let weak = Arc::downgrade(&self.inner);
        handle.spawn(async move {
            let mut ticks = tokio::time::interval(AUTH_PROBE_INTERVAL);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticks.tick().await;
                let Some(inner) = weak.upgrade() else { return };
                let node = ClusterNode { inner };
                if node.probe_auth().await == Some(AuthProbe::NotUsed) {
                    return;
                }
            }
        });
    }

    /// Starts the write-role check of layout 2 on `handle`: every
    /// [`LeaseTiming::renew_every`], at a fixed rate, one check at a time, on
    /// its own task, apart from the lease renewals. A check that a member
    /// holds for the whole request timeout (5 s) then delays only the next
    /// check, never a renewal: the renewals keep the cadence of layout 1,
    /// which leaves room for a renewal lost on a silent member before the
    /// lease deadline. The task ends with the node, once it left or was
    /// excluded, or at once on layout 1.
    ///
    /// The bound on an exclusion does not depend on this check (gate section
    /// 9.1, step c): it is the operator's wait after the lease revocation,
    /// which no renewal outlasts. The check is how a node that is not
    /// writing notices the revocation of its role sooner, within about one
    /// interval while etcd answers (step b).
    fn check_write_role_every(&self, handle: &tokio::runtime::Handle) {
        if self.inner.link.layout.is_none() {
            return;
        }
        let weak = Arc::downgrade(&self.inner);
        let every = self.inner.link.timing.renew_every;
        handle.spawn(async move {
            let mut ticks = tokio::time::interval(every);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticks.tick().await;
                let Some(inner) = weak.upgrade() else { return };
                let node = ClusterNode { inner };
                if node.has_left() || node.excluded() || node.layout_version() == 1 {
                    return;
                }
                node.check_write_role().await;
            }
        });
    }

    /// One write-role check on layout 2, while this node holds a lease: it
    /// asks etcd whether the node still has its write role, without writing
    /// ([`knotrel_cluster::EtcdLayout2::check_write_role`]). A refusal calls
    /// [`Self::exclude`] from inside the check, which is safe against a
    /// renewal or a join in flight: a renewal moves the deadline only of the
    /// lease still held, and a join installs its lease only if the node was
    /// not excluded meanwhile, both under the lease lock [`Self::exclude`]
    /// takes. Does nothing on layout 1, before the selection, without a
    /// lease, or once the node left or was excluded.
    pub(crate) async fn check_write_role(&self) {
        let Some(layout) = &self.inner.link.layout else {
            return;
        };
        if self.has_left() || self.excluded() {
            return;
        }
        if !matches!(*self.inner.state.lease.lock(), LeaseState::Held { .. }) {
            return;
        }
        let _ = layout.check().await;
    }

    /// Runs one authentication probe and acts on its outcome ([ADR 0035]
    /// decision 1): an unexpected disable stops serving and writing at once
    /// ([`Self::fence`]); authentication on again lets the node join again
    /// through the normal claim path. Returns the outcome, or `None` when
    /// the probe proved nothing (no answer within [`AUTH_PROBE_TIMEOUT`]).
    ///
    /// [ADR 0035]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md
    pub(crate) async fn probe_auth(&self) -> Option<AuthProbe> {
        let probe =
            tokio::time::timeout(AUTH_PROBE_TIMEOUT, self.inner.link.plane.probe_auth()).await;
        let outcome = match probe {
            Ok(Ok(outcome)) => Some(outcome),
            Ok(Err(ControlPlaneError::Invalid(reason)))
                if self.inner.link.etcd_auth == crate::EtcdAuthMode::None =>
            {
                // etcd was unreachable at the start and now has
                // authentication on: say why the node does not join, at a
                // bounded rate. It keeps running and probing.
                let due = {
                    let mut auth = self.inner.auth.lock();
                    let due = auth
                        .required_logged
                        .is_none_or(|at| at.elapsed() >= AUTH_REQUIRED_LOG_INTERVAL);
                    if due {
                        auth.required_logged = Some(Instant::now());
                    }
                    due
                };
                if due {
                    tracing::error!(node = %self.inner.node, "not joining the cluster: {}", auth_required(&reason));
                }
                None
            }
            Ok(Err(error)) => {
                tracing::debug!(node = %self.inner.node, %error, "the etcd authentication probe got no answer");
                None
            }
            Err(_) => {
                tracing::debug!(node = %self.inner.node, "the etcd authentication probe timed out");
                None
            }
        };
        if let Some(result) = telemetry::ProbeResult::of(outcome.as_ref()) {
            self.inner.link.telemetry.auth_probe(result);
        }
        let outcome = outcome?;
        match outcome {
            AuthProbe::Disabled => self.fence(),
            AuthProbe::Enabled { rollback } => self.auth_enabled(rollback).await,
            AuthProbe::Migrating => {
                tracing::warn!(node = %self.inner.node, "etcd has authentication off; this transition node works without a token");
            }
            AuthProbe::RolledBack => {
                let first = !std::mem::replace(&mut self.inner.auth.lock().rolled_back, true);
                if first {
                    tracing::warn!(node = %self.inner.node, "etcd authentication was turned off after the rollback record; continuing without a token");
                    audit::Event::new(audit::Kind::EtcdAuthDisabled, self)
                        .applied("rollback record");
                }
            }
            AuthProbe::Refused => {
                let first = !std::mem::replace(&mut self.inner.auth.lock().refused, true);
                if first {
                    tracing::error!(
                        node = %self.inner.node,
                        "etcd refused this node's user name and password: check \
                         KNOTREL_CLUSTER_ETCD_PASSWORD_FILE and the node's etcd user"
                    );
                    audit::Event::new(audit::Kind::EtcdAuthRefused, self)
                        .refused("etcd refused the node's user name and password");
                }
            }
            AuthProbe::NotUsed => {}
        }
        if outcome != AuthProbe::Refused {
            self.inner.auth.lock().refused = false;
        }
        Some(outcome)
    }

    /// Authentication was turned off without a rollback record: this node
    /// stops serving every graph, as on a lost lease, at once and without
    /// waiting for its lease deadline. The control plane already refuses
    /// every request but probes, lease keep-alives included, so the lease
    /// expires and its claims with it. `/ready` reports not ready until a
    /// probe finds authentication on again.
    fn fence(&self) {
        let lease = {
            // Under the lease mutex, so a join in flight cannot install a
            // lease after this.
            let mut state = self.inner.state.lease.lock();
            let mut auth = self.inner.auth.lock();
            if auth.fenced {
                return;
            }
            auth.fenced = true;
            let previous = std::mem::replace(&mut *state, LeaseState::None);
            if let LeaseState::Held { lease, .. } = previous {
                auth.abandoned = Some(lease);
                Some(lease)
            } else {
                None
            }
        };
        self.inner.state.claims.lock().held.clear();
        tracing::error!(
            node = %self.inner.node,
            lease = lease.map(LeaseId::get),
            "etcd authentication was turned off without a rollback record: this node stopped \
             serving and writing to etcd, and reports not ready, until it is on again"
        );
        audit::Event::new(audit::Kind::EtcdAuthDisabled, self)
            .refused("authentication turned off without a rollback record");
    }

    /// A probe found authentication on: a fenced node resumes (it joins
    /// again at its next maintenance), a new rollback record is logged,
    /// and a `transition` node records that it saw authentication on.
    async fn auth_enabled(&self, rollback: bool) {
        let (was_fenced, record_changed) = {
            let mut auth = self.inner.auth.lock();
            let was_fenced = std::mem::replace(&mut auth.fenced, false);
            auth.rolled_back = false;
            let record_changed = auth.rollback_record != rollback;
            auth.rollback_record = rollback;
            (was_fenced, record_changed)
        };
        if was_fenced {
            tracing::info!(node = %self.inner.node, "etcd authentication is on again; rejoining the cluster");
            audit::Event::new(audit::Kind::EtcdAuthEnabled, self)
                .applied("authentication on again");
        }
        if record_changed {
            if rollback {
                tracing::warn!(node = %self.inner.node, "the etcd rollback record is set: turning etcd authentication off will not stop this node");
                audit::Event::new(audit::Kind::EtcdAuthRollbackRecord, self)
                    .applied("rollback record set");
            } else {
                audit::Event::new(audit::Kind::EtcdAuthRollbackRecord, self)
                    .applied("rollback record deleted");
            }
        }
        if self.inner.link.etcd_auth == crate::EtcdAuthMode::Transition {
            let dir = self
                .inner
                .persistence
                .catalog()
                .layout()
                .root()
                .to_path_buf();
            if !auth_seen(&dir) {
                let recorded = crate::graphs::joined(
                    tokio::task::spawn_blocking(move || record_auth_seen(&dir)).await,
                );
                match recorded {
                    Ok(()) => {
                        tracing::info!(node = %self.inner.node, "authenticated to etcd; this transition node now behaves as password")
                    }
                    Err(error) => {
                        tracing::warn!(node = %self.inner.node, %error, "the record that etcd authentication was seen on cannot be written")
                    }
                }
            }
        }
    }

    /// Whether etcd authentication was turned off without a rollback
    /// record: the node serves nothing and reports not ready.
    pub(crate) fn auth_fenced(&self) -> bool {
        self.inner.auth.lock().fenced
    }

    /// Whether the operator excluded this node from control-plane layout 2
    /// ([`Self::exclude`]).
    pub(crate) fn excluded(&self) -> bool {
        self.inner.auth.lock().excluded
    }

    /// The operator excluded this node from control-plane layout 2
    /// ([`layout`], gate document section 9.1): etcd refused a write for
    /// its role, or the write-role check ([`Self::check_write_role`]) found it
    /// revoked. The node stops serving every graph at once, without waiting
    /// for its lease deadline: it forgets its lease and claims, as when
    /// authentication goes off ([`Self::fence`]), and it never joins again
    /// in this process. The operator revokes the role before the lease and
    /// then waits [`knotrel_cluster::EXCLUSION_WAIT`] before it reassigns
    /// the node's graphs, so a node that cannot reach etcd and never sees
    /// the revocation still stops by its own lease deadline, which is
    /// shorter than that wait. Called at most once by the layout plane.
    fn exclude(&self) {
        let lease = {
            // Under the lease mutex, so a join in flight cannot install a
            // lease after this.
            let mut state = self.inner.state.lease.lock();
            let mut auth = self.inner.auth.lock();
            if std::mem::replace(&mut auth.excluded, true) {
                return;
            }
            match std::mem::replace(&mut *state, LeaseState::None) {
                LeaseState::Held { lease, .. } => Some(lease),
                LeaseState::None => None,
            }
        };
        self.inner.state.claims.lock().held.clear();
        if lease.is_some() {
            self.inner.link.telemetry.lease_lost();
        }
        tracing::error!(
            node = %self.inner.node,
            lease = lease.map(LeaseId::get),
            "the operator excluded this node from control-plane layout 2 (etcd revoked its write \
             role): it stopped serving and writing, reports not ready, and never joins again \
             until it is restarted after being admitted again"
        );
        audit::Event::new(audit::Kind::Excluded, self)
            .lost("the node's etcd write role was revoked");
    }

    /// The control-plane layout this node runs: 0 before the selection or
    /// without etcd, else 1 or 2.
    pub(crate) fn layout_version(&self) -> u64 {
        self.inner
            .link
            .layout
            .as_ref()
            .map_or(0, |layout| layout.state().version())
    }

    /// Whether this node runs control-plane layout 2, where each node
    /// writes only its own keys ([`layout`]).
    pub(crate) fn layout2(&self) -> bool {
        self.layout_version() == 2
    }

    /// The layout plane, for the metrics.
    pub(crate) fn layout_plane(&self) -> Option<&Arc<layout::LayoutPlane>> {
        self.inner.link.layout.as_ref()
    }

    /// The owner hints of 421 answers ([`owners`]).
    #[cfg(test)]
    pub(crate) fn owners(&self) -> &Arc<owners::OwnerCache> {
        &self.inner.owners
    }

    /// One maintenance step: join when there is no lease, else renew. The
    /// same on both layouts: the write-role check of layout 2 runs on its
    /// own task ([`Self::check_write_role`]), so a check that a member holds
    /// never delays a renewal.
    pub(crate) async fn maintain(&self) -> Result<(), ControlPlaneError> {
        if self.has_left() {
            return Ok(());
        }
        if self.excluded() {
            // Settled for good: not an unreachable etcd.
            return Ok(());
        }
        if self.auth_fenced() {
            return Err(ControlPlaneError::Unavailable(
                "etcd authentication is off; waiting for it to be on again".into(),
            ));
        }
        let held = matches!(*self.inner.state.lease.lock(), LeaseState::Held { .. });
        let outcome = if held {
            match self.renew().await {
                Ok(()) => self.advertise().await,
                Err(error) => Err(error),
            }
        } else {
            self.join().await
        };
        self.inner.readiness.lease_step(&outcome);
        outcome
    }

    /// Why this node does not serve its graphs now, in reporting order;
    /// empty when it does ([`readiness`]). Lock-free of the control plane.
    pub(crate) fn readiness_causes(&self) -> Vec<readiness::Cause> {
        let stuck = self.inner.gates.stuck(self.now());
        self.inner
            .readiness
            .causes(self.has_valid_lease(), stuck, self.excluded())
    }

    /// Records whether this node's internal listener is open.
    pub(crate) fn listens_internally(&self, open: bool) {
        self.inner.readiness.listens(open);
    }

    /// Whether other nodes can reach this node's internal listener, as far as
    /// this node knows: it is open.
    pub(crate) fn is_listening_internally(&self) -> bool {
        self.inner.readiness.is_listening()
    }

    /// Records that the recovery after the start has nothing left: its
    /// moves are resolved and its graphs claimed again or set aside.
    pub(crate) fn claims_settled(&self) {
        self.inner.readiness.claimed();
    }

    /// The runtime fencing of this node: its claims and lease, on its
    /// lease clock.
    pub(crate) fn fencing(&self) -> knotrel_runtime::Fencing {
        knotrel_runtime::Fencing::new(
            Arc::clone(&self.inner.state) as Arc<dyn OwnershipProvider>,
            Arc::clone(&self.inner.link.clock),
        )
    }

    /// This node's data directory: a node in cluster mode always has one.
    pub(crate) fn data_dir(&self) -> &Arc<crate::persistence::Persistence> {
        &self.inner.persistence
    }

    /// Takes the right to carry out, or to settle, the move of graph `id` to
    /// this node; `None` while another task has it. Both work on the same
    /// copy, intent file, reserved place and migration record, so an earlier
    /// move settled during a new one could delete the new one's copy.
    pub(crate) fn hold_move(&self, id: &knotrel_runtime::GraphId) -> Option<MoveHold<'_>> {
        let held = &self.inner.held_moves;
        let mut moves = held.lock();
        if moves.contains_key(id) {
            return None;
        }
        moves.insert(id.clone(), false);
        Some(MoveHold {
            held,
            id: id.clone(),
        })
    }

    /// Whether the task that holds the move of graph `id` has settled every
    /// earlier one and carries out a new move ([`MoveHold::settled`]).
    pub(crate) fn earlier_move_settled(&self, id: &knotrel_runtime::GraphId) -> bool {
        self.inner.held_moves.lock().get(id) == Some(&true)
    }

    /// Reserves `graph`'s place in this node's registry for its move here,
    /// under the tenant quota (`KNOTREL_TENANT_MAX_GRAPHS`): the graph shows
    /// as loading and refuses work until installed. Does nothing when the
    /// place is reserved already. The place stays reserved until the
    /// installation takes it ([`Self::take_move_slot`]) or the move ends
    /// without it ([`Self::release_move_slot`]), across attempts and
    /// recovery rounds.
    ///
    /// # Errors
    ///
    /// The registry's refusal: the tenant holds its maximum number of
    /// graphs here, or a graph with this identifier is registered.
    pub(crate) fn reserve_move(
        &self,
        graph: &knotrel_runtime::CataloguedGraph,
        limits: knotrel_runtime::AdmissionLimits,
    ) -> Result<(), knotrel_runtime::CreateError> {
        let mut slots = self.inner.move_slots.lock();
        if slots.contains_key(&graph.id) {
            return Ok(());
        }
        let loading = self.inner.runtime.register_catalogued(graph, limits)?;
        slots.insert(graph.id.clone(), loading);
        Ok(())
    }

    /// Takes the place reserved for the move of `id` here, to install the
    /// graph in; [`Self::return_move_slot`] gives it back if that fails.
    pub(crate) fn take_move_slot(
        &self,
        id: &knotrel_runtime::GraphId,
    ) -> Option<knotrel_runtime::LoadingGraph<GraphState>> {
        self.inner.move_slots.lock().remove(id)
    }

    /// Keeps `loading`, a place [`Self::take_move_slot`] took, reserved
    /// again after a failed installation.
    pub(crate) fn return_move_slot(&self, loading: knotrel_runtime::LoadingGraph<GraphState>) {
        let id = loading.id().clone();
        self.inner.move_slots.lock().insert(id, loading);
    }

    /// Gives up the place reserved for the move of `id` here, if any: the
    /// move ended without the graph coming here.
    pub(crate) fn release_move_slot(&self, id: &knotrel_runtime::GraphId) {
        let released = self.inner.move_slots.lock().remove(id);
        drop(released);
    }

    /// Whether this node may serve `graph` now: it holds the graph's claim
    /// and its lease deadline has not passed.
    pub(crate) fn serves(&self, graph: &knotrel_runtime::GraphId) -> bool {
        match self.inner.state.ownership(graph) {
            Ownership::Owned(lease) => self.inner.link.clock.now() < lease.deadline,
            _ => false,
        }
    }

    /// The epoch of the claim under which this node may serve `graph` now.
    pub(crate) fn serving_epoch(&self, graph: &knotrel_runtime::GraphId) -> Option<Epoch> {
        match self.inner.state.ownership(graph) {
            Ownership::Owned(lease) if self.inner.link.clock.now() < lease.deadline => {
                Some(Epoch::new(lease.epoch))
            }
            _ => None,
        }
    }

    /// The cluster metrics of this node.
    pub(crate) fn telemetry(&self) -> &telemetry::ClusterTelemetry {
        &self.inner.link.telemetry
    }

    /// The client of other nodes' internal listeners ([`crate::internal`]).
    pub(crate) fn internal_client(&self) -> &crate::internal::InternalClient {
        &self.inner.internal
    }

    /// Whether the node registered with `internal_url` runs with this
    /// node's `KNOTREL_CLUSTER_INTERNAL_TLS` setting, as the scheme of its
    /// URL says (`https://` with `mutual`): a move between them is allowed
    /// (ADR 0034 decision 4).
    pub(crate) fn same_internal_tls(&self, internal_url: &str) -> bool {
        internal_url.starts_with("https://") == self.internal_client().is_mutual()
    }

    /// Why a move between this node and the node registered with
    /// `internal_url` is refused, naming the setting, if their
    /// `KNOTREL_CLUSTER_INTERNAL_TLS` settings differ.
    pub(crate) fn mixed_internal_tls(
        &self,
        node: &ClusterNodeId,
        internal_url: &str,
    ) -> Option<String> {
        mixed_internal_tls(
            (self.node_id(), self.internal_client().is_mutual()),
            (node, internal_url.starts_with("https://")),
        )
    }

    /// Internal mutual TLS, with `KNOTREL_CLUSTER_INTERNAL_TLS=mutual`.
    pub(crate) fn internal_tls(&self) -> Option<&Arc<crate::internal::InternalTls>> {
        self.inner.link.internal_tls.as_ref()
    }

    /// The control plane, for the migration transfer's checks (ADR 0029).
    pub(crate) fn plane(&self) -> &Arc<dyn ControlPlane> {
        &self.inner.link.plane
    }

    /// Whether this node runs background tasks (off in tests that drive
    /// them by hand).
    pub(crate) fn runs_background(&self) -> bool {
        self.inner.link.background
    }

    /// This node's identifier.
    pub(crate) fn node_id(&self) -> &ClusterNodeId {
        &self.inner.node
    }

    /// The current instant on the lease clock.
    pub(crate) fn now(&self) -> Instant {
        self.inner.link.clock.now()
    }

    /// Whether the copies of a graph must be in different zones.
    pub(crate) fn replica_zones(&self) -> crate::ReplicaZones {
        self.inner.replica_zones
    }

    /// How far the replicas of the graphs this node leads may fall behind.
    pub(crate) fn replication_limits(&self) -> &crate::ReplicationLimits {
        &self.inner.replication_limits
    }

    /// The replicated graphs this node leads (ADR 0056).
    pub(crate) fn leading(&self) -> &Arc<crate::replication::serve::Leading> {
        &self.inner.leading
    }

    /// The replicas on this node (ADR 0041).
    pub(crate) fn held_replicas(&self) -> &crate::replication::memory::HeldReplicas {
        &self.inner.held_replicas
    }

    /// The write gates of planned moves from this node (ADR 0028).
    pub(crate) fn gates(&self) -> &Arc<crate::migration::source::Gates> {
        &self.inner.gates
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
        if self.has_left() {
            return Err(ControlPlaneError::Unavailable(
                "this node left the cluster".into(),
            ));
        }
        if self.excluded() {
            return Err(ControlPlaneError::Unavailable(
                "the operator excluded this node from control-plane layout 2".into(),
            ));
        }
        if self.auth_fenced() {
            return Err(ControlPlaneError::Unavailable(
                "etcd authentication is off; waiting for it to be on again".into(),
            ));
        }
        let plane = &self.inner.link.plane;
        // The lease held when authentication went off: its claims go now
        // rather than at its expiry.
        let abandoned = self.inner.auth.lock().abandoned.take();
        if let Some(lease) = abandoned {
            let _ = plane.revoke_lease(lease).await;
        }
        // Nothing is joined, so nothing is claimed, without the check.
        if let Err(error) = pin_etcd_cluster(plane.as_ref(), &self.inner.persistence).await {
            if !matches!(error, PinError::Plane(_)) {
                tracing::error!(node = %self.inner.node, %error, "not joining the cluster");
            }
            return Err(error.into());
        }
        let sent = self.inner.link.clock.now();
        let grant = plane.grant_lease(self.inner.link.timing.ttl).await?;
        let registration = self.registration(grant.lease, self.advertisement());
        let revision = match plane.register_node(registration).await {
            Ok(registered) => {
                let revision = registered.revision;
                *self.inner.registration.lock() =
                    (registered.revision, registered.value.advertised);
                revision
            }
            Err(error) => {
                audit::Event::new(audit::Kind::Register, self).failed(&error);
                let _ = plane.revoke_lease(grant.lease).await;
                return Err(error);
            }
        };
        {
            let mut state = self.inner.state.lease.lock();
            let mut auth = self.inner.auth.lock();
            if auth.excluded {
                // Excluded meanwhile: never serve under this lease.
                return Err(ControlPlaneError::Unavailable(
                    "the operator excluded this node from control-plane layout 2".into(),
                ));
            }
            if auth.fenced {
                // Authentication went off meanwhile: never serve under
                // this lease.
                auth.abandoned = Some(grant.lease);
                return Err(ControlPlaneError::Unavailable(
                    "etcd authentication is off; waiting for it to be on again".into(),
                ));
            }
            *state = LeaseState::Held {
                lease: grant.lease,
                deadline: self.deadline_from(sent, grant.ttl),
            };
        }
        tracing::info!(node = %self.inner.node, lease = grant.lease.get(), "joined the cluster");
        audit::Event::new(audit::Kind::Register, self)
            .revision(revision)
            .applied("joined with a new lease");
        self.reclaim().await;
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
        let started = std::time::Instant::now();
        let renewed = self.inner.link.plane.keep_alive(lease).await;
        let outcome = match &renewed {
            Ok(_) => telemetry::RenewalOutcome::Success,
            Err(ControlPlaneError::Conflict(Conflict::LeaseNotFound { .. })) => {
                telemetry::RenewalOutcome::Lost
            }
            Err(_) => telemetry::RenewalOutcome::Error,
        };
        self.inner
            .link
            .telemetry
            .renewal(outcome, started.elapsed());
        match renewed {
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

    /// A handle on this node that does not keep it alive.
    pub(crate) fn downgrade(&self) -> WeakClusterNode {
        WeakClusterNode(Arc::downgrade(&self.inner))
    }

    /// Whether this node left the cluster ([`Self::leave`]).
    fn has_left(&self) -> bool {
        self.inner.left.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Leaves the cluster at the end of a graceful shutdown, once no
    /// request or graph job is left: this node stops serving its graphs
    /// (it forgets its lease and claims) and never joins again, then it
    /// revokes its lease, which releases every claim bound to it. A node
    /// restarted on the same data directory then claims its graphs again
    /// at once instead of waiting for the lease to expire.
    ///
    /// Revoking is to the control plane what the lease's expiry is, only
    /// sooner, and this node stopped serving first: no other node can own
    /// one of its graphs while it still serves it. When the revocation
    /// fails, the lease expires by itself.
    pub(crate) async fn leave(&self) {
        let _membership = self.inner.membership.lock().await;
        self.inner
            .left
            .store(true, std::sync::atomic::Ordering::Release);
        let previous = std::mem::replace(&mut *self.inner.state.lease.lock(), LeaseState::None);
        self.inner.state.claims.lock().held.clear();
        let LeaseState::Held { lease, .. } = previous else {
            return;
        };
        match self.inner.link.plane.revoke_lease(lease).await {
            Ok(()) => {
                tracing::info!(node = %self.inner.node, "left the cluster; the node's claims are released");
                audit::Event::new(audit::Kind::LeaseRevoked, self).applied("left the cluster");
            }
            Err(error) => {
                tracing::warn!(node = %self.inner.node, %error, "left the cluster; the node's claims are released when its lease expires")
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
            self.inner.link.telemetry.lease_lost();
            tracing::warn!(node = %self.inner.node, "node lease expired; claims dropped");
            audit::Event::new(audit::Kind::LeaseLost, self).lost("the node lease expired");
        }
    }

    /// The local deadline of a renewal sent at `sent` that granted `ttl`.
    ///
    /// The deadline never counts more than the time-to-live the node asked
    /// for, even when the control plane granted more (etcd raises a TTL
    /// below its minimum, about 1.5 election timeouts, to that minimum). A
    /// local deadline shorter than the lease only stops the node earlier,
    /// so it stays safe, and it keeps the bound the layout-2 exclusion wait
    /// assumes: an excluded node has stopped by sent + the asked TTL on its
    /// own clock (gate section 9.1).
    fn deadline_from(&self, sent: Instant, ttl: LeaseTtl) -> Instant {
        let ttl = ttl.min(self.inner.link.timing.ttl);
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

    /// The lease, if its deadline is valid now.
    fn valid_lease(&self) -> Result<LeaseId, ControlPlaneError> {
        self.lease()
            .filter(|_| self.has_valid_lease())
            .map(|(lease, _)| lease)
            .ok_or_else(|| ControlPlaneError::Unavailable("this node holds no valid lease".into()))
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
        let lease = self.valid_lease()?;
        self.claim_under(lease, tenant, graph, expected).await
    }

    /// [`Self::claim`] under `lease`, which was valid when the caller read it.
    async fn claim_under(
        &self,
        lease: LeaseId,
        tenant: &knotrel_runtime::TenantId,
        graph: &knotrel_cluster::GraphId,
        expected: Epoch,
    ) -> Result<Epoch, ControlPlaneError> {
        let next = expected
            .next()
            .ok_or(ControlPlaneError::Conflict(Conflict::EpochExhausted))?;
        let key: Arc<str> = graph.as_str().into();
        self.record(tenant, &key, next).await?;
        let started = std::time::Instant::now();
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
            .await;
        self.inner
            .link
            .telemetry
            .claim(telemetry::ClaimOutcome::of(&claimed), started.elapsed());
        let claimed = claimed.inspect_err(|error| {
            audit::Event::new(audit::Kind::Claim, self)
                .graph(graph)
                .epoch(next)
                .failed(error);
        })?;
        let epoch = claimed.value.epoch;
        audit::Event::new(audit::Kind::Claim, self)
            .graph(graph)
            .epoch(epoch)
            .revision(claimed.revision)
            .applied("claimed");
        self.hold(key, lease, epoch);
        Ok(epoch)
    }

    /// Claims the graph of `entry`, whose copy this node has, at the next
    /// epoch ([`Self::claim`]). One with replicas answers nothing until this
    /// node leads it in that epoch ([`crate::replication::members`]).
    pub(crate) async fn claim_again(
        &self,
        tenant: &knotrel_runtime::TenantId,
        entry: &CatalogEntry,
    ) -> Result<Epoch, ControlPlaneError> {
        self.claim_knowing(tenant, entry, None).await
    }

    /// [`Self::claim_again`], by a node that knows that everything up to
    /// `known` in the graph's log is committed.
    async fn claim_knowing(
        &self,
        tenant: &knotrel_runtime::TenantId,
        entry: &CatalogEntry,
        known: Option<knotrel_storage::wal::CommitPosition>,
    ) -> Result<Epoch, ControlPlaneError> {
        let graph = &entry.graph;
        // Before the graph is withheld: a claim that this node holds then is
        // under this lease or an earlier one, so either it goes on and this
        // claim is refused, or it ended before this one is granted
        // ([`crate::replication::serve::Leading::serve`]).
        let lease = self.valid_lease()?;
        let replicated = entry.replica_set.is_some();
        if replicated {
            let handle = knotrel_runtime::GraphId::parse(graph.as_str())
                .ok()
                .and_then(|id| self.inner.runtime.get(tenant, &id).ok());
            let handle = handle.ok_or_else(|| {
                ControlPlaneError::Unavailable("the replicated graph is not on this node".into())
            })?;
            self.leading().withhold(graph, &handle);
        }
        let epoch = self.claim_under(lease, tenant, graph, entry.epoch).await?;
        if replicated {
            self.leading().claimed_knowing(graph, epoch, known);
        }
        Ok(epoch)
    }

    /// Makes this node, which has a replica of the graph of `entry`, its
    /// owner ([ADR 0042] decision 1). The caller has recorded the next epoch
    /// next to the replica's copy. The graph is not in the local catalog yet:
    /// once it is, call [`Self::hold_promoted`].
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Unavailable`] without a valid lease; otherwise
    /// the control plane's error.
    ///
    /// [ADR 0042]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0042-promotion-and-fencing.md
    pub(crate) async fn promote(
        &self,
        entry: &CatalogEntry,
        accept_data_loss: bool,
    ) -> Result<knotrel_cluster::Versioned<knotrel_cluster::Claim>, ControlPlaneError> {
        let lease = self.valid_lease()?;
        let started = std::time::Instant::now();
        let request = knotrel_cluster::PromotionRequest {
            claim: ClaimRequest {
                graph: entry.graph.clone(),
                node: self.inner.node.clone(),
                lease,
                expected_epoch: entry.epoch,
            },
            accept_data_loss,
        };
        let claimed = self.inner.link.plane.promote(request).await;
        let outcome = telemetry::ClaimOutcome::of(&claimed);
        let telemetry = &self.inner.link.telemetry;
        telemetry.claim(outcome, started.elapsed());
        claimed
    }

    /// Holds `claim`, of a graph that this node was promoted for and has in
    /// its local catalog now, withheld. `known` is the commit position that
    /// the replica had learned.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Unavailable`] if the epoch could not be recorded.
    pub(crate) async fn hold_promoted(
        &self,
        tenant: &knotrel_runtime::TenantId,
        claim: &knotrel_cluster::Claim,
        known: Option<knotrel_storage::wal::CommitPosition>,
    ) -> Result<(), ControlPlaneError> {
        let key: Arc<str> = claim.graph.as_str().into();
        self.record(tenant, &key, claim.epoch).await?;
        self.hold(key, claim.lease, claim.epoch);
        self.leading()
            .claimed_knowing(&claim.graph, claim.epoch, known);
        Ok(())
    }

    /// Claims a graph that this node was promoted for, whose promotion it has
    /// just finished after a restart, or that its leader handed over, unless
    /// it holds the claim. `known` is as for [`Self::hold_promoted`].
    ///
    /// # Errors
    ///
    /// As [`Self::claim`]; try again.
    pub(crate) async fn claim_promoted(
        &self,
        tenant: &knotrel_runtime::TenantId,
        graph: &knotrel_cluster::GraphId,
        known: Option<knotrel_storage::wal::CommitPosition>,
    ) -> Result<(), ControlPlaneError> {
        let lease = self.valid_lease()?;
        let entry = self.entry(graph.clone()).await?;
        let Some(entry) = entry.filter(|entry| self.owns_entry(&entry.value)) else {
            // It went on elsewhere: the next start quarantines this copy.
            return Ok(());
        };
        // The answer of the promotion was lost, and this is still the same
        // process.
        let claim = self.inner.link.plane.claim_of(graph.clone()).await?;
        if let Some(claim) = claim.filter(|claim| claim.value.lease == lease) {
            return self.hold_promoted(tenant, &claim.value, known).await;
        }
        self.claim_knowing(tenant, &entry.value, known)
            .await
            .map(|_| ())
    }

    /// Holds the claim of `key` at `epoch`, granted under `lease`, unless
    /// that lease was lost while the claim was in flight (which dropped
    /// every claim).
    fn hold(&self, key: Arc<str>, lease: LeaseId, epoch: Epoch) {
        let mut claims = self.inner.state.claims.lock();
        if matches!(*self.inner.state.lease.lock(), LeaseState::Held { lease: current, .. } if current == lease)
        {
            claims.held.insert(key, epoch);
        }
    }

    /// Claims the graph a committed move hands to this node, its
    /// destination, at epoch e + 1 ([ADR 0028] decision 4), recording the
    /// epoch first ([ADR 0026] decision 3). Returns the claimed epoch, or
    /// `None` while the source still holds its claim (try again later).
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Unavailable`] without a valid lease; the errors
    /// of [`knotrel_cluster::DestinationMove::prepare_claim`] and
    /// [`knotrel_cluster::DestinationMove::claim`]. A move that is no
    /// longer committed (the graph went elsewhere) answers `None`.
    ///
    /// [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md
    pub(crate) async fn take_over(
        &self,
        tenant: &knotrel_runtime::TenantId,
        mv: &mut knotrel_cluster::DestinationMove,
    ) -> Result<Option<Epoch>, ControlPlaneError> {
        use knotrel_cluster::{DestinationStatus, TakeOver};
        let lease = self.valid_lease()?;
        let plane = self.inner.link.plane.as_ref();
        let key: Arc<str> = mv.record().value.graph.as_str().into();
        let epoch = match mv.prepare_claim(plane, lease).await? {
            TakeOver::WaitingForRelease { .. } => return Ok(None),
            TakeOver::AlreadyOwner { epoch } => epoch,
            TakeOver::Ready(ticket) => {
                self.record(tenant, &key, ticket.epoch()).await?;
                let started = std::time::Instant::now();
                let claimed = mv.claim(plane, ticket).await;
                let outcome = telemetry::ClaimOutcome::granted(
                    &claimed
                        .as_ref()
                        .map(|status| matches!(status, DestinationStatus::Owner { .. })),
                );
                self.inner.link.telemetry.claim(outcome, started.elapsed());
                let DestinationStatus::Owner { epoch } = claimed? else {
                    return Ok(None);
                };
                epoch
            }
        };
        audit::Event::new(audit::Kind::MoveTakeover, self)
            .graph(&key)
            .epoch(epoch)
            .applied("the destination claimed the moved graph");
        let mut claims = self.inner.state.claims.lock();
        // A lease lost while the claim was in flight dropped every claim.
        let held = matches!(*self.inner.state.lease.lock(), LeaseState::Held { lease: current, .. } if current == lease);
        claims.held.extend(held.then_some((key, epoch)));
        Ok(Some(epoch))
    }

    /// Records `epoch`, which this node is about to claim for `graph`: in
    /// memory, then as the graph's ownership stamp in the local catalog
    /// when the graph is catalogued there ([ADR 0026] decision 3). A graph
    /// not catalogued yet (a creation) gets the stamp with its creation
    /// ([`Self::stamp_of`]); one without persistence keeps it in memory.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Unavailable`] if the stamp could not be
    /// published: nothing may be claimed then.
    async fn record(
        &self,
        tenant: &knotrel_runtime::TenantId,
        key: &Arc<str>,
        epoch: Epoch,
    ) -> Result<(), ControlPlaneError> {
        self.inner
            .state
            .claims
            .lock()
            .recorded
            .insert(Arc::clone(key), (tenant.clone(), epoch));
        let Some(local) = knotrel_runtime::GraphId::parse(key)
            .ok()
            .filter(|id| self.inner.persistence.catalog().contains(id))
        else {
            return Ok(());
        };
        let persistence = Arc::clone(&self.inner.persistence);
        let stamp = self.stamp(epoch);
        let published = crate::graphs::joined(
            tokio::task::spawn_blocking(move || {
                let catalog = persistence.catalog();
                let mut transaction = catalog.transaction();
                // Already recorded durably ([`Self::record_all`]).
                let ownership = transaction
                    .graph(&local)
                    .and_then(|graph| graph.ownership.as_ref());
                if ownership == Some(&stamp) {
                    return Ok(());
                }
                transaction
                    .publish_ownership(&local, stamp)
                    .map_err(|error| error.to_string())
            })
            .await,
        );
        published.map_err(|error| {
            tracing::error!(graph = %key, %error, "the epoch to claim could not be recorded");
            ControlPlaneError::Unavailable(format!(
                "the epoch to claim could not be recorded in the data directory: {error}"
            ))
        })
    }

    /// Records, in one publication of the local catalog, the epoch this
    /// node is about to claim for each of `graphs` (tenant, graph, epoch),
    /// so that each claim that follows finds its epoch recorded already
    /// ([`Self::record`]) instead of publishing the catalog once per graph.
    /// A node restarted with many graphs claims them all again this way.
    /// When the publication fails, nothing is recorded, and each claim
    /// records its own epoch.
    pub(crate) async fn record_all(
        &self,
        graphs: Vec<(knotrel_runtime::TenantId, knotrel_cluster::GraphId, Epoch)>,
    ) {
        let (stamps, recorded): (Vec<_>, Vec<_>) = graphs
            .into_iter()
            .filter_map(|(tenant, graph, epoch)| {
                let local = knotrel_runtime::GraphId::parse(graph.as_str()).ok()?;
                let key = Arc::<str>::from(graph.as_str());
                Some(((local, self.stamp(epoch)), (key, (tenant, epoch))))
            })
            .unzip();
        if stamps.is_empty() {
            return;
        }
        let persistence = Arc::clone(&self.inner.persistence);
        let published = crate::graphs::joined(
            tokio::task::spawn_blocking(move || {
                persistence
                    .catalog()
                    .transaction()
                    .publish_ownerships(&stamps)
                    .map_err(|error| error.to_string())
            })
            .await,
        );
        match published {
            Ok(()) => self.inner.state.claims.lock().recorded.extend(recorded),
            Err(error) => {
                tracing::warn!(%error, "the epochs to claim could not be recorded at once; each claim records its own");
            }
        }
    }

    /// The ownership stamp of `epoch` claimed by this node.
    pub(crate) fn stamp(&self, epoch: Epoch) -> knotrel_storage::catalog::OwnershipStamp {
        knotrel_storage::catalog::OwnershipStamp {
            node: self.inner.node.as_str().to_owned(),
            epoch: epoch.get(),
        }
    }

    /// The ownership stamp of a graph's first claim by this node, for a
    /// local graph published with its content before its catalog entry
    /// exists ([`crate::graphs::enter_catalog`]).
    pub(crate) fn first_stamp(&self) -> knotrel_storage::catalog::OwnershipStamp {
        self.stamp(Epoch::new(1))
    }

    /// The ownership stamp this node recorded for `graph`, for its local
    /// creation after the first claim; `None` if it recorded none.
    pub(crate) fn stamp_of(&self, graph: &str) -> Option<knotrel_storage::catalog::OwnershipStamp> {
        let claims = self.inner.state.claims.lock();
        let (_, epoch) = claims.recorded.get(graph)?;
        Some(self.stamp(*epoch))
    }

    /// Whether this process claimed `graph`, or was about to, since it
    /// started and has not forgotten it: held now, or to be claimed again
    /// at the next join after a lost lease.
    pub(crate) fn recorded(&self, graph: &str) -> bool {
        self.inner.state.claims.lock().recorded.contains_key(graph)
    }

    /// Forgets the claim of `graph` (after a release or a deletion).
    pub(crate) fn forget(&self, graph: &str) {
        let mut claims = self.inner.state.claims.lock();
        claims.held.remove(graph);
        claims.recorded.remove(graph);
    }

    /// Claims again, under the current lease, every graph whose catalog entry
    /// still names this node at the epoch it recorded, or one less (a claim
    /// recorded whose transaction failed). A graph catalogued under another
    /// owner or epoch is quarantined; one the catalog no longer has is
    /// forgotten; one whose entry cannot be read is retried at the next
    /// join.
    async fn reclaim(&self) {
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
            let graph = knotrel_cluster::GraphId::new(&*key)
                .expect("claims are recorded under valid graph identifiers");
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
                if self.quarantine_claimed(&tenant, &key, epoch).await {
                    self.forget(&key);
                }
                continue;
            }
            // A claim binds to the lease held when it is sent: if `lease`
            // was lost meanwhile, it fails, and the next join retries.
            if let Err(error) = self.claim_again(&tenant, &entry).await {
                tracing::warn!(graph = %key, %error, "claiming the graph again failed");
            }
        }
    }

    /// Quarantines the local copy of `graph`, if this node has one.
    pub(crate) fn quarantine(&self, tenant: &knotrel_runtime::TenantId, graph: &str) {
        let local = knotrel_runtime::GraphId::parse(graph)
            .ok()
            .and_then(|id| self.inner.runtime.get(tenant, &id).ok());
        if let Some(handle) = local {
            handle.quarantine();
        }
    }

    /// Quarantines the local copy of `graph` ([`Self::quarantine`]), then
    /// records the quarantine in the local catalog, so no later startup
    /// loads the copy ([ADR 0026] decision 5). A failed publication is
    /// logged: after a restart, [`Self::adopt_read`] quarantines the copy again.
    pub(crate) async fn quarantine_durably(&self, tenant: &knotrel_runtime::TenantId, graph: &str) {
        self.quarantine(tenant, graph);
        let Ok(local) = knotrel_runtime::GraphId::parse(graph) else {
            return;
        };
        let persistence = Arc::clone(&self.inner.persistence);
        let published = crate::graphs::joined(
            tokio::task::spawn_blocking(move || {
                match persistence
                    .catalog()
                    .transaction()
                    .publish_quarantine(&local)
                {
                    Err(knotrel_runtime::CatalogWriteError::NotCatalogued) => Ok(()),
                    other => other.map_err(|error| error.to_string()),
                }
            })
            .await,
        );
        if let Err(error) = published {
            tracing::error!(%graph, %error, "the quarantine could not be recorded in the data directory");
        }
    }

    /// [`Self::quarantine_durably`] for the copy of `graph` that this node
    /// claimed at `epoch`. `false`, and nothing done, if the local catalog has
    /// a later claim of this node: since the caller read that epoch the graph
    /// became a replica here and was promoted.
    async fn quarantine_claimed(
        &self,
        tenant: &knotrel_runtime::TenantId,
        graph: &str,
        epoch: Epoch,
    ) -> bool {
        let Ok(local) = knotrel_runtime::GraphId::parse(graph) else {
            return true;
        };
        let (cluster, tenant, key) = (self.clone(), tenant.clone(), graph.to_owned());
        let quarantined = tokio::task::spawn_blocking(move || {
            // Under the transaction no promotion publishes the graph.
            let mut transaction = cluster.inner.persistence.catalog().transaction();
            let later = transaction.graph(&local).is_some_and(|graph| {
                let stamp = graph.ownership.as_ref();
                stamp.is_some_and(|stamp| {
                    stamp.node == cluster.inner.node.as_str() && stamp.epoch > epoch.get()
                })
            });
            if later {
                return Ok(false);
            }
            // Not in the local catalog and still loading: a promotion opens it.
            let handle = cluster.inner.runtime.get(&tenant, &local);
            let opens = |handle: &knotrel_runtime::GraphHandle<_>| {
                handle.status() == knotrel_runtime::GraphStatus::Loading
            };
            if transaction.graph(&local).is_none() && handle.as_ref().is_ok_and(opens) {
                return Ok(false);
            }
            cluster.quarantine(&tenant, &key);
            match transaction.publish_quarantine(&local) {
                Ok(()) | Err(knotrel_runtime::CatalogWriteError::NotCatalogued) => Ok(true),
                Err(error) => Err(error.to_string()),
            }
        });
        crate::graphs::joined(quarantined.await).unwrap_or_else(|error| {
            tracing::error!(%graph, %error, "the quarantine could not be recorded in the data directory");
            true
        })
    }

    /// [`Self::adopt_read`], reading the graph's catalog entry first.
    #[cfg(test)]
    pub(crate) async fn adopt(
        &self,
        tenant: &knotrel_runtime::TenantId,
        graph: &knotrel_cluster::GraphId,
        stamp: &knotrel_storage::catalog::OwnershipStamp,
    ) -> Adoption {
        let entry = self.inner.link.plane.graph(graph.clone()).await;
        self.adopt_read(tenant, graph, stamp, entry).await
    }

    /// The epoch [`Self::adopt_read`] claims for a local graph recorded with
    /// `stamp` whose catalog entry is `entry`, if it claims it: the entry
    /// names this node, is not being deleted, and is at the stamped epoch
    /// or one less.
    pub(crate) fn readoption_epoch(
        &self,
        stamp: &knotrel_storage::catalog::OwnershipStamp,
        entry: &CatalogEntry,
    ) -> Option<Epoch> {
        let stamped = Epoch::new(stamp.epoch);
        let current = entry.epoch;
        let claimed = stamp.node == self.inner.node.as_str()
            && entry.owner == self.inner.node
            && entry.state != CatalogState::Deleting
            && (current == stamped || current.next() == Some(stamped));
        claimed.then(|| current.next()).flatten()
    }

    /// Adopts, after a restart, the local graph `graph` of `tenant`, whose
    /// local catalog entry carries `stamp` and whose cluster catalog entry
    /// was read as `entry` (or the error reading it) ([ADR 0026] decision 5,
    /// [ADR 0031] decision 2):
    ///
    /// - a stamp of another node is left to the operator
    ///   ([`Adoption::Foreign`]);
    /// - an entry the catalog marks for deletion on this node is deleted
    ///   here ([`Adoption::Deleting`]);
    /// - a graph the catalog has no entry for is quarantined, never
    ///   deleted: an absent entry is no deletion record, and a wrong,
    ///   rebuilt or restored etcd has none either. Only an operator removes
    ///   the copy;
    /// - this node's stamp one epoch ahead of an entry naming another
    ///   owner is an operator's adoption whose outcome was not learned
    ///   ([`copies`]): left to the operator ([`Adoption::Foreign`]), who
    ///   sends it again;
    /// - an entry naming this node at the stamped epoch, or one less (a
    ///   claim recorded whose transaction failed), is claimed at the next
    ///   epoch, recorded first, and activated if its creation was never
    ///   activated;
    /// - any other entry quarantines the copy.
    ///
    /// Run it after the graph's planned move, if any, was resolved: a move
    /// that committed changed the owner, so the copy is quarantined, never
    /// claimed.
    pub(crate) async fn adopt_read(
        &self,
        tenant: &knotrel_runtime::TenantId,
        graph: &knotrel_cluster::GraphId,
        stamp: &knotrel_storage::catalog::OwnershipStamp,
        entry: Result<Option<knotrel_cluster::Versioned<CatalogEntry>>, ControlPlaneError>,
    ) -> Adoption {
        let held = self
            .inner
            .state
            .claims
            .lock()
            .held
            .get(graph.as_str())
            .copied();
        if let Some(epoch) = held {
            return Adoption::Claimed(epoch);
        }
        if stamp.node != self.inner.node.as_str() {
            tracing::warn!(%graph, recorded_by = %stamp.node, "the local copy was recorded by another node; only the operator may adopt it");
            return Adoption::Foreign;
        }
        let entry = match entry {
            Ok(Some(entry)) => entry,
            Ok(None) => {
                tracing::error!(%graph, "the cluster catalog has no entry for this node's graph; quarantining this copy, not deleting it");
                self.quarantine_durably(tenant, graph.as_str()).await;
                self.forget(graph.as_str());
                return Adoption::Quarantined;
            }
            Err(error) => {
                tracing::warn!(%graph, %error, "the catalog entry cannot be read; adoption retries");
                return Adoption::Retry;
            }
        };
        let stamped = Epoch::new(stamp.epoch);
        let current = entry.value.epoch;
        let owned = entry.value.owner == self.inner.node;
        if owned && entry.value.state == CatalogState::Deleting {
            return Adoption::Deleting(entry);
        }
        // An operator's adoption whose outcome was not learned recorded the
        // next epoch here while the catalog still names the lost owner: the
        // operator tries it again ([`copies`]).
        let adopting = !owned
            && entry.value.state != CatalogState::Deleting
            && current.next() == Some(stamped);
        if adopting {
            tracing::warn!(%graph, owner = %entry.value.owner, "an adoption of the graph did not finish; only the operator may adopt it");
            return Adoption::Foreign;
        }
        if !owned
            || entry.value.state == CatalogState::Deleting
            || (current != stamped && current.next() != Some(stamped))
        {
            tracing::error!(
                %graph,
                owner = %entry.value.owner,
                epoch = current.get(),
                recorded = stamp.epoch,
                "the catalog names another owner or epoch; quarantining this copy"
            );
            if !self
                .quarantine_claimed(tenant, graph.as_str(), stamped)
                .await
            {
                return Adoption::Retry;
            }
            self.forget(graph.as_str());
            return Adoption::Quarantined;
        }
        let epoch = match self.claim_again(tenant, &entry.value).await {
            Ok(epoch) => epoch,
            Err(error) => {
                tracing::info!(%graph, %error, "claiming the graph again failed; adoption retries");
                return Adoption::Retry;
            }
        };
        if entry.value.state == CatalogState::Loading
            && let Err(error) = self.activate(graph.clone(), epoch).await
        {
            tracing::warn!(%graph, %error, "the adopted graph's catalog entry was not activated");
        }
        tracing::info!(%graph, epoch = epoch.get(), "adopted the graph after a restart");
        Adoption::Claimed(epoch)
    }

    /// Marks `graph` `Active` once this node holds it at `epoch`: the
    /// owner's confirmation of a creation ([ADR 0030] decision 2). A node
    /// whose lease deadline passed confirms nothing.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Unavailable`] without a valid lease; otherwise
    /// the control plane's error.
    ///
    /// [ADR 0030]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md
    pub(crate) async fn activate(
        &self,
        graph: knotrel_cluster::GraphId,
        epoch: Epoch,
    ) -> Result<(), ControlPlaneError> {
        self.valid_lease()?;
        let event = audit::Event::new(audit::Kind::Create, self)
            .graph(&graph)
            .epoch(epoch);
        match self
            .inner
            .link
            .plane
            .activate_graph(graph, self.inner.node.clone(), epoch)
            .await
        {
            Ok(entry) => {
                event
                    .revision(entry.revision)
                    .applied("creation confirmed by its owner");
                Ok(())
            }
            Err(error) => {
                event.failed(&error);
                Err(error)
            }
        }
    }

    /// `graph`'s catalog entry, if catalogued.
    ///
    /// # Errors
    ///
    /// The control plane's error.
    pub(crate) async fn entry(
        &self,
        graph: knotrel_cluster::GraphId,
    ) -> Result<Option<knotrel_cluster::Versioned<CatalogEntry>>, ControlPlaneError> {
        self.inner.link.plane.graph(graph).await
    }

    /// One page of `tenant`'s catalog entries after `after`.
    ///
    /// # Errors
    ///
    /// The control plane's error.
    pub(crate) async fn list(
        &self,
        tenant: TenantId,
        after: Option<knotrel_cluster::GraphId>,
        limit: usize,
    ) -> Result<knotrel_cluster::GraphPage, ControlPlaneError> {
        self.inner
            .link
            .plane
            .list_graphs(tenant, after, limit)
            .await
    }

    /// Replaces `graph`'s record if its entry is still at `expected`.
    ///
    /// # Errors
    ///
    /// The control plane's error.
    pub(crate) async fn update_record(
        &self,
        graph: knotrel_cluster::GraphId,
        expected: knotrel_cluster::Revision,
        record: String,
    ) -> Result<knotrel_cluster::Versioned<CatalogEntry>, ControlPlaneError> {
        self.inner
            .link
            .plane
            .update_record(graph, expected, record)
            .await
    }

    /// Marks `graph` `Deleting` if its entry is still at `expected`.
    ///
    /// # Errors
    ///
    /// The control plane's error.
    pub(crate) async fn mark_deleting(
        &self,
        graph: knotrel_cluster::GraphId,
        expected: knotrel_cluster::Revision,
    ) -> Result<knotrel_cluster::Versioned<CatalogEntry>, ControlPlaneError> {
        let event = audit::Event::new(audit::Kind::DeleteStart, self).graph(&graph);
        let marked = self.inner.link.plane.mark_deleting(graph, expected).await;
        match &marked {
            Ok(entry) => event
                .revision(entry.revision)
                .applied("graph marked for deletion"),
            Err(error) => event.failed(error),
        }
        marked
    }

    /// Removes a `Deleting` graph's entry (and this node's claim, if held),
    /// then forgets the claim here.
    ///
    /// # Errors
    ///
    /// The control plane's error.
    pub(crate) async fn remove(
        &self,
        graph: knotrel_cluster::GraphId,
        expected: knotrel_cluster::Revision,
    ) -> Result<(), ControlPlaneError> {
        let removed = self
            .inner
            .link
            .plane
            .remove_graph(graph.clone(), expected, self.inner.node.clone())
            .await;
        let event = audit::Event::new(audit::Kind::Delete, self).graph(&graph);
        match &removed {
            Ok(()) => {
                event.applied("catalog entry removed");
                self.forget(graph.as_str());
            }
            Err(error) => event.failed(error),
        }
        removed
    }

    /// Whether any node holds a claim on `graph`.
    ///
    /// # Errors
    ///
    /// The control plane's error.
    pub(crate) async fn is_claimed(
        &self,
        graph: knotrel_cluster::GraphId,
    ) -> Result<bool, ControlPlaneError> {
        Ok(self.inner.link.plane.claim_of(graph).await?.is_some())
    }

    /// Starts the task that completes the deletions other nodes mark on
    /// this node's graphs ([ADR 0027] decision 6), when built inside a
    /// Tokio runtime and its link runs background tasks. Each round
    /// ([`deletion_round`]) watches the catalog from the current revision;
    /// it first checks the entries of the graphs this node holds, so a
    /// marking made before the watch is not missed. The task holds the
    /// service weakly and ends with it.
    ///
    /// [ADR 0027]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0027-owner-routing-and-no-effect-answers.md
    pub(crate) fn start_deletions(
        &self,
        service: crate::service::WeakService,
        graphs: Arc<crate::graphs::Graphs>,
    ) {
        if !self.inner.link.background {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let watch = DeletionWatch {
            plane: Arc::clone(&self.inner.link.plane),
            node: self.inner.node.clone(),
            state: Arc::downgrade(&self.inner.state),
            service,
            graphs,
            finishing: Arc::default(),
        };
        handle.spawn(async move {
            while let Some(pause) = deletion_round(&watch).await {
                tokio::time::sleep(pause).await;
            }
        });
    }

    /// The graphs whose claims this node holds.
    pub(crate) fn held(&self) -> Vec<Arc<str>> {
        self.inner.state.held()
    }

    /// Whether the catalog entry `entry` names this node as the owner.
    pub(crate) fn owns_entry(&self, entry: &CatalogEntry) -> bool {
        entry.owner == self.inner.node
    }

    /// Reads where `graph` lives, for a request this node does not serve.
    ///
    /// Two linearizable reads at most: the catalog entry, then the owner's
    /// registration when another node owns it. While the owner hints are
    /// watched ([`owners`]), one shared read of the current revision comes
    /// first, and a hint the cache proves current at that revision replaces
    /// the two reads.
    pub(crate) async fn locate(&self, graph: &knotrel_cluster::GraphId) -> Located {
        let cache = &self.inner.owners;
        let confirmed = if cache.is_watched() {
            match cache.confirm(self.inner.link.plane.as_ref()).await {
                Ok(revision) => Some(revision),
                Err(()) => return Located::Unreachable,
            }
        } else {
            None
        };
        if let Some(revision) = confirmed
            && let Some(located) = cache.lookup(graph, revision)
        {
            return located;
        }
        let located = self
            .read_location(graph)
            .await
            .unwrap_or(Located::Unreachable);
        if let Some(revision) = confirmed {
            cache.insert(graph, revision, &located);
        }
        located
    }

    /// The reads of [`Self::locate`]; an error means the catalog cannot be
    /// read.
    async fn read_location(
        &self,
        graph: &knotrel_cluster::GraphId,
    ) -> Result<Located, ControlPlaneError> {
        let plane = &self.inner.link.plane;
        let Some(entry) = plane.graph(graph.clone()).await? else {
            return Ok(Located::Missing);
        };
        let entry: CatalogEntry = entry.value;
        let tenant = entry.tenant.clone();
        if entry.state == CatalogState::Deleting {
            return Ok(Located::Missing);
        }
        if entry.owner == self.inner.node {
            // Owned here, yet not served: a committed move awaiting this
            // node's claim, or no claim (lease lost, or not yet claimed).
            let arriving = plane.migration(graph.clone()).await?.is_some_and(|record| {
                record.value.destination == self.inner.node
                    && matches!(record.value.state, MigrationState::Committed { .. })
            });
            return Ok(if arriving {
                Located::Arriving { tenant }
            } else {
                Located::Unavailable { tenant }
            });
        }
        Ok(match plane.node(entry.owner.clone()).await? {
            Some(registration) => Located::Elsewhere {
                tenant,
                hint: OwnerHint {
                    node: entry.owner.as_str().to_owned(),
                    url: registration.value.client_url,
                    epoch: entry.epoch.get().to_string(),
                },
            },
            None => Located::Unavailable { tenant },
        })
    }
}

/// What the deletion task of [`ClusterNode::start_deletions`] works with.
pub(crate) struct DeletionWatch {
    plane: Arc<dyn ControlPlane>,
    node: ClusterNodeId,
    /// The node's claims, held weakly: the task ends with the node.
    state: std::sync::Weak<Ownerships>,
    service: crate::service::WeakService,
    graphs: Arc<crate::graphs::Graphs>,
    /// The creations being finished, each by one task.
    finishing: Arc<parking_lot::Mutex<std::collections::HashSet<knotrel_cluster::GraphId>>>,
}

/// The pauses before a creation that could not be finished is tried again:
/// the first, which doubles each time, and the longest.
const FINISH_AGAIN: (Duration, Duration) = (Duration::from_millis(250), Duration::from_secs(30));

/// One round of the deletion task: `None` once the node or the service is
/// gone, else the pause before the next round (longer after a control
/// plane error).
async fn deletion_round(watch: &DeletionWatch) -> Option<Duration> {
    match follow_deletions(watch).await {
        Ok(live) => live.then_some(Duration::from_millis(200)),
        Err(_) => Some(Duration::from_secs(1)),
    }
}

/// Completes the deletions marked on this node's graphs, and finishes the
/// creations placed on it ([ADR 0030] decision 2): those already pending
/// (claims held, reservations), then those the catalog watch reports, until
/// the watch breaks (`Ok(true)`) or the node or service is gone
/// (`Ok(false)`).
///
/// [ADR 0030]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md
///
/// # Errors
///
/// The control plane's error before the watch starts.
async fn follow_deletions(watch: &DeletionWatch) -> Result<bool, ControlPlaneError> {
    let marked_here = |entry: &knotrel_cluster::Versioned<CatalogEntry>| {
        entry.value.state == CatalogState::Deleting && entry.value.owner == watch.node
    };
    let revision = watch.plane.current_revision().await?;
    let Some(held) = watch.state.upgrade().map(|state| state.held()) else {
        return Ok(false);
    };
    // Creations placed on this node and not finished yet.
    for reservation in watch.plane.reservations(watch.node.clone()).await? {
        if !start_creation(watch, reservation.graph) {
            return Ok(false);
        }
    }
    for graph in held {
        let graph = knotrel_cluster::GraphId::new(&*graph)
            .expect("claims are held under valid graph identifiers");
        if let Some(entry) = watch.plane.graph(graph).await?
            && marked_here(&entry)
            && !complete_deletion(watch, &entry).await
        {
            return Ok(false);
        }
    }
    let mut watcher = watch
        .plane
        .watch(knotrel_cluster::WatchScope::Catalog, revision)
        .await?;
    while let Ok(event) = watcher.next().await {
        if let knotrel_cluster::Change::Graph(entry) = event.change
            && ((marked_here(&entry) && !complete_deletion(watch, &entry).await)
                || (placement::awaits(&watch.node, &entry.value)
                    && !start_creation(watch, entry.value.graph)))
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Starts finishing `graph`, a creation placed on this node, in its own
/// task ([`crate::graphs::finish_cluster_creation`]); `false` once the
/// service is gone. The task goes on until the graph is claimed or given up:
/// a node that has just started may not have joined yet.
fn start_creation(watch: &DeletionWatch, graph: knotrel_cluster::GraphId) -> bool {
    if watch.service.upgrade().is_none() {
        return false;
    }
    if !watch.finishing.lock().insert(graph.clone()) {
        return true;
    }
    let (service, graphs) = (watch.service.clone(), Arc::clone(&watch.graphs));
    let finishing = Arc::clone(&watch.finishing);
    let mut pause = FINISH_AGAIN.0;
    tokio::spawn(async move {
        while let Some(service) = service.upgrade() {
            let cluster = service.cluster().expect("only a cluster places creations");
            let joined = cluster.has_valid_lease();
            if joined {
                crate::graphs::finish_cluster_creation(&service, &graphs, graph.clone()).await;
            }
            let done = match cluster.entry(graph.clone()).await {
                Ok(entry) => !entry.is_some_and(|entry| {
                    crate::graphs::is_unfinished(&service, cluster, &entry.value)
                }),
                Err(_) => false,
            };
            if done {
                break;
            }
            drop(service);
            tokio::time::sleep(pause).await;
            if joined {
                pause = (pause * 2).min(FINISH_AGAIN.1);
            }
        }
        finishing.lock().remove(&graph);
    });
    true
}

/// Completes one marked deletion; `false` once the service is gone.
async fn complete_deletion(
    watch: &DeletionWatch,
    entry: &knotrel_cluster::Versioned<CatalogEntry>,
) -> bool {
    let Some(service) = watch.service.upgrade() else {
        return false;
    };
    crate::graphs::complete_cluster_deletion(&service, &watch.graphs, entry).await;
    true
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

/// 503 `replication_unavailable` with `Retry-After`: too few nodes of the
/// replicated graph are in sync, and nothing was applied ([ADR 0056]).
///
/// [ADR 0056]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0056-replicated-commits-and-the-turn.md
pub(crate) fn unreplicated() -> Response {
    let mut response = error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::ReplicationUnavailable,
        "too few nodes of the graph are in sync and nothing was applied; retry after Retry-After"
            .into(),
    );
    response.headers_mut().insert(
        axum::http::header::RETRY_AFTER,
        retry_after(Duration::from_secs(1)),
    );
    response
}

/// 503 `replication_lagging` with `Retry-After`: no replica has the newest
/// writes of the graph, up to a limit, and nothing was applied ([ADR 0039]
/// decision 6).
///
/// [ADR 0039]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0039-replication-acknowledgement-levels.md
pub(crate) fn lagging() -> Response {
    let mut response = error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::ReplicationLagging,
        "the replicas of the graph are too far behind and nothing was applied; retry after \
         Retry-After"
            .into(),
    );
    response.headers_mut().insert(
        axum::http::header::RETRY_AFTER,
        retry_after(Duration::from_secs(1)),
    );
    response
}

/// 409 `graph_replicated`: the graph's content is not replaced as a whole
/// while it has replicas, and nothing changed ([ADR 0056] decision 7).
///
/// [ADR 0056]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0056-replicated-commits-and-the-turn.md
pub(crate) fn replicated() -> Response {
    error_response(
        StatusCode::CONFLICT,
        ErrorCode::GraphReplicated,
        "a graph with replicas takes no import and no replace; nothing was changed. Turn its \
         replication off, load it, and turn replication on again"
            .into(),
    )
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

/// 421 `wrong_node`: on control-plane layout 2 only `node` may make this
/// change ([ADR 0037] decision 2: each node writes only its own keys), and
/// nothing was applied here.
///
/// [ADR 0037]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0037-per-node-write-isolation.md
pub(crate) fn wrong_node(node: &ClusterNodeId, what: &str) -> Response {
    error_response(
        StatusCode::MISDIRECTED_REQUEST,
        ErrorCode::WrongNode,
        format!(
            "on control-plane layout 2 only node {node} can {what}, and nothing was applied here; \
             send the same request to that node"
        ),
    )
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
    let Some(graph) = parsed.as_ref().map(cluster_graph) else {
        return Err(Box::new(crate::graphs::not_found()));
    };
    match answer(
        cluster.locate(&graph).await,
        &cluster_tenant(tenant),
        cluster.cutover(),
    ) {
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
/// `metadata`) and the graph's `residency` (`resident` or `bounded`). The
/// control plane treats it as opaque text; any node serves the graph's
/// resource from it ([`decode_record`]).
pub(crate) fn encode_record(
    record: &knotrel_runtime::GraphRecord,
    residency: knotrel_runtime::Residency,
) -> String {
    let mut object = serde_json::Map::new();
    object.insert("created_at".into(), record.created_at().into());
    object.insert("revision".into(), record.revision().into());
    object.insert(
        "residency".into(),
        match residency {
            knotrel_runtime::Residency::Bounded => "bounded",
            _ => "resident",
        }
        .into(),
    );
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

/// A catalog entry's record, decoded ([`encode_record`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CatalogRecord {
    /// The graph's record.
    pub(crate) record: knotrel_runtime::GraphRecord,
    /// Whether the graph is `bounded` (else `resident`).
    pub(crate) bounded: bool,
}

/// Decodes a record written by [`encode_record`]; `None` for text this
/// release does not read (a record written by a newer release, or
/// damaged), which the caller reports as a server error.
pub(crate) fn decode_record(text: &str) -> Option<CatalogRecord> {
    use knotrel_runtime::{GraphRecord, RecordPatch};

    let serde_json::Value::Object(object) = serde_json::from_str(text).ok()? else {
        return None;
    };
    let text_of = |name: &str| object.get(name).and_then(serde_json::Value::as_str);
    let mut record = GraphRecord::new(object.get("created_at")?.as_u64()?);
    if let Some(engine) = text_of("engine") {
        record = record.with_engine(engine).ok()?;
    }
    if let Some(mode) = text_of("mode") {
        record = record.with_mode(mode).ok()?;
    }
    if let Some(persistence) = text_of("persistence") {
        record = record.with_persistence(persistence).ok()?;
    }
    let some = |name: &str| text_of(name).map(|value| Some(value.to_owned()));
    let metadata = match object.get("metadata") {
        None => std::collections::BTreeMap::new(),
        Some(serde_json::Value::Object(map)) => map
            .iter()
            .map(|(key, value)| Some((key.clone(), Some(value.as_str()?.to_owned()))))
            .collect::<Option<_>>()?,
        Some(_) => return None,
    };
    let patch = RecordPatch {
        name: some("name"),
        description: some("description"),
        environment: some("environment"),
        metadata,
        clear_metadata: false,
    };
    let revision = std::num::NonZeroU64::new(object.get("revision")?.as_u64()?)?;
    let record = record.with_patch(&patch).ok()?.with_revision(revision);
    let bounded = match text_of("residency")? {
        "bounded" => true,
        "resident" => false,
        _ => return None,
    };
    Some(CatalogRecord { record, bounded })
}

/// The control plane's tenant as the runtime's: the inverse of
/// [`cluster_tenant`] (both accept the same names).
pub(crate) fn runtime_tenant(tenant: &TenantId) -> knotrel_runtime::TenantId {
    tenant
        .name()
        .map_or_else(knotrel_runtime::TenantId::local_default, |name| {
            knotrel_runtime::TenantId::new(name)
                .expect("runtime and cluster tenant names follow the same rules")
        })
}

/// The runtime's tenant as the control plane's. Both accept the same names
/// (1 to 256 bytes without control characters), so every runtime tenant
/// maps.
pub(crate) fn cluster_tenant(tenant: &knotrel_runtime::TenantId) -> TenantId {
    tenant.name().map_or_else(TenantId::local_default, |name| {
        TenantId::named(name).expect("runtime and cluster tenant names follow the same rules")
    })
}

/// A runtime graph identifier as the control plane's: created graphs'
/// identifiers (`g_` and 32 hexadecimal digits) are valid in both.
pub(crate) fn cluster_graph(id: &knotrel_runtime::GraphId) -> knotrel_cluster::GraphId {
    knotrel_cluster::GraphId::new(id.as_str())
        .expect("created graph identifiers are valid cluster graph identifiers")
}

/// Why a move between nodes `a` and `b`, each with whether it runs with
/// internal mutual TLS, is refused: their `KNOTREL_CLUSTER_INTERNAL_TLS`
/// settings differ (ADR 0034 decision 4).
pub(crate) fn mixed_internal_tls(
    a: (&ClusterNodeId, bool),
    b: (&ClusterNodeId, bool),
) -> Option<String> {
    let setting = |mutual: bool| if mutual { "mutual" } else { "off" };
    (a.1 != b.1).then(|| {
        format!(
            "node {} runs with KNOTREL_CLUSTER_INTERNAL_TLS={} and node {} with {}: a move needs \
             the same setting on both nodes",
            a.0,
            setting(a.1),
            b.0,
            setting(b.1)
        )
    })
}

/// The node's internal client: plain HTTP, or mutual TLS with the material
/// of `link`, reading the registrations from its control plane.
fn internal_client(link: &ControlPlaneLink) -> crate::internal::InternalClient {
    let client = crate::internal::InternalClient::new(
        link.internal_tls.clone(),
        Some(Arc::clone(&link.plane)),
        link.telemetry.clone(),
    );
    #[cfg(test)]
    let client = if link.internal_loopback {
        client.with_loopback()
    } else {
        client
    };
    client
}

/// The URL other nodes use to reach this node's internal listener: the
/// configured `KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL`, else the
/// listener's address, or, when it listens on every interface, the
/// advertised host with the listener's port; over plain HTTP (the internal
/// network is trusted by deployment, [ADR 0029]), or `https://` with
/// internal mutual TLS ([ADR 0034] decision 1).
///
/// [ADR 0029]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md
/// [ADR 0034]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0034-internal-listener-mutual-tls.md
pub(crate) fn internal_url(settings: &ClusterSettings) -> String {
    if let Some(url) = settings.internal_advertise_url() {
        return url.to_owned();
    }
    let scheme = match settings.internal_tls() {
        crate::InternalTlsMode::Off => "http",
        crate::InternalTlsMode::Mutual => "https",
    };
    let listen = settings.internal_listen();
    if !listen.ip().is_unspecified() {
        return format!("{scheme}://{listen}");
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
        Ok(ip) => format!("{scheme}://{}", SocketAddr::new(ip, listen.port())),
        Err(_) => format!("{scheme}://{host}:{}", listen.port()),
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
            .with_internal_advertise_url("http://n1.internal:7443")
            .unwrap();
        assert_eq!(internal_url(&explicit), "http://n1.internal:7443");
    }

    #[test]
    fn catalog_records_round_trip() {
        use knotrel_runtime::{GraphRecord, RecordPatch, Residency};
        let mut metadata = std::collections::BTreeMap::new();
        metadata.insert("team".to_owned(), Some("graphs".to_owned()));
        let record = GraphRecord::new(1_700_000_000)
            .with_engine("cluster_forest")
            .unwrap()
            .with_mode("durable")
            .unwrap()
            .with_persistence("wal")
            .unwrap()
            .with_patch(&RecordPatch {
                name: Some(Some("orders".into())),
                description: Some(Some("a \"quoted\" text".into())),
                environment: Some(Some("prod".into())),
                metadata,
                clear_metadata: false,
            })
            .unwrap()
            .with_revision(std::num::NonZeroU64::new(7).unwrap());
        for (residency, bounded) in [(Residency::Bounded, true), (Residency::Resident, false)] {
            let decoded = decode_record(&encode_record(&record, residency)).unwrap();
            assert_eq!(
                decoded,
                CatalogRecord {
                    record: record.clone(),
                    bounded
                }
            );
        }
        let bare = GraphRecord::new(0);
        assert_eq!(
            decode_record(&encode_record(&bare, Residency::Resident))
                .unwrap()
                .record,
            bare
        );
        for damaged in [
            "",
            "[]",
            "{}",
            r#"{"created_at":1,"revision":0,"residency":"resident"}"#,
        ] {
            assert!(decode_record(damaged).is_none(), "{damaged}");
        }
    }

    #[test]
    fn tenants_map_to_the_control_planes() {
        assert!(cluster_tenant(&knotrel_runtime::TenantId::local_default()).is_local_default());
        let named = knotrel_runtime::TenantId::new("acme").unwrap();
        assert_eq!(cluster_tenant(&named).name(), Some("acme"));
    }
}

/// In-process nodes on one in-memory control plane.
#[cfg(test)]
mod etcd_auth_tests;

/// Server nodes on control-plane layout 2 against a real etcd.
#[cfg(all(test, feature = "test-support"))]
mod layout2_etcd_tests;

#[cfg(test)]
mod node_tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

    use axum::body::{Body, to_bytes};
    use axum::http::{HeaderMap, Request};
    use knotrel_cluster::{
        self as kc, ClusterNodeId, CutoverPosition, Fault, MemoryClient, MemoryControlPlane,
        NewMigration, TransferToken,
    };
    use serde_json::{Value, json};
    use tower::ServiceExt;

    use crate::scripted_plane::ScriptedPlane;
    use crate::service::Service;
    use crate::{Lifecycle, ServerConfig};

    /// A lease clock that jumps an hour ahead at its `n`-th reading after
    /// [`TripClock::arm`], so a test can let the lease deadline pass at any
    /// point of a request. It never goes backwards.
    #[derive(Debug)]
    struct TripClock {
        calls: AtomicU64,
        trip_at: AtomicU64,
        hours: AtomicU64,
    }

    impl TripClock {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                calls: AtomicU64::new(0),
                trip_at: AtomicU64::new(u64::MAX),
                hours: AtomicU64::new(0),
            })
        }

        fn arm(&self, n: u64) {
            self.calls.store(0, SeqCst);
            self.trip_at.store(n, SeqCst);
        }

        /// Disarms the clock; whether it jumped since [`Self::arm`].
        fn disarm(&self) -> bool {
            self.trip_at.swap(u64::MAX, SeqCst) == u64::MAX
        }
    }

    impl LeaseClock for TripClock {
        fn now(&self) -> Instant {
            let call = self.calls.fetch_add(1, SeqCst);
            if call >= self.trip_at.load(SeqCst) {
                self.trip_at.store(u64::MAX, SeqCst);
                self.hours.fetch_add(1, SeqCst);
            }
            Instant::now() + Duration::from_secs(3600 * self.hours.load(SeqCst))
        }
    }

    struct Node {
        service: Service,
        app: axum::Router,
        client: MemoryClient,
        script: Arc<ScriptedPlane>,
        config: ServerConfig,
        clock: Arc<TripClock>,
        dir: std::path::PathBuf,
        lifecycle: Lifecycle,
    }

    impl Drop for Node {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    impl Node {
        fn cluster(&self) -> &ClusterNode {
            self.service.cluster().unwrap()
        }
    }

    /// How a test node is built.
    struct Build<'a> {
        name: &'a str,
        test: &'a str,
        timing: Option<LeaseTiming>,
        configure: fn(ServerConfig) -> ServerConfig,
        settings: fn(ClusterSettings) -> ClusterSettings,
        /// How the node's connection authenticates (ADR 0035).
        auth: kc::EtcdAuth,
    }

    fn build<'a>(name: &'a str, test: &'a str) -> Build<'a> {
        Build {
            name,
            test,
            auth: kc::EtcdAuth::none(),
            timing: None,
            configure: |config| config,
            settings: |settings| settings,
        }
    }

    /// A temporary directory path of its own for each call, named after
    /// `label`. Tests run in parallel threads of one process, and a data
    /// directory stays locked while any server that opened it lives, so no
    /// two servers of a test run may share one.
    fn unique_dir(label: &str) -> std::path::PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "knotrel-cluster-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, SeqCst)
        ));
        // A previous run of the same process ID may have left it behind.
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    impl Build<'_> {
        /// The node, without a lease (its background task, if any, joins).
        fn service(self, plane: &MemoryControlPlane) -> Node {
            let dir = unique_dir(&format!("{}-{}", self.test, self.name));
            let client = plane.connect_with_auth(&self.auth);
            let script = Arc::new(ScriptedPlane::new(client.clone()));
            let clock = TripClock::new();
            let mut settings = ClusterSettings::new(
                self.name,
                &format!("https://{}.example:8080", self.name),
                "127.0.0.1:0".parse().unwrap(),
            )
            .unwrap()
            .with_control_plane_for_test(
                Arc::clone(&script) as Arc<dyn ControlPlane>,
                Arc::clone(&clock) as Arc<dyn LeaseClock>,
                self.timing.is_some(),
            );
            if let Some(timing) = self.timing {
                settings = settings.with_lease_timing_for_test(timing);
            }
            let settings = (self.settings)(settings);
            let config = (self.configure)(ServerConfig::default())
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
            let app = crate::build_router_from_service(
                service.clone(),
                config.clone(),
                lifecycle.clone(),
            );
            Node {
                service,
                app,
                client,
                script,
                config,
                clock,
                dir,
                lifecycle,
            }
        }

        /// The node, joined.
        async fn join(self, plane: &MemoryControlPlane) -> Node {
            let node = self.service(plane);
            node.cluster().join().await.unwrap();
            node
        }
    }

    async fn node(plane: &MemoryControlPlane, name: &str, test: &str) -> Node {
        build(name, test).join(plane).await
    }

    /// Logs every event to nowhere for the current thread, so the fields of
    /// log statements are evaluated.
    fn quiet_logs() -> tracing::subscriber::DefaultGuard {
        tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(std::io::sink)
                .with_max_level(tracing::Level::TRACE)
                .finish(),
        )
    }

    async fn parts(response: Response) -> (StatusCode, HeaderMap, Value) {
        let (status, headers) = (response.status(), response.headers().clone());
        let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, headers, value)
    }

    async fn send(
        node: &Node,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<Value>,
    ) -> (StatusCode, HeaderMap, Value) {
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
        parts(response).await
    }

    async fn create(node: &Node, body: Value) -> String {
        let (status, _, body) = send(node, "POST", "/v1/graphs", &[], Some(body)).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        body["id"].as_str().unwrap().to_owned()
    }

    fn graph(id: &str) -> knotrel_cluster::GraphId {
        knotrel_cluster::GraphId::new(id).unwrap()
    }

    fn node_id(name: &str) -> ClusterNodeId {
        ClusterNodeId::new(name).unwrap()
    }

    /// The graphs a node has locally, without the default graph.
    fn local_graphs(node: &Node) -> usize {
        node.service
            .runtime()
            .list(&knotrel_runtime::TenantId::local_default())
            .into_iter()
            .filter(|id| id.as_str() != "default")
            .count()
    }

    /// Marks `id` deleting and removes its catalog entry, as `by`.
    async fn uncatalog(plane: &MemoryControlPlane, id: &str, by: &str) {
        let client = plane.connect();
        let entry = client.graph(graph(id)).await.unwrap().unwrap();
        let entry = client
            .mark_deleting(graph(id), entry.revision)
            .await
            .unwrap();
        client
            .remove_graph(graph(id), entry.revision, node_id(by))
            .await
            .unwrap();
    }

    fn link() -> Value {
        json!({"op": "link", "source": "1", "target": "2"})
    }

    /// Repeats a request with the node's clock jumping past the lease
    /// deadline at each of the request's clock readings in turn, until the
    /// request reads the clock no more than that. Every answer is a success
    /// or a no-effect (or unconfirmed) 503; the node renews after each jump.
    /// Returns the error codes seen.
    macro_rules! each_trip {
        ($node:expr, $setup:block, $request:expr) => {{
            let mut codes = std::collections::BTreeSet::new();
            for n in 0..64 {
                $setup;
                $node.clock.arm(n);
                let (status, _, body): (StatusCode, HeaderMap, Value) = $request;
                let tripped = $node.clock.disarm();
                if !tripped {
                    assert!(status.is_success(), "{status} {body}");
                    break;
                }
                if !status.is_success() {
                    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
                    let code = body["code"].as_str().unwrap().to_owned();
                    assert!(
                        [
                            "graph_owner_unavailable",
                            "commit_unconfirmed",
                            "unavailable"
                        ]
                        .contains(&code.as_str()),
                        "{body}"
                    );
                    codes.insert(code);
                }
                $node.cluster().renew().await.unwrap();
                assert!(n < 63, "the request kept reading the clock");
            }
            codes
        }};
    }

    #[tokio::test]
    async fn links_nodes_and_answers_describe_themselves() {
        let plane = MemoryControlPlane::new();
        let settings = |plane: &MemoryControlPlane| {
            ClusterSettings::new("n1", "https://n1.example", "127.0.0.1:0".parse().unwrap())
                .unwrap()
                .with_control_plane_for_test(
                    Arc::new(plane.connect()),
                    Arc::new(SystemClock),
                    false,
                )
        };
        let first = settings(&plane);
        assert_eq!(first.clone(), first);
        assert_ne!(first, settings(&plane));
        assert!(format!("{first:?}").contains("ControlPlaneLink"));
        let n1 = node(&plane, "n1", "describe").await;
        assert!(format!("{:?}", n1.cluster()).contains("n1"));

        for (refusal, code) in [
            (
                crate::service::ClusterRefusal::OwnerUnavailable,
                "graph_owner_unavailable",
            ),
            (
                crate::service::ClusterRefusal::CommitUnconfirmed,
                "commit_unconfirmed",
            ),
            (
                crate::service::ClusterRefusal::Lagging,
                "replication_lagging",
            ),
            (
                crate::service::ClusterRefusal::Unreplicated,
                "replication_unavailable",
            ),
        ] {
            let (status, _, body) = parts(crate::api::cluster_refusal(refusal)).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(body["code"], code);
        }

        let tenant = TenantId::named("t1").unwrap();
        let other = TenantId::named("t2").unwrap();
        let hint = OwnerHint {
            node: "n2".into(),
            url: "https://n2.example".into(),
            epoch: "3".into(),
        };
        let cutover = Duration::from_millis(1500);
        assert!(answer(Located::Missing, &tenant, cutover).is_none());
        let (status, _, body) =
            parts(answer(Located::Unreachable, &tenant, cutover).unwrap()).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["code"], "graph_owner_unavailable");
        let elsewhere = Located::Elsewhere {
            tenant: tenant.clone(),
            hint,
        };
        assert!(answer(elsewhere.clone(), &other, cutover).is_none());
        let (status, _, body) = parts(answer(elsewhere, &tenant, cutover).unwrap()).await;
        assert_eq!(status, StatusCode::MISDIRECTED_REQUEST);
        assert_eq!(body["owner"]["epoch"], "3");
        let arriving = Located::Arriving {
            tenant: tenant.clone(),
        };
        assert!(answer(arriving.clone(), &other, cutover).is_none());
        let (status, headers, body) = parts(answer(arriving, &tenant, cutover).unwrap()).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["code"], "graph_moving");
        assert_eq!(headers["retry-after"], "2");
        let unavailable = Located::Unavailable {
            tenant: tenant.clone(),
        };
        assert!(answer(unavailable.clone(), &other, cutover).is_none());
        let (_, _, body) = parts(answer(unavailable, &tenant, cutover).unwrap()).await;
        assert_eq!(body["code"], "graph_owner_unavailable");
        assert_eq!(retry_after(Duration::ZERO), "1");
    }

    #[test]
    fn the_lease_ttl_is_the_one_the_exclusion_wait_assumes() {
        let timing = LeaseTiming::standard();
        assert_eq!(
            timing.ttl.as_duration(),
            knotrel_cluster::EXCLUSION_LEASE_TTL
        );
        assert!(timing.ttl.as_duration() < knotrel_cluster::EXCLUSION_WAIT);
    }

    #[test]
    fn a_larger_granted_ttl_does_not_lengthen_the_deadline() {
        let plane = MemoryControlPlane::new();
        let mut node = build("n1", "granted-ttl");
        node.timing = Some(LeaseTiming::standard());
        let node = node.service(&plane);
        let cluster = node.cluster();
        let sent = Instant::now();
        let asked = cluster.deadline_from(sent, LeaseTiming::standard().ttl);
        let granted_more = cluster.deadline_from(sent, LeaseTtl::from_secs(15).unwrap());
        assert_eq!(granted_more, asked);
        assert_eq!(asked, sent + Duration::from_secs(9));
        // A shorter grant still shortens it.
        let granted_less = cluster.deadline_from(sent, LeaseTtl::from_secs(5).unwrap());
        assert_eq!(granted_less, sent + Duration::from_secs(4));
    }

    #[test]
    fn a_node_built_outside_a_runtime_starts_no_maintenance() {
        let plane = MemoryControlPlane::new();
        let mut node = build("n1", "outside");
        node.timing = Some(LeaseTiming::standard());
        let node = node.service(&plane);
        assert!(node.cluster().lease().is_none());
    }

    #[tokio::test]
    async fn the_background_task_joins_renews_and_ends_with_the_node() {
        let _logs = quiet_logs();
        let plane = MemoryControlPlane::new();
        let mut node = build("n1", "background");
        node.timing = Some(LeaseTiming {
            renew_every: Duration::from_millis(15),
            ..LeaseTiming::standard()
        });
        let node = node.service(&plane);
        // The first attempt fails: the task retries sooner.
        node.client.set_reachable(false);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!node.cluster().has_valid_lease());
        node.client.set_reachable(true);
        for _ in 0..400 {
            if node.cluster().has_valid_lease() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let (lease, first) = node.cluster().lease().unwrap();
        // Renewals move the deadline forward under the same lease.
        for _ in 0..400 {
            if node.cluster().lease().unwrap().1 > first {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let (renewed, later) = node.cluster().lease().unwrap();
        assert_eq!(renewed, lease);
        assert!(later > first);
        let client = node.client.clone();
        drop(node);
        // With the node gone, the task stops renewing: the lease expires.
        tokio::time::sleep(Duration::from_millis(50)).await;
        plane.advance(Duration::from_secs(11));
        assert!(client.keep_alive(lease).await.is_err());
    }

    #[tokio::test]
    async fn membership_steps_without_a_lease_change_nothing() {
        let _logs = quiet_logs();
        let plane = MemoryControlPlane::new();
        let n1 = build("n1", "membership").service(&plane);
        let cluster = n1.cluster();
        cluster.renew().await.unwrap();
        assert!(cluster.lease().is_none());
        let tenant = knotrel_runtime::TenantId::local_default();
        let id = graph("g_0123456789abcdef0123456789abcdef");
        assert!(cluster.claim(&tenant, &id, Epoch::ZERO).await.is_err());
        assert!(cluster.activate(id, Epoch::new(1)).await.is_err());

        cluster.maintain().await.unwrap();
        assert!(cluster.has_valid_lease());
        let (lease, _) = cluster.lease().unwrap();
        // Joining again, or losing another lease, keeps the lease.
        cluster.join().await.unwrap();
        cluster.lose_lease(LeaseId::new(lease.get() + 1));
        assert_eq!(cluster.lease().unwrap().0, lease);
        // Quarantining a graph this node has no copy of does nothing.
        cluster.quarantine(&tenant, "g_0123456789abcdef0123456789abcdef");
        cluster.maintain().await.unwrap();
        n1.client.inject(Fault::Unavailable);
        assert!(cluster.renew().await.is_err());
        assert!(cluster.has_valid_lease());

        // A second node with the same identifier cannot register.
        let twin = build("n1", "membership-twin").service(&plane);
        assert!(twin.cluster().join().await.is_err());
        assert!(twin.cluster().lease().is_none());
    }

    #[tokio::test]
    async fn a_drained_node_leaves_the_cluster_and_releases_its_claims_at_once() {
        let _logs = quiet_logs();
        let plane = MemoryControlPlane::new();
        let n1 = node(&plane, "n1", "leave").await;
        let n2 = node(&plane, "n2", "leave").await;
        let id = create(&n1, json!({})).await;
        let client = plane.connect();
        let adopt = || {
            client.adopt(
                ClaimRequest {
                    graph: graph(&id),
                    node: node_id("n2"),
                    lease: n2.cluster().lease().unwrap().0,
                    expected_epoch: Epoch::new(1),
                },
                node_id("n1"),
            )
        };
        // n1's claim holds the graph while its lease lives.
        assert!(matches!(
            adopt().await,
            Err(ControlPlaneError::Conflict(Conflict::ClaimHeld { .. }))
        ));

        // The end of a graceful shutdown: n1 stops serving, and its claim
        // is released without waiting for its lease to expire.
        assert!(format!("{:?}", n1.lifecycle).contains("WeakClusterNode"));
        n1.lifecycle.drained().await;
        assert!(n1.cluster().lease().is_none());
        let ops = format!("/v1/graphs/{id}/operations");
        let (status, _, body) = send(&n1, "POST", &ops, &[], Some(link())).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        let nodes = plane.connect().nodes().await.unwrap();
        assert!(nodes.iter().all(|node| node.value.node != node_id("n1")));
        assert_eq!(adopt().await.unwrap().value.epoch.get(), 2);
        // A node that left never joins again; leaving again does nothing.
        n1.cluster().maintain().await.unwrap();
        assert!(n1.cluster().join().await.is_err());
        n1.cluster().leave().await;
        assert!(n1.cluster().lease().is_none());
    }

    #[tokio::test]
    async fn a_node_whose_revocation_fails_still_stops_serving_when_it_leaves() {
        let _logs = quiet_logs();
        let plane = MemoryControlPlane::new();
        let n1 = node(&plane, "n1", "leave-fails").await;
        n1.client.inject(Fault::Unavailable);
        n1.cluster().leave().await;
        assert!(n1.cluster().lease().is_none());
        assert!(!n1.cluster().has_valid_lease());
    }

    #[tokio::test]
    async fn a_rejoined_node_claims_its_graphs_again_or_quarantines_them() {
        let _logs = quiet_logs();
        let plane = MemoryControlPlane::new();
        let n1 = node(&plane, "n1", "rejoin").await;
        let n2 = node(&plane, "n2", "rejoin").await;
        let kept = create(&n1, json!({})).await;
        let removed = create(&n1, json!({})).await;
        let adopted = create(&n1, json!({})).await;

        plane.advance(Duration::from_secs(11));
        for node in [&n1, &n2] {
            node.cluster().renew().await.unwrap();
        }
        n2.cluster().join().await.unwrap();
        uncatalog(&plane, &removed, "n2").await;
        plane
            .connect()
            .adopt(
                ClaimRequest {
                    graph: graph(&adopted),
                    node: node_id("n2"),
                    lease: n2.cluster().lease().unwrap().0,
                    expected_epoch: Epoch::new(1),
                },
                node_id("n1"),
            )
            .await
            .unwrap();
        n1.cluster().join().await.unwrap();

        let ops = |id: &str| format!("/v1/graphs/{id}/operations");
        let (status, _, body) = send(&n1, "POST", &ops(&kept), &[], Some(link())).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let entry = plane.connect().graph(graph(&kept)).await.unwrap().unwrap();
        assert_eq!(entry.value.epoch.get(), 2);
        // A local copy the catalog no longer knows is not served.
        let (status, _, body) = send(&n1, "POST", &ops(&removed), &[], Some(link())).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["code"], "graph_owner_unavailable");
        // The adopted graph is n2's now; n1's copy is quarantined.
        let (status, _, body) = send(&n1, "POST", &ops(&adopted), &[], Some(link())).await;
        assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{body}");
        assert_eq!(body["owner"]["node"], "n2");

        // An unreadable catalog, then a claim refused for a passed
        // deadline, keep the claim held.
        n1.client.inject(Fault::Unavailable);
        n1.cluster().reclaim().await;
        n1.clock.arm(0);
        n1.cluster().reclaim().await;
        assert!(n1.clock.disarm());
        n1.cluster().renew().await.unwrap();
        let (status, _, body) = send(&n1, "POST", &ops(&kept), &[], Some(link())).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    #[tokio::test]
    async fn requests_for_graphs_not_served_here_are_answered_from_the_catalog() {
        let plane = MemoryControlPlane::new();
        let n1 = node(&plane, "n1", "locate").await;
        let n2 = node(&plane, "n2", "locate").await;
        let ops = |id: &str| format!("/v1/graphs/{id}/operations");

        let (status, _, body) = send(&n2, "POST", &ops("nope"), &[], Some(link())).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

        // A graph being deleted is not found elsewhere.
        let deleting = create(&n1, json!({"metadata": {"team": "a"}})).await;
        let client = plane.connect();
        let entry = client.graph(graph(&deleting)).await.unwrap().unwrap();
        assert!(entry.value.record.contains("\"team\":\"a\""));
        client
            .mark_deleting(graph(&deleting), entry.revision)
            .await
            .unwrap();
        let (status, _, body) = send(&n2, "POST", &ops(&deleting), &[], Some(link())).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

        // Without the catalog nothing is revealed.
        let moved = create(&n1, json!({})).await;
        n2.client.set_reachable(false);
        let (status, _, body) = send(&n2, "POST", &ops(&moved), &[], Some(link())).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["code"], "graph_owner_unavailable");
        n2.client.set_reachable(true);

        // A committed move to n2 that n2 has not claimed yet.
        let record = client
            .begin_migration(NewMigration {
                graph: graph(&moved),
                source: node_id("n1"),
                destination: node_id("n2"),
                token: TransferToken::generate().unwrap(),
            })
            .await
            .unwrap();
        let record = client
            .enter_cutover(graph(&moved), record.revision, CutoverPosition(0))
            .await
            .unwrap();
        client
            .commit_migration(graph(&moved), record.revision)
            .await
            .unwrap();
        let (status, headers, body) = send(&n2, "POST", &ops(&moved), &[], Some(link())).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["code"], "graph_moving");
        assert_eq!(headers["retry-after"], "5");
    }

    #[tokio::test]
    async fn a_failed_creation_answers_without_a_graph() {
        let _logs = quiet_logs();
        let plane = MemoryControlPlane::new();
        let n1 = node(&plane, "n1", "failures").await;

        // The catalog is not reached: nothing was applied.
        n1.client.inject(Fault::Unavailable);
        let (status, _, body) = send(&n1, "POST", "/v1/graphs", &[], Some(json!({}))).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["code"], "graph_owner_unavailable");
        // The answer is lost: the entry may exist.
        n1.client.inject(Fault::LostAnswer);
        let (status, _, body) = send(&n1, "POST", "/v1/graphs", &[], Some(json!({}))).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["code"], "unavailable");
        assert_eq!(local_graphs(&n1), 0);

        // A retry after the graph was deleted is not found.
        let key = [("idempotency-key", "create-deleted")];
        let (status, _, body) = send(&n1, "POST", "/v1/graphs", &key, Some(json!({}))).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        uncatalog(&plane, body["id"].as_str().unwrap(), "n1").await;
        let (status, _, body) = send(&n1, "POST", "/v1/graphs", &key, Some(json!({}))).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

        // The lease deadline passes at each step of a creation.
        for request in [json!({}), json!({"mode": "durable"})] {
            each_trip!(
                n1,
                {},
                send(&n1, "POST", "/v1/graphs", &[], Some(request.clone())).await
            );
        }
    }

    #[tokio::test]
    async fn local_limits_refuse_a_cluster_creation() {
        let plane = MemoryControlPlane::new();
        let mut quota = build("n1", "quota");
        quota.configure = |config| config.with_tenant_quotas(1, 64, 4).unwrap();
        let quota = quota.join(&plane).await;
        let mut budget = build("n2", "budget");
        budget.configure = |config| config.with_memory_budget(1).unwrap();
        let budget = budget.join(&plane).await;
        // Alone on its control plane: no other node has room for its graph,
        // so its own limit answers.
        let mut room = build("n3", "room");
        room.configure = |config| config.with_max_graphs(1).unwrap();
        let room = room.join(&MemoryControlPlane::new()).await;

        create(&quota, json!({})).await;
        let (status, _, body) = send(&quota, "POST", "/v1/graphs", &[], Some(json!({}))).await;
        assert_ne!(status, StatusCode::CREATED, "{body}");
        let (status, _, body) = send(&budget, "POST", "/v1/graphs", &[], Some(json!({}))).await;
        assert_ne!(status, StatusCode::CREATED, "{body}");
        create(&room, json!({"mode": "durable"})).await;
        let (status, _, body) = send(
            &room,
            "POST",
            "/v1/graphs",
            &[],
            Some(json!({"mode": "durable"})),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["code"], "graph_quota_exceeded");
    }

    #[tokio::test]
    async fn a_deadline_passing_during_a_request_has_no_confirmed_effect() {
        let plane = MemoryControlPlane::new();
        let n1 = node(&plane, "n1", "fenced").await;
        let memory = create(&n1, json!({})).await;
        let durable = create(&n1, json!({"mode": "durable"})).await;
        let ops = format!("/v1/graphs/{memory}/operations");
        let query = json!({"op": "connected", "source": "1", "target": "2"});

        let mut codes = each_trip!(n1, {}, send(&n1, "POST", &ops, &[], Some(link())).await);
        codes.extend(each_trip!(
            n1,
            {},
            send(&n1, "POST", &ops, &[], Some(query.clone())).await
        ));
        let path = format!("/v1/graphs/{memory}/stats");
        codes.extend(each_trip!(n1, {}, send(&n1, "GET", &path, &[], None).await));
        let path = format!("/v1/graphs/{durable}/operations");
        let mut key = 0;
        codes.extend(each_trip!(
            n1,
            {
                key += 1;
            },
            send(
                &n1,
                "POST",
                &path,
                &[("idempotency-key", &format!("key-{key}"))],
                Some(link())
            )
            .await
        ));
        assert!(codes.contains("graph_owner_unavailable"), "{codes:?}");
        assert!(codes.contains("commit_unconfirmed"), "{codes:?}");
    }

    #[tokio::test]
    async fn a_deadline_passing_during_a_feed_has_no_confirmed_effect() {
        let plane = MemoryControlPlane::new();
        let mut n1 = build("n1", "feeder");
        n1.configure = |config| config.with_mode(crate::ServerMode::SourceManaged);
        let n1 = n1.join(&plane).await;
        let (_, headers, _) = send(&n1, "GET", "/v1/stats", &[], None).await;
        let instance = headers["x-knotrel-instance-id"]
            .to_str()
            .unwrap()
            .to_owned();
        let feeder = |id: &str, route: &str, body: Value| {
            let path = format!("/v1/graphs/{id}/feeder/{route}");
            let mut body = body;
            body["instance_id"] = json!(instance);
            if route != "session" {
                body["graph_id"] = json!(id);
            }
            body["feeder_session_id"] = json!("feeder-1");
            body["feeder_epoch"] = json!(1);
            (path, body)
        };
        let session = json!({"lease_duration_ms": 30_000});
        let import = json!({"mode": "create_only", "source_id": "source-1",
                            "source_epoch": "epoch-1", "source_position": "pos-10",
                            "nodes": ["1", "2", "3"], "edges": [{"source": "1", "target": "2"}]});
        let events = json!({"generation": 1, "source_id": "source-1", "source_epoch": "epoch-1",
                            "events": [{"event_id": "e-1", "delivery_sequence": 1,
                                        "prev_delivery_sequence": 0, "source_position": "pos-11",
                                        "prev_source_position": "pos-10", "op": "link",
                                        "source": "2", "target": "3"}]});
        let header = [("x-knotrel-instance-id", instance.as_str())];
        let mut id: String;
        let mut codes = each_trip!(
            n1,
            {
                id = create(&n1, json!({"mode": "source_managed"})).await;
                let (path, body) = feeder(&id, "session", session.clone());
                let (status, _, body) = send(&n1, "POST", &path, &header, Some(body)).await;
                assert_eq!(status, StatusCode::OK, "{body}");
            },
            {
                let (path, body) = feeder(&id, "import", import.clone());
                send(&n1, "POST", &path, &header, Some(body)).await
            }
        );
        codes.extend(each_trip!(
            n1,
            {
                id = create(&n1, json!({"mode": "source_managed"})).await;
                for (route, body) in [("session", &session), ("import", &import)] {
                    let (path, body) = feeder(&id, route, body.clone());
                    let (status, _, body) = send(&n1, "POST", &path, &header, Some(body)).await;
                    assert!(status.is_success(), "{body}");
                }
            },
            {
                let (path, body) = feeder(&id, "events", events.clone());
                send(&n1, "POST", &path, &header, Some(body)).await
            }
        ));
        assert!(codes.contains("graph_owner_unavailable"), "{codes:?}");
        assert!(codes.contains("commit_unconfirmed"), "{codes:?}");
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

    /// Waits for `done`, checking every 10 ms, for at most ten seconds of
    /// wall-clock time: the work waited for (a creation or deletion an
    /// owner finishes, with its disk syncs) takes milliseconds on an idle
    /// machine and can take seconds on a loaded CI runner, so the bound is
    /// generous. A passing test only waits as long as the work takes.
    async fn eventually(mut done: impl AsyncFnMut() -> bool) -> bool {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let finished = done().await;
            if finished || tokio::time::Instant::now() >= deadline {
                return finished;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    mod auth;
    mod contract;
    mod metrics;
    mod owners;
    mod placement;
    mod readiness;
    mod tenant_scope;

    /// The deletion task's inputs for `node`.
    fn watch_of(node: &Node) -> DeletionWatch {
        DeletionWatch {
            plane: Arc::clone(&node.cluster().inner.link.plane),
            node: node.cluster().inner.node.clone(),
            state: Arc::downgrade(&node.cluster().inner.state),
            service: node.service.downgrade(),
            graphs: Arc::new(crate::graphs::Graphs::new(&node.config)),
            finishing: Arc::default(),
        }
    }

    /// Runs one deletion round in the background, and lets it reach its
    /// watch.
    async fn spawn_round(watch: DeletionWatch) -> tokio::task::JoinHandle<Option<Duration>> {
        let round = tokio::spawn(async move { deletion_round(&watch).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        round
    }

    /// Breaks the round's watch and returns its pause.
    async fn end_round(node: &Node, round: tokio::task::JoinHandle<Option<Duration>>) {
        tokio::time::sleep(Duration::from_millis(20)).await;
        node.client.set_reachable(false);
        assert_eq!(round.await.unwrap(), Some(Duration::from_millis(200)));
        node.client.set_reachable(true);
    }

    fn unavailable() -> ControlPlaneError {
        ControlPlaneError::Unavailable("scripted".into())
    }

    fn mismatch() -> ControlPlaneError {
        ControlPlaneError::Conflict(Conflict::RevisionMismatch { current: None })
    }

    #[test]
    fn records_and_tenants_decode_or_are_refused() {
        let record = knotrel_runtime::GraphRecord::new(7);
        let text = encode_record(&record, knotrel_runtime::Residency::Bounded);
        let decoded = decode_record(&text).unwrap();
        assert!(decoded.bounded);
        let mut value: Value = serde_json::from_str(&text).unwrap();
        for (field, refused) in [
            ("metadata", json!(["a"])),
            ("metadata", json!({"team": 1})),
            ("residency", json!("elsewhere")),
        ] {
            let mut changed = value.clone();
            changed[field] = refused;
            assert!(decode_record(&changed.to_string()).is_none(), "{changed}");
        }
        value.as_object_mut().unwrap().remove("metadata");
        assert!(
            decode_record(&value.to_string())
                .unwrap()
                .record
                .metadata()
                .is_empty()
        );
        for text in ["[]", "not json", "{}"] {
            assert!(decode_record(text).is_none());
        }

        let named = TenantId::named("acme").unwrap();
        assert_eq!(runtime_tenant(&named).name(), Some("acme"));
        assert!(runtime_tenant(&TenantId::local_default()).name().is_none());
    }

    #[tokio::test]
    async fn resource_routes_answer_from_a_failing_catalog_with_no_effect() {
        let _logs = quiet_logs();
        let plane = MemoryControlPlane::new();
        let n1 = node(&plane, "n1", "catalog-failures").await;
        let n2 = node(&plane, "n2", "catalog-failures").await;
        let client = plane.connect();
        let a = create(&n1, json!({"name": "a"})).await;
        let path = format!("/v1/graphs/{a}");

        // Without the catalog nothing is revealed.
        n2.client.set_reachable(false);
        for (method, route, body) in [
            ("GET", path.as_str(), None),
            ("GET", "/v1/graphs", None),
            ("PATCH", path.as_str(), Some(json!({"name": "b"}))),
            ("DELETE", path.as_str(), None),
        ] {
            let (status, _, body) = send(&n2, method, route, &[], body).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
            assert_eq!(body["code"], "graph_owner_unavailable");
        }
        n2.client.set_reachable(true);

        let (status, _, body) = send(&n2, "PATCH", "/v1/graphs/nope", &[], Some(json!({}))).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

        // A bounded graph's record keeps its residency.
        let bounded = create(&n1, json!({})).await;
        let entry = client.graph(graph(&bounded)).await.unwrap().unwrap();
        let record = knotrel_runtime::GraphRecord::new(1);
        client
            .update_record(
                graph(&bounded),
                entry.revision,
                encode_record(&record, knotrel_runtime::Residency::Bounded),
            )
            .await
            .unwrap();
        let bounded_path = format!("/v1/graphs/{bounded}");
        let (status, _, body) =
            send(&n2, "PATCH", &bounded_path, &[], Some(json!({"name": "b"}))).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let entry = client.graph(graph(&bounded)).await.unwrap().unwrap();
        assert!(decode_record(&entry.value.record).unwrap().bounded);

        // A record this release cannot read is reported, never guessed.
        let unread = create(&n1, json!({})).await;
        let entry = client.graph(graph(&unread)).await.unwrap().unwrap();
        client
            .update_record(graph(&unread), entry.revision, "garbage".into())
            .await
            .unwrap();
        let unread_path = format!("/v1/graphs/{unread}");
        for (method, body) in [
            ("GET", None),
            ("PATCH", Some(json!({"name": "x"}))),
            ("DELETE", None),
        ] {
            let (status, _, body) = send(&n2, method, &unread_path, &[], body).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
            assert_eq!(body["code"], "unavailable");
        }
        let (_, _, list) = send(&n2, "GET", "/v1/graphs", &[], None).await;
        // The unreadable record is left out of the listing.
        assert_eq!(list["graphs"].as_array().unwrap().len(), 2, "{list}");

        // A creation its owner has not confirmed is loading.
        let loading = "g_00000000-0000-4000-8000-000000000001";
        client
            .create_graph(kc::NewGraph {
                graph: graph(loading),
                tenant: TenantId::local_default(),
                record: encode_record(
                    &knotrel_runtime::GraphRecord::new(1),
                    knotrel_runtime::Residency::Resident,
                ),
                owner: node_id("n1"),
                creation: None,
                tenant_max_graphs: None,
                reservation: kc::ReservationRequest {
                    bytes: 0,
                    registration: client.node(node_id("n1")).await.unwrap().unwrap().revision,
                    room: kc::Room::UNBOUNDED,
                },
                replica_set: None,
                now_ms: 0,
            })
            .await
            .unwrap();
        let (status, _, body) = send(&n2, "GET", &format!("/v1/graphs/{loading}"), &[], None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "loading");

        // Updates: stale, unchanged, invalid, contended, unreachable.
        let stale = [("if-match", "\"9\"")];
        let (status, _, _) = send(&n2, "PATCH", &path, &stale, Some(json!({"name": "b"}))).await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);
        let (status, _, body) = send(&n2, "PATCH", &path, &[], Some(json!({"name": "a"}))).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["revision"], "1");
        let full: serde_json::Map<String, Value> =
            (0..16).map(|i| (format!("k{i}"), json!("v"))).collect();
        let crowded = create(&n1, json!({"metadata": full})).await;
        let (status, _, body) = send(
            &n2,
            "PATCH",
            &format!("/v1/graphs/{crowded}"),
            &[],
            Some(json!({"metadata": {"k16": "v"}})),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        n2.script.fail("update_record", mismatch(), 3);
        let (status, _, body) = send(&n2, "PATCH", &path, &[], Some(json!({"name": "c"}))).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["code"], "unavailable");
        n2.script.fail("update_record", unavailable(), 1);
        let (status, _, body) = send(&n2, "PATCH", &path, &[], Some(json!({"name": "c"}))).await;
        assert_eq!(body["code"], "graph_owner_unavailable", "{status} {body}");

        // Deletions: stale, contended, unreachable, during a move.
        let (status, _, _) = send(&n2, "DELETE", &path, &stale, None).await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);
        n2.script.fail("mark_deleting", mismatch(), 3);
        let (status, _, body) = send(&n2, "DELETE", &path, &[], None).await;
        assert_eq!(body["code"], "unavailable", "{status} {body}");
        n2.script.fail("mark_deleting", unavailable(), 1);
        let (status, _, body) = send(&n2, "DELETE", &path, &[], None).await;
        assert_eq!(body["code"], "graph_owner_unavailable", "{status} {body}");
        client
            .begin_migration(NewMigration {
                graph: graph(&a),
                source: node_id("n1"),
                destination: node_id("n2"),
                token: TransferToken::generate().unwrap(),
            })
            .await
            .unwrap();
        let (status, headers, body) = send(&n2, "DELETE", &path, &[], None).await;
        assert_eq!(body["code"], "graph_moving", "{status} {body}");
        assert_eq!(headers["retry-after"], "5");
        let (status, _, body) = send(&n2, "GET", &path, &[], None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["name"], "a");
    }

    #[test]
    fn catalog_failures_keep_the_single_node_answers() {
        for (error, status) in [
            (
                ControlPlaneError::Conflict(Conflict::GraphNotFound),
                StatusCode::NOT_FOUND,
            ),
            (
                ControlPlaneError::Conflict(Conflict::GraphState {
                    state: CatalogState::Deleting,
                }),
                StatusCode::NOT_FOUND,
            ),
            (unavailable(), StatusCode::SERVICE_UNAVAILABLE),
            (
                ControlPlaneError::OutcomeUnknown("lost".into()),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
        ] {
            assert_eq!(
                crate::graphs::catalog_failure(&error, "update").status(),
                status,
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn a_deletion_ends_on_the_owner_or_where_no_node_holds_the_graph() {
        let _logs = quiet_logs();
        let plane = MemoryControlPlane::new();
        let n1 = node(&plane, "n1", "deletion-ends").await;
        let n2 = node(&plane, "n2", "deletion-ends").await;
        let client = plane.connect();

        // On the owner the graph is deleted even if the entry stays.
        let owned = create(&n1, json!({})).await;
        n1.script.fail("remove_graph", unavailable(), 1);
        let (status, _, body) =
            send(&n1, "DELETE", &format!("/v1/graphs/{owned}"), &[], None).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        let entry = client.graph(graph(&owned)).await.unwrap().unwrap();
        assert_eq!(entry.value.state, CatalogState::Deleting);

        // Without an owner any node removes the entry.
        let orphan = create(&n1, json!({})).await;
        let kept = create(&n1, json!({})).await;
        plane.advance(Duration::from_secs(11));
        for node in [&n1, &n2] {
            node.cluster().renew().await.unwrap();
        }
        n2.cluster().join().await.unwrap();
        let (status, _, body) =
            send(&n2, "DELETE", &format!("/v1/graphs/{orphan}"), &[], None).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        assert!(client.graph(graph(&orphan)).await.unwrap().is_none());
        n2.script.fail("remove_graph", unavailable(), 1);
        let (status, _, body) = send(&n2, "DELETE", &format!("/v1/graphs/{kept}"), &[], None).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    }

    #[tokio::test]
    async fn the_owner_completes_marked_deletions_round_by_round() {
        let _logs = quiet_logs();
        let plane = MemoryControlPlane::new();
        let n1 = node(&plane, "n1", "rounds").await;
        let n2 = node(&plane, "n2", "rounds").await;
        let client = plane.connect();
        let delete = async |id: &str| {
            let (status, _, body) =
                send(&n2, "DELETE", &format!("/v1/graphs/{id}"), &[], None).await;
            assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        };
        let gone = async |id: &str| client.graph(graph(id)).await.unwrap().is_none();
        let first = create(&n1, json!({})).await;

        // A failing control plane pauses the task for a second.
        for method in ["current_revision", "graph", "watch"] {
            n1.script.fail(method, unavailable(), 1);
            assert_eq!(
                deletion_round(&watch_of(&n1)).await,
                Some(Duration::from_secs(1)),
                "{method}"
            );
        }
        // The task ends with the node.
        let mut ended = watch_of(&n1);
        ended.state = std::sync::Weak::new();
        assert_eq!(deletion_round(&ended).await, None);

        // ... and with the service, whether the marking is found first or
        // watched.
        let dead = {
            let other = node(&plane, "n3", "rounds").await;
            other.service.downgrade()
        };
        assert!(dead.upgrade().is_none(), "the service is gone");
        delete(&first).await;
        let mut ended = watch_of(&n1);
        ended.service = dead;
        assert_eq!(deletion_round(&ended).await, None);
        let mut watched = watch_of(&n1);
        watched.service = ended.service;
        let empty = Arc::new(Ownerships {
            lease: Mutex::new(LeaseState::None),
            claims: Mutex::new(Claims::default()),
        });
        watched.state = Arc::downgrade(&empty);
        let round = spawn_round(watched).await;
        let second = create(&n1, json!({})).await;
        delete(&second).await;
        assert_eq!(round.await.unwrap(), None);
        assert!(!gone(&first).await && !gone(&second).await);

        // A marking made before the round is found first (even if its
        // entry cannot be removed); one made during the round is watched.
        let third = create(&n1, json!({})).await;
        n1.script.fail("remove_graph", unavailable(), 1);
        let round = spawn_round(watch_of(&n1)).await;
        assert!(eventually(async || gone(&first).await || gone(&second).await).await);
        end_round(&n1, round).await;
        let round = spawn_round(watch_of(&n1)).await;
        delete(&third).await;
        assert!(eventually(async || gone(&third).await).await);
        end_round(&n1, round).await;
        assert!(eventually(async || gone(&first).await && gone(&second).await).await);
    }

    #[tokio::test]
    async fn any_node_serves_the_resource_routes_from_the_catalog() {
        let plane = knotrel_cluster::MemoryControlPlane::new();
        let n1 = node(&plane, "n1", "resources").await;
        let n2 = node(&plane, "n2", "resources").await;
        let (_, _, first) = send(
            &n1,
            "POST",
            "/v1/graphs",
            &[],
            Some(serde_json::json!({"name": "on-n1"})),
        )
        .await;
        let (_, _, second) = send(
            &n2,
            "POST",
            "/v1/graphs",
            &[],
            Some(serde_json::json!({"mode": "durable", "name": "on-n2"})),
        )
        .await;
        let (a, b) = (
            first["id"].as_str().unwrap(),
            second["id"].as_str().unwrap(),
        );

        // The listing is cluster-wide on every node, in identifier order.
        let mut expected = vec![a.to_owned(), b.to_owned()];
        expected.sort();
        for node in [&n1, &n2] {
            let (status, _, body) = send(node, "GET", "/v1/graphs", &[], None).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            let ids: Vec<_> = body["graphs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|graph| graph["id"].as_str().unwrap().to_owned())
                .collect();
            assert_eq!(ids, expected);
        }

        // A record update on n2 of n1's graph is seen from both nodes.
        let path = format!("/v1/graphs/{a}");
        let (status, headers, body) = send(
            &n2,
            "PATCH",
            &path,
            &[("if-match", "\"1\"")],
            Some(serde_json::json!({"description": "patched on n2"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(headers["etag"], "\"2\"");
        let (status, _, body) = send(
            &n2,
            "PATCH",
            &path,
            &[("if-match", "\"1\"")],
            Some(serde_json::json!({"description": "stale"})),
        )
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");
        for node in [&n1, &n2] {
            let (status, _, body) = send(node, "GET", &path, &[], None).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(body["description"], "patched on n2");
            assert_eq!(body["revision"], "2");
            assert_eq!(body["name"], "on-n1");
        }

        // A deletion on n2 of n1's graph is completed by n1.
        let round = spawn_round(watch_of(&n1)).await;
        let (status, _, body) = send(&n2, "DELETE", &path, &[], None).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        let local = knotrel_runtime::GraphId::parse(a).unwrap();
        let tenant = knotrel_runtime::TenantId::local_default();
        let catalog = plane.connect();
        assert!(
            eventually(async || {
                n1.service.runtime().get(&tenant, &local).is_err()
                    && catalog
                        .graph(knotrel_cluster::GraphId::new(a).unwrap())
                        .await
                        .unwrap()
                        .is_none()
            })
            .await,
            "n1 completes the deletion"
        );
        end_round(&n1, round).await;
        for node in [&n1, &n2] {
            let (status, _, _) = send(node, "GET", &path, &[], None).await;
            assert_eq!(status, StatusCode::NOT_FOUND);
        }

        // On its owner, a deletion is done at once.
        let path = format!("/v1/graphs/{b}");
        let (status, _, body) = send(&n2, "DELETE", &path, &[], None).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        let (status, _, body) = send(&n1, "GET", "/v1/graphs", &[], None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["graphs"], serde_json::json!([]));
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
