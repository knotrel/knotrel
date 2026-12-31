//! Metrics of cluster mode (#405): etcd requests, claims, lease renewals
//! and lease losses, audit events, etcd authentication, internal mutual
//! TLS (refusals and reloads, ADR 0034), and, since #417, graph slots,
//! placements, reservations and moves.
//!
//! One [`ClusterTelemetry`] lives in each [`super::ControlPlaneLink`], so
//! it exists before the etcd client sends its first request; the router's
//! [`crate::metrics::Metrics`] registers it when metrics are enabled. Every
//! label takes its values from a closed set fixed at compile time, and no
//! series carries a graph, tenant or node identifier
//! ([ADR 0015](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0015-graph-runtime-and-registry.md)).
//! Every series is created at startup, so dashboards see zeros before the
//! first event. Semantics are specified in `docs/observability-contract.md`.

use knotrel_cluster::{
    AuthProbe, Conflict, ControlPlaneError, EtcdAuthOutcome, EtcdAuthReason, EtcdObserver,
    EtcdOutcome, EtcdRpc,
};
use prometheus_client::{
    collector::Collector,
    encoding::{DescriptorEncoder, EncodeMetric},
    metrics::{
        MetricType, counter::Counter, family::Family, gauge::ConstGauge, histogram::Histogram,
    },
    registry::Registry,
};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;

use super::WeakClusterNode;
use super::audit;
use super::reservations::Held;

/// Upper bounds, in seconds, of the etcd, claim and renewal histograms
/// (plus `+Inf`): from 1 ms to the 5 s etcd request timeout and beyond, as
/// a claim may send several requests.
const CONTROL_PLANE_BUCKETS: [f64; 14] = [
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

type Labels1 = [(&'static str, &'static str); 1];
type Labels2 = [(&'static str, &'static str); 2];
type HistogramFamily<L> = Family<L, Histogram, fn() -> Histogram>;

fn histogram() -> Histogram {
    Histogram::new(CONTROL_PLANE_BUCKETS)
}

/// How a claim ended: the `outcome` label of
/// `knotrel_cluster_claim_duration_seconds`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClaimOutcome {
    /// The claim was granted.
    Success,
    /// The control plane refused it (another claim, another epoch, a lost
    /// lease, a move that ended elsewhere).
    Conflict,
    /// The control plane could not be reached, or the outcome is unknown.
    Error,
}

impl ClaimOutcome {
    const ALL: [Self; 3] = [Self::Success, Self::Conflict, Self::Error];

    fn label(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Conflict => "conflict",
            Self::Error => "error",
        }
    }

    /// The outcome of a claim that answered `result`.
    pub(crate) fn of<T>(result: &Result<T, ControlPlaneError>) -> Self {
        Self::granted(&result.as_ref().map(|_| true))
    }

    /// The outcome of a claim that answered whether it was granted: a move's
    /// claim may answer that the move ended elsewhere, a refusal.
    pub(crate) fn granted(result: &Result<bool, &ControlPlaneError>) -> Self {
        match result {
            Ok(true) => Self::Success,
            Ok(false) | Err(ControlPlaneError::Conflict(_)) => Self::Conflict,
            Err(_) => Self::Error,
        }
    }
}

/// How a lease renewal ended: the `outcome` label of
/// `knotrel_cluster_lease_renewal_duration_seconds`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RenewalOutcome {
    /// The lease was renewed.
    Success,
    /// The control plane no longer knows the lease: it expired, and the
    /// node dropped its claims.
    Lost,
    /// The control plane could not be reached; the node retries while its
    /// deadline lasts.
    Error,
}

impl RenewalOutcome {
    const ALL: [Self; 3] = [Self::Success, Self::Lost, Self::Error];

    fn label(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Lost => "lost",
            Self::Error => "error",
        }
    }
}

/// What an etcd authentication probe found: the `result` label of
/// `knotrel_cluster_etcd_auth_probes_total`. A node without etcd
/// authentication runs no probe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProbeResult {
    /// Authentication is on.
    Enabled,
    /// Authentication is off, and this `transition` node works without a token.
    Migrating,
    /// Authentication is off after the rollback record: expected.
    RolledBack,
    /// Authentication is off without a rollback record: the node fences.
    Disabled,
    /// etcd refused the node's user name and password.
    Refused,
    /// No answer within the probe's timeout, or an unexpected one.
    NoAnswer,
}

impl ProbeResult {
    const ALL: [Self; 6] = [
        Self::Enabled,
        Self::Migrating,
        Self::RolledBack,
        Self::Disabled,
        Self::Refused,
        Self::NoAnswer,
    ];

    fn label(self) -> &'static str {
        match self {
            Self::Enabled => "enabled",
            Self::Migrating => "migrating",
            Self::RolledBack => "rolled_back",
            Self::Disabled => "disabled",
            Self::Refused => "refused",
            Self::NoAnswer => "no_answer",
        }
    }

    /// The result of a probe that answered `probe` (`None`: no answer), or
    /// `None` for a node that does not use authentication.
    pub(crate) fn of(probe: Option<&AuthProbe>) -> Option<Self> {
        Some(match probe {
            None => Self::NoAnswer,
            Some(AuthProbe::NotUsed) => return None,
            Some(AuthProbe::Enabled { .. }) => Self::Enabled,
            Some(AuthProbe::Migrating) => Self::Migrating,
            Some(AuthProbe::RolledBack) => Self::RolledBack,
            Some(AuthProbe::Disabled) => Self::Disabled,
            Some(AuthProbe::Refused) => Self::Refused,
        })
    }
}

/// What a placement is for: the `operation` label of
/// `knotrel_cluster_placements_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Placing {
    /// A persisted graph whose creation this node received.
    Create,
    /// A graph this node moves away because it is being drained.
    Drain,
}

impl Placing {
    const ALL: [Self; 2] = [Self::Create, Self::Drain];

    fn label(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Drain => "drain",
        }
    }
}

/// Where a placement sent its graph: the `outcome` label of
/// `knotrel_cluster_placements_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Placed {
    /// To this node, which had room.
    Local,
    /// To another node.
    Remote,
    /// Nowhere: no node had room. A creation is then answered by this
    /// node's own limits.
    NoRoom,
    /// Nowhere: the nodes with room had the graph's tenant at its quota.
    TenantQuota,
    /// Every node tried refused the reservation. A creation then stays on
    /// this node; a drain tries again.
    Fallback,
    /// Nowhere: the control plane failed.
    Error,
}

impl Placed {
    const ALL: [Self; 6] = [
        Self::Local,
        Self::Remote,
        Self::NoRoom,
        Self::TenantQuota,
        Self::Fallback,
        Self::Error,
    ];

    fn label(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Remote => "remote",
            Self::NoRoom => "no_room",
            Self::TenantQuota => "tenant_quota",
            Self::Fallback => "fallback",
            Self::Error => "error",
        }
    }

    /// The outcome without a node with room, `tenant_quota` telling whether
    /// only the tenant's quota is in the way.
    pub(crate) fn no_room(tenant_quota: bool) -> Self {
        if tenant_quota {
            Self::TenantQuota
        } else {
            Self::NoRoom
        }
    }
}

/// How a move requested to this node ended: the `outcome` label of
/// `knotrel_cluster_moves_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MoveOutcome {
    /// The graph is here.
    Completed,
    /// The move could not start, or the source found the graph cannot move.
    Refused,
    /// The source or another node ended it, or the graph went elsewhere.
    Aborted,
    /// The copy failed.
    CopyFailed,
    /// The control plane failed.
    Error,
}

impl MoveOutcome {
    const ALL: [Self; 5] = [
        Self::Completed,
        Self::Refused,
        Self::Aborted,
        Self::CopyFailed,
        Self::Error,
    ];

    fn label(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Refused => "refused",
            Self::Aborted => "aborted",
            Self::CopyFailed => "copy_failed",
            Self::Error => "error",
        }
    }
}

/// The `reason` labels of `knotrel_cluster_reservation_refusals_total`.
const RESERVATION_REFUSALS: [&str; 4] = ["capacity", "changed", "not_registered", "draining"];

/// Why the control plane refused a reservation with `error`; `None` for an
/// error that is not about the reserved node.
fn reservation_refusal(error: &ControlPlaneError) -> Option<&'static str> {
    let ControlPlaneError::Conflict(conflict) = error else {
        return None;
    };
    match conflict {
        Conflict::CapacityExceeded { .. } => Some("capacity"),
        Conflict::RevisionMismatch { .. } => Some("changed"),
        Conflict::NodeNotRegistered => Some("not_registered"),
        Conflict::NodeDraining => Some("draining"),
        _ => None,
    }
}

/// The cluster metric families of one process; cheap to clone (the
/// families share their series).
#[derive(Clone, Debug)]
pub(crate) struct ClusterTelemetry {
    etcd_requests: Family<Labels2, Counter>,
    etcd_durations: HistogramFamily<Labels1>,
    claims: HistogramFamily<Labels1>,
    renewals: HistogramFamily<Labels1>,
    lease_losses: Counter,
    audit_events: Family<Labels2, Counter>,
    lost_writes: Counter,
    authentications: Family<Labels2, Counter>,
    auth_probes: Family<Labels1, Counter>,
    internal_tls_refusals: Family<Labels2, Counter>,
    internal_tls_reloads: Family<Labels1, Counter>,
    placements: Family<Labels2, Counter>,
    reservation_refusals: Family<Labels1, Counter>,
    moves: Family<Labels1, Counter>,
    /// The reservations as last read; `None` before the first reading and
    /// after one that failed.
    reservations: Arc<Mutex<Option<Held>>>,
}

/// Which end of an internal connection refused the other: the `side`
/// label of `knotrel_cluster_internal_tls_refusals_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TlsSide {
    /// This node's internal listener refused a client.
    Listener,
    /// This node's internal client refused a listener, or refused to use
    /// its URL.
    Client,
}

impl TlsSide {
    const ALL: [Self; 2] = [Self::Listener, Self::Client];

    fn label(self) -> &'static str {
        match self {
            Self::Listener => "listener",
            Self::Client => "client",
        }
    }
}

impl ClusterTelemetry {
    /// Every family, with every series of its closed label set created.
    pub(crate) fn new() -> Self {
        let telemetry = Self {
            etcd_requests: Family::default(),
            etcd_durations: Family::new_with_constructor(histogram),
            claims: Family::new_with_constructor(histogram),
            renewals: Family::new_with_constructor(histogram),
            lease_losses: Counter::default(),
            audit_events: Family::default(),
            lost_writes: Counter::default(),
            authentications: Family::default(),
            auth_probes: Family::default(),
            internal_tls_refusals: Family::default(),
            internal_tls_reloads: Family::default(),
            placements: Family::default(),
            reservation_refusals: Family::default(),
            moves: Family::default(),
            reservations: Arc::default(),
        };
        for operation in Placing::ALL {
            for outcome in Placed::ALL {
                let _ = telemetry.placements.get_or_create(&[
                    ("operation", operation.label()),
                    ("outcome", outcome.label()),
                ]);
            }
        }
        for reason in RESERVATION_REFUSALS {
            let _ = telemetry
                .reservation_refusals
                .get_or_create(&[("reason", reason)]);
        }
        for outcome in MoveOutcome::ALL {
            let _ = telemetry
                .moves
                .get_or_create(&[("outcome", outcome.label())]);
        }
        for side in TlsSide::ALL {
            for reason in crate::internal::Refusal::ALL {
                let _ = telemetry
                    .internal_tls_refusals
                    .get_or_create(&[("side", side.label()), ("reason", reason.label())]);
            }
        }
        for result in ["success", "failure"] {
            let _ = telemetry
                .internal_tls_reloads
                .get_or_create(&[("result", result)]);
        }
        for event in audit::Kind::ALL {
            for outcome in audit::Outcome::ALL {
                let _ = telemetry
                    .audit_events
                    .get_or_create(&[("event", event.as_str()), ("outcome", outcome.as_str())]);
            }
        }
        for reason in EtcdAuthReason::ALL {
            for outcome in EtcdAuthOutcome::ALL {
                let _ = telemetry
                    .authentications
                    .get_or_create(&[("reason", reason.as_str()), ("outcome", outcome.as_str())]);
            }
        }
        for result in ProbeResult::ALL {
            let _ = telemetry
                .auth_probes
                .get_or_create(&[("result", result.label())]);
        }
        for rpc in EtcdRpc::ALL {
            for outcome in EtcdOutcome::ALL {
                let _ = telemetry
                    .etcd_requests
                    .get_or_create(&[("rpc", rpc.as_str()), ("outcome", outcome.as_str())]);
            }
            let _ = telemetry
                .etcd_durations
                .get_or_create(&[("rpc", rpc.as_str())]);
        }
        for outcome in ClaimOutcome::ALL {
            let _ = telemetry
                .claims
                .get_or_create(&[("outcome", outcome.label())]);
        }
        for outcome in RenewalOutcome::ALL {
            let _ = telemetry
                .renewals
                .get_or_create(&[("outcome", outcome.label())]);
        }
        telemetry
    }

    /// Registers the families in `registry`, with the lease gauge read from
    /// `node` at each scrape.
    pub(crate) fn register(&self, registry: &mut Registry, node: WeakClusterNode) {
        registry.register(
            "knotrel_cluster_etcd_requests",
            "Requests this node sent to etcd's gateway, by call (rpc) and outcome: success (etcd answered), error (etcd answered with an error), not_sent (no connection), no_answer (no complete answer in time); each attempt of a read sent again to another member counts",
            self.etcd_requests.clone(),
        );
        registry.register(
            "knotrel_cluster_etcd_request_duration_seconds",
            "Time from sending a request to etcd (waiting for a connection included) to its complete answer or failure, by call (rpc), for each attempt of a read sent again; for watch, to the answer's head",
            self.etcd_durations.clone(),
        );
        registry.register(
            "knotrel_cluster_claim_duration_seconds",
            "Time of each control-plane claim of a graph by this node (at startup, creation, adoption and the end of a move), by outcome: success, conflict (refused), error (unreachable or outcome unknown)",
            self.claims.clone(),
        );
        registry.register(
            "knotrel_cluster_lease_renewal_duration_seconds",
            "Time of each renewal of this node's lease, by outcome: success, lost (the lease had expired), error (etcd unreachable)",
            self.renewals.clone(),
        );
        registry.register(
            "knotrel_cluster_lease_losses",
            "Times this node found its lease expired and dropped every claim; it then joins again with a new lease",
            self.lease_losses.clone(),
        );
        registry.register(
            "knotrel_cluster_lost_acknowledged_writes",
            "Writes that this node had, that may have been acknowledged, and that are not in the graph since another node was promoted with data loss accepted, or at level leader; kept apart, never replayed",
            self.lost_writes.clone(),
        );
        registry.register(
            "knotrel_cluster_audit_events",
            "Control-plane audit events this node wrote on the knotrel::audit::cluster log target, by event and outcome (applied, refused, lost)",
            self.audit_events.clone(),
        );
        registry.register(
            "knotrel_cluster_etcd_authentications",
            "Tokens this node asked etcd for, by reason (initial, refresh, stale_token: etcd refused the token and the request was retried) and outcome (success, refused, not_enabled, failure); only with etcd authentication",
            self.authentications.clone(),
        );
        registry.register(
            "knotrel_cluster_etcd_auth_probes",
            "etcd authentication probes this node ran, by result: enabled, migrating, rolled_back, disabled (unexpected: the node fences), refused (bad user name or password), no_answer; only with etcd authentication",
            self.auth_probes.clone(),
        );
        registry.register(
            "knotrel_cluster_internal_tls_refusals",
            "Internal connections or requests refused by internal mutual TLS, by side (listener: this node refused a client; client: this node refused a listener or its URL) and reason (no_certificate, invalid_certificate, not_registered, wrong_host, wildcard, other_node, contested_host, handshake, mixed_settings); only with KNOTREL_CLUSTER_INTERNAL_TLS=mutual, except mixed_settings",
            self.internal_tls_refusals.clone(),
        );
        registry.register(
            "knotrel_cluster_internal_tls_reloads",
            "Reloads of the internal TLS files that found them changed, by result: success (the new material applies to new connections) or failure (the previous material stays); only with KNOTREL_CLUSTER_INTERNAL_TLS=mutual",
            self.internal_tls_reloads.clone(),
        );
        registry.register(
            "knotrel_cluster_placements",
            "Decisions of this node on where a persisted graph goes, by operation (create: a creation it received; drain: a graph it moves away) and outcome: local, remote, no_room (no node has room), tenant_quota (only the tenant's quota is in the way), fallback (every node tried refused the reservation), error (the control plane failed)",
            self.placements.clone(),
        );
        registry.register(
            "knotrel_cluster_reservation_refusals",
            "Reservations on another node that the control plane refused to this node, by reason: capacity (no room left there), changed (it registered again meanwhile), not_registered, draining",
            self.reservation_refusals.clone(),
        );
        registry.register(
            "knotrel_cluster_moves",
            "Move requests to this node that ended, by outcome: completed (the graph is here), refused (it could not start), aborted, copy_failed, error (the control plane failed); except when completed, the graph stayed with its owner",
            self.moves.clone(),
        );
        registry.register_collector(Box::new(LeaseCollector { node: node.clone() }));
        registry.register_collector(Box::new(CapacityCollector {
            node,
            reservations: Arc::clone(&self.reservations),
        }));
    }

    /// Counts one placement.
    pub(crate) fn placement(&self, operation: Placing, outcome: Placed) {
        self.placements
            .get_or_create(&[
                ("operation", operation.label()),
                ("outcome", outcome.label()),
            ])
            .inc();
    }

    /// Counts a creation or a move request that failed with `error`, if
    /// that refused its reservation.
    pub(crate) fn reservation_refused(&self, error: &ControlPlaneError) {
        if let Some(reason) = reservation_refusal(error) {
            self.reservation_refusals
                .get_or_create(&[("reason", reason)])
                .inc();
        }
    }

    /// Counts one ended move request.
    pub(crate) fn move_ended(&self, outcome: MoveOutcome) {
        self.moves
            .get_or_create(&[("outcome", outcome.label())])
            .inc();
    }

    /// The placements counted for `operation` with `outcome`.
    #[cfg(test)]
    pub(crate) fn placements(&self, operation: Placing, outcome: Placed) -> u64 {
        self.placements
            .get_or_create(&[
                ("operation", operation.label()),
                ("outcome", outcome.label()),
            ])
            .get()
    }

    /// The reservation refusals counted for `reason`.
    #[cfg(test)]
    pub(crate) fn reservation_refusals(&self, reason: &'static str) -> u64 {
        assert!(RESERVATION_REFUSALS.contains(&reason));
        self.reservation_refusals
            .get_or_create(&[("reason", reason)])
            .get()
    }

    /// The ended moves counted, in the order of [`MoveOutcome::ALL`].
    #[cfg(test)]
    pub(crate) fn moves(&self) -> [u64; 5] {
        MoveOutcome::ALL.map(|outcome| {
            self.moves
                .get_or_create(&[("outcome", outcome.label())])
                .get()
        })
    }

    /// Records the reservations as read now, or that they cannot be read.
    pub(crate) fn reservations_read(&self, held: Option<Held>) {
        *self.reservations.lock() = held;
    }

    /// The audit events counted for `event` with `outcome`.
    #[cfg(test)]
    pub(crate) fn audit_events(&self, event: audit::Kind, outcome: audit::Outcome) -> u64 {
        self.audit_events
            .get_or_create(&[("event", event.as_str()), ("outcome", outcome.as_str())])
            .get()
    }

    /// Counts one internal TLS refusal by `side` for `reason`.
    pub(crate) fn internal_tls_refusal(&self, side: TlsSide, reason: crate::internal::Refusal) {
        self.internal_tls_refusals
            .get_or_create(&[("side", side.label()), ("reason", reason.label())])
            .inc();
    }

    /// Counts one reload of changed internal TLS files.
    pub(crate) fn internal_tls_reload(&self, applied: bool) {
        let result = if applied { "success" } else { "failure" };
        self.internal_tls_reloads
            .get_or_create(&[("result", result)])
            .inc();
    }

    /// The reloads counted: (applied, failed).
    #[cfg(test)]
    pub(crate) fn internal_tls_reloads(&self) -> (u64, u64) {
        let count = |result| {
            self.internal_tls_reloads
                .get_or_create(&[("result", result)])
                .get()
        };
        (count("success"), count("failure"))
    }

    /// The refusals counted by `side` for `reason`.
    #[cfg(test)]
    pub(crate) fn internal_tls_refusals(
        &self,
        side: TlsSide,
        reason: crate::internal::Refusal,
    ) -> u64 {
        self.internal_tls_refusals
            .get_or_create(&[("side", side.label()), ("reason", reason.label())])
            .get()
    }

    /// Records a claim of `elapsed` that ended with `outcome`.
    pub(crate) fn claim(&self, outcome: ClaimOutcome, elapsed: Duration) {
        self.claims
            .get_or_create(&[("outcome", outcome.label())])
            .observe(elapsed.as_secs_f64());
    }

    /// Records a lease renewal of `elapsed` that ended with `outcome`.
    pub(crate) fn renewal(&self, outcome: RenewalOutcome, elapsed: Duration) {
        self.renewals
            .get_or_create(&[("outcome", outcome.label())])
            .observe(elapsed.as_secs_f64());
    }

    /// Counts one audit event.
    pub(crate) fn audit_event(&self, event: audit::Kind, outcome: audit::Outcome) {
        self.audit_events
            .get_or_create(&[("event", event.as_str()), ("outcome", outcome.as_str())])
            .inc();
    }

    /// Counts `writes` that this node had, that may have been acknowledged,
    /// and that the graph's leader does not have.
    pub(crate) fn lost_writes(&self, writes: u64) {
        self.lost_writes.inc_by(writes);
    }

    /// The writes counted by [`Self::lost_writes`].
    #[cfg(test)]
    pub(crate) fn writes_lost(&self) -> u64 {
        self.lost_writes.get()
    }

    /// Counts one authentication probe.
    pub(crate) fn auth_probe(&self, result: ProbeResult) {
        self.auth_probes
            .get_or_create(&[("result", result.label())])
            .inc();
    }

    /// Counts one lease loss.
    pub(crate) fn lease_lost(&self) {
        self.lease_losses.inc();
    }
}

impl EtcdObserver for ClusterTelemetry {
    fn request(&self, rpc: EtcdRpc, outcome: EtcdOutcome, elapsed: Duration) {
        self.etcd_requests
            .get_or_create(&[("rpc", rpc.as_str()), ("outcome", outcome.as_str())])
            .inc();
        self.etcd_durations
            .get_or_create(&[("rpc", rpc.as_str())])
            .observe(elapsed.as_secs_f64());
    }

    fn authentication(&self, reason: EtcdAuthReason, outcome: EtcdAuthOutcome) {
        self.authentications
            .get_or_create(&[("reason", reason.as_str()), ("outcome", outcome.as_str())])
            .inc();
    }
}

/// Reads `knotrel_cluster_lease_valid`, `knotrel_cluster_etcd_auth_fenced`,
/// `knotrel_cluster_excluded` and, on etcd once the layout is selected,
/// `knotrel_cluster_control_plane_layout` and the layout-2 node limit and
/// margin from the node at scrape time: a few atomics, no control-plane
/// call.
#[derive(Debug)]
struct LeaseCollector {
    node: WeakClusterNode,
}

impl Collector for LeaseCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), std::fmt::Error> {
        let node = self.node.upgrade();
        let valid = node
            .as_ref()
            .is_some_and(super::ClusterNode::has_valid_lease);
        let fenced = node.as_ref().is_some_and(super::ClusterNode::auth_fenced);
        let gauge = encoder.encode_descriptor(
            "knotrel_cluster_lease_valid",
            "1 while this node holds a lease whose local deadline has not passed, so it may serve the graphs it claims; 0 before it joins, after a loss, and while renewals fail past the deadline",
            None,
            MetricType::Gauge,
        )?;
        ConstGauge::new(i64::from(valid)).encode(gauge)?;
        let gauge = encoder.encode_descriptor(
            "knotrel_cluster_etcd_auth_fenced",
            "1 while this node stopped serving and writing because etcd authentication was turned off without a rollback record; 0 otherwise",
            None,
            MetricType::Gauge,
        )?;
        ConstGauge::new(i64::from(fenced)).encode(gauge)?;
        let excluded = node.as_ref().is_some_and(super::ClusterNode::excluded);
        let gauge = encoder.encode_descriptor(
            "knotrel_cluster_excluded",
            "1 once the operator excluded this node from control-plane layout 2 (its etcd write role was revoked): it stopped serving and writing until it is restarted; 0 otherwise",
            None,
            MetricType::Gauge,
        )?;
        ConstGauge::new(i64::from(excluded)).encode(gauge)?;
        // The layout families exist only for a node on etcd, once it
        // selected its layout.
        let Some(state) = node
            .as_ref()
            .and_then(super::ClusterNode::layout_plane)
            .map(|layout| std::sync::Arc::clone(layout.state()))
        else {
            return Ok(());
        };
        let version = state.version();
        if version == 0 {
            return Ok(());
        }
        let gauge = encoder.encode_descriptor(
            "knotrel_cluster_control_plane_layout",
            "The control-plane layout this node runs on etcd: 1 (shared keys) or 2 (per-node write isolation)",
            None,
            MetricType::Gauge,
        )?;
        ConstGauge::new(i64::try_from(version).unwrap_or(i64::MAX)).encode(gauge)?;
        let Some((limit, margin)) = state.margin() else {
            return Ok(());
        };
        let gauge = encoder.encode_descriptor(
            "knotrel_cluster_layout2_node_limit",
            "On layout 2, the most nodes the control plane admits with KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS (41 at etcd's default of 128)",
            None,
            MetricType::Gauge,
        )?;
        ConstGauge::new(i64::try_from(limit).unwrap_or(i64::MAX)).encode(gauge)?;
        let gauge = encoder.encode_descriptor(
            "knotrel_cluster_layout2_node_margin",
            "On layout 2, how many more nodes the operator can provision under that limit, as this node last read the node list; the node warns from 80 % of the limit",
            None,
            MetricType::Gauge,
        )?;
        ConstGauge::new(i64::try_from(margin).unwrap_or(i64::MAX)).encode(gauge)
    }
}

/// Reads the node's graph slots from its local catalog at scrape time, and
/// reports its reservations as last read ([`super::reservations`]): no
/// control-plane call.
#[derive(Debug)]
struct CapacityCollector {
    node: WeakClusterNode,
    reservations: Arc<Mutex<Option<Held>>>,
}

impl CapacityCollector {
    /// The graphs that this node leads with replicas, and the replicas that
    /// it holds.
    fn encode_replicas(&self, encoder: &mut DescriptorEncoder) -> Result<(), std::fmt::Error> {
        let signed = |value: u64| i64::try_from(value).unwrap_or(i64::MAX);
        let node = self.node.upgrade();
        let node = node.as_ref();
        let led = node.map(|node| node.leading().counts()).unwrap_or_default();
        let (applied, stored) = node
            .map(|node| node.held_replicas().counts())
            .unwrap_or_default();
        for (name, help, label, values) in [
            (
                "knotrel_cluster_replicated_graphs",
                "Graphs with replicas that this node leads, by whether it accepts their writes now: too few nodes in sync, or replicas too far behind, make it refuse them",
                "writes",
                [("accepted", led.accepting), ("refused", led.refusing)],
            ),
            (
                "knotrel_cluster_graph_replicas",
                "Replicas on other nodes of the graphs that this node leads, by state: in_sync, or behind (copying the graph, catching up or lost)",
                "state",
                [("in_sync", led.in_sync), ("behind", led.behind)],
            ),
            (
                "knotrel_cluster_held_replicas",
                "Replicas that this node keeps of graphs led by other nodes, by state: applied (the graph is in memory) or stored (only its log is kept, for want of memory)",
                "state",
                [("applied", applied), ("stored", stored)],
            ),
        ] {
            let mut gauge = encoder.encode_descriptor(name, help, None, MetricType::Gauge)?;
            for (value, count) in values {
                ConstGauge::new(signed(count)).encode(gauge.encode_family(&[(label, value)])?)?;
            }
        }
        for (name, help, value) in [
            (
                "knotrel_cluster_replica_lag_records",
                "Most records that a replica of a graph that this node leads lacks, as the replicas last confirmed; a replica not heard of since this node leads does not count",
                led.furthest.records,
            ),
            (
                "knotrel_cluster_blocked_commits",
                "Graphs that this node leads with a write that is in its log and waits for its commit, with too few nodes in sync",
                led.blocked,
            ),
        ] {
            let gauge = encoder.encode_descriptor(name, help, None, MetricType::Gauge)?;
            ConstGauge::new(signed(value)).encode(gauge)?;
        }
        let gauge = encoder.encode_descriptor(
            "knotrel_cluster_replica_lag_seconds",
            "Longest time since a replica that lacks records of a graph that this node leads last had all of them, or since this node leads; 0 when none lacks any",
            None,
            MetricType::Gauge,
        )?;
        ConstGauge::new(led.furthest.time.as_secs_f64()).encode(gauge)
    }
}

impl Collector for CapacityCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), std::fmt::Error> {
        let signed = |value: u64| i64::try_from(value).unwrap_or(i64::MAX);
        let slots = self.node.upgrade().map(|node| node.slots());
        let slots = slots.unwrap_or_default();
        let mut gauge = encoder.encode_descriptor(
            "knotrel_cluster_graph_slots",
            "Slots for persisted graphs of this node (KNOTREL_MAX_GRAPHS), by state: graphs (its own graphs), quarantined and foreign (copies it keeps without serving them), free",
            None,
            MetricType::Gauge,
        )?;
        for (state, count) in [
            ("graphs", slots.graphs),
            ("quarantined", slots.quarantined),
            ("foreign", slots.foreign),
            ("free", slots.free),
        ] {
            ConstGauge::new(signed(count)).encode(gauge.encode_family(&[("state", state)])?)?;
        }
        self.encode_replicas(&mut encoder)?;
        let Some(held) = *self.reservations.lock() else {
            return Ok(());
        };
        for (name, help, value) in [
            (
                "knotrel_cluster_reservations",
                "Reservations of room on this node, for graphs being created on it by other nodes or moving to it, as last read from the control plane (every 5 s)",
                held.count,
            ),
            (
                "knotrel_cluster_reserved_bytes",
                "Accounted bytes those reservations hold; a move reserves none",
                held.bytes,
            ),
            (
                "knotrel_cluster_oldest_reservation_age_seconds",
                "Age of the oldest of those reservations, by the wall clocks of this node and of the node that made it; 0 without one",
                super::reservations::oldest_age_seconds(&held),
            ),
        ] {
            let gauge = encoder.encode_descriptor(name, help, None, MetricType::Gauge)?;
            ConstGauge::new(signed(value)).encode(gauge)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_refusals_by_the_reserved_node_are_reservation_refusals() {
        let refusals = [
            Conflict::CapacityExceeded { reservations: 1 },
            Conflict::RevisionMismatch { current: None },
            Conflict::NodeNotRegistered,
            Conflict::NodeDraining,
        ];
        let reasons = refusals
            .map(|conflict| reservation_refusal(&ControlPlaneError::Conflict(conflict)).unwrap());
        assert_eq!(reasons, RESERVATION_REFUSALS);
        for other in [
            ControlPlaneError::Conflict(Conflict::CreationWindowFull),
            ControlPlaneError::Unavailable("down".into()),
        ] {
            assert_eq!(reservation_refusal(&other), None);
        }
    }

    #[test]
    fn claim_outcomes_follow_the_answer() {
        let conflict = ControlPlaneError::Conflict(Conflict::ClaimNotHeld);
        let down = ControlPlaneError::OutcomeUnknown("lost".into());
        assert_eq!(ClaimOutcome::granted(&Ok(true)), ClaimOutcome::Success);
        assert_eq!(ClaimOutcome::granted(&Ok(false)), ClaimOutcome::Conflict);
        assert_eq!(
            ClaimOutcome::granted(&Err(&conflict)),
            ClaimOutcome::Conflict
        );
        assert_eq!(ClaimOutcome::granted(&Err(&down)), ClaimOutcome::Error);
        assert_eq!(ClaimOutcome::of(&Ok::<(), _>(())), ClaimOutcome::Success);
        assert_eq!(ClaimOutcome::of::<()>(&Err(down)), ClaimOutcome::Error);
    }
}
