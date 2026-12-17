//! Metrics of cluster mode (#405): etcd requests, claims, lease renewals
//! and lease losses.
//!
//! One [`ClusterTelemetry`] lives in each [`super::ControlPlaneLink`], so
//! it exists before the etcd client sends its first request; the router's
//! [`crate::metrics::Metrics`] registers it when metrics are enabled. Every
//! label takes its values from a closed set fixed at compile time, and no
//! series carries a graph, tenant or node identifier
//! ([ADR 0015](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0015-graph-runtime-and-registry.md)).
//! Every series is created at startup, so dashboards see zeros before the
//! first event. Semantics are specified in `docs/observability-contract.md`.

use knotrel_cluster::{ControlPlaneError, EtcdObserver, EtcdOutcome, EtcdRpc};
use prometheus_client::{
    collector::Collector,
    encoding::{DescriptorEncoder, EncodeMetric},
    metrics::{
        MetricType, counter::Counter, family::Family, gauge::ConstGauge, histogram::Histogram,
    },
    registry::Registry,
};
use std::time::Duration;

use super::WeakClusterNode;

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

/// The cluster metric families of one process; cheap to clone (the
/// families share their series).
#[derive(Clone, Debug)]
pub(crate) struct ClusterTelemetry {
    etcd_requests: Family<Labels2, Counter>,
    etcd_durations: HistogramFamily<Labels1>,
    claims: HistogramFamily<Labels1>,
    renewals: HistogramFamily<Labels1>,
    lease_losses: Counter,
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
        };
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
            "Requests this node sent to etcd's gateway, by call (rpc) and outcome: success (etcd answered), error (etcd answered with an error), not_sent (no connection), no_answer (no complete answer within the request timeout)",
            self.etcd_requests.clone(),
        );
        registry.register(
            "knotrel_cluster_etcd_request_duration_seconds",
            "Time from sending a request to etcd (waiting for a connection included) to its complete answer or failure, by call (rpc); for watch, to the answer's head",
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
        registry.register_collector(Box::new(LeaseCollector { node }));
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
}

/// Reads `knotrel_cluster_lease_valid` from the node at scrape time.
#[derive(Debug)]
struct LeaseCollector {
    node: WeakClusterNode,
}

impl Collector for LeaseCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), std::fmt::Error> {
        let valid = self
            .node
            .upgrade()
            .is_some_and(|node| node.has_valid_lease());
        let gauge = encoder.encode_descriptor(
            "knotrel_cluster_lease_valid",
            "1 while this node holds a lease whose local deadline has not passed, so it may serve the graphs it claims; 0 before it joins, after a loss, and while renewals fail past the deadline",
            None,
            MetricType::Gauge,
        )?;
        ConstGauge::new(i64::from(valid)).encode(gauge)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use knotrel_cluster::Conflict;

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
