//! Control-plane audit events ([ADR 0035] decision 4).
//!
//! In cluster mode every node writes one structured log event on the
//! [`TARGET`] log target, at level INFO, for each control-plane transition
//! it performs or refuses: registration, lease loss and revocation, claims,
//! creations and deletions, the steps of a planned move, drains,
//! adoptions, a replica that joins or leaves an in-sync set, writes refused
//! because the replicas lag, promotions, what the etcd authentication probe finds, and requests the
//! internal listener refuses because the client's certificate does not
//! identify the node they need (internal mutual TLS, ADR 0034). The actor is
//! the node's etcd identity (its node identifier). This is independent of
//! `KNOTREL_AUDIT`, which records client requests by gateway subject, and of
//! `KNOTREL_AUTH`.
//!
//! Fields: `event` (snake_case), `node`, and when known `graph`, `epoch`
//! and `revision` (the etcd revision of the transaction), then `outcome`
//! (`applied`, `refused`, or `lost` when the answer was lost and the
//! transition may or may not have been applied) and `reason`.
//!
//! The events record what an honest node does: a compromised node can
//! omit, falsify or invent its own. They are log output, not a
//! tamper-evident store.
//!
//! [ADR 0035]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md

use knotrel_cluster::{ClusterNodeId, ControlPlaneError, Epoch, Revision};

use super::ClusterNode;
use super::telemetry::ClusterTelemetry;

/// The log target of control-plane audit events.
pub(crate) const TARGET: &str = "knotrel::audit::cluster";

/// The name of an audit event: a closed set, so it also labels
/// `knotrel_cluster_audit_events_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Register,
    LeaseLost,
    LeaseRevoked,
    Claim,
    Release,
    CreatePlace,
    Create,
    DeleteStart,
    Delete,
    MoveRequest,
    MoveStart,
    MoveTakeover,
    MoveCommit,
    MoveAbort,
    Drain,
    DrainEnd,
    Adoption,
    CopyRelease,
    EtcdAuthEnabled,
    EtcdAuthDisabled,
    EtcdAuthRollbackRecord,
    EtcdAuthRefused,
    InternalPeerRefused,
    Excluded,
    ReplicaJoin,
    ReplicaLeave,
    ReplicationLag,
    ReplicationLagEnd,
    ReplicationEnable,
    ReplicationChange,
    ReplicationDisable,
    PromotionRequest,
    Promotion,
    LostAcknowledgedWrite,
}

impl Kind {
    /// Every event name.
    pub(crate) const ALL: [Self; 34] = [
        Self::Register,
        Self::LeaseLost,
        Self::LeaseRevoked,
        Self::Claim,
        Self::Release,
        Self::CreatePlace,
        Self::Create,
        Self::DeleteStart,
        Self::Delete,
        Self::MoveRequest,
        Self::MoveStart,
        Self::MoveTakeover,
        Self::MoveCommit,
        Self::MoveAbort,
        Self::Drain,
        Self::DrainEnd,
        Self::Adoption,
        Self::CopyRelease,
        Self::EtcdAuthEnabled,
        Self::EtcdAuthDisabled,
        Self::EtcdAuthRollbackRecord,
        Self::EtcdAuthRefused,
        Self::InternalPeerRefused,
        Self::Excluded,
        Self::ReplicaJoin,
        Self::ReplicaLeave,
        Self::ReplicationLag,
        Self::ReplicationLagEnd,
        Self::ReplicationEnable,
        Self::ReplicationChange,
        Self::ReplicationDisable,
        Self::PromotionRequest,
        Self::Promotion,
        Self::LostAcknowledgedWrite,
    ];

    /// The `event` field and label value.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Register => "register",
            Self::LeaseLost => "lease_lost",
            Self::LeaseRevoked => "lease_revoked",
            Self::Claim => "claim",
            Self::Release => "release",
            Self::CreatePlace => "create_place",
            Self::Create => "create",
            Self::DeleteStart => "delete_start",
            Self::Delete => "delete",
            Self::MoveRequest => "move_request",
            Self::MoveStart => "move_start",
            Self::MoveTakeover => "move_takeover",
            Self::MoveCommit => "move_commit",
            Self::MoveAbort => "move_abort",
            Self::Drain => "drain",
            Self::DrainEnd => "drain_end",
            Self::Adoption => "adoption",
            Self::CopyRelease => "copy_release",
            Self::EtcdAuthEnabled => "etcd_auth_enabled",
            Self::EtcdAuthDisabled => "etcd_auth_disabled",
            Self::EtcdAuthRollbackRecord => "etcd_auth_rollback_record",
            Self::EtcdAuthRefused => "etcd_auth_refused",
            Self::InternalPeerRefused => "internal_peer_refused",
            Self::Excluded => "excluded",
            Self::ReplicaJoin => "replica_join",
            Self::ReplicaLeave => "replica_leave",
            Self::ReplicationLag => "replication_lag",
            Self::ReplicationLagEnd => "replication_lag_end",
            Self::ReplicationEnable => "replication_enable",
            Self::ReplicationChange => "replication_change",
            Self::ReplicationDisable => "replication_disable",
            Self::PromotionRequest => "promotion_request",
            Self::Promotion => "promotion",
            Self::LostAcknowledgedWrite => "lost_acknowledged_write",
        }
    }
}

/// How an audit event ended: the `outcome` field and label value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// The transition was applied.
    Applied,
    /// The transition was refused, and changed nothing.
    Refused,
    /// The outcome is lost, or the node lost what it held.
    Lost,
}

impl Outcome {
    /// Every outcome.
    pub(crate) const ALL: [Self; 3] = [Self::Applied, Self::Refused, Self::Lost];

    /// The `outcome` field and label value.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Applied => "applied",
            Self::Refused => "refused",
            Self::Lost => "lost",
        }
    }
}

/// One audit event, written by [`Event::applied`], [`Event::refused`],
/// [`Event::lost`] or [`Event::failed`].
#[derive(Debug)]
#[must_use = "an audit event is written by applied, refused, lost or failed"]
pub(crate) struct Event<'a> {
    event: Kind,
    node: &'a ClusterNodeId,
    /// Counts the event once written; none in this module's own tests.
    telemetry: Option<&'a ClusterTelemetry>,
    graph: Option<String>,
    epoch: Option<u64>,
    revision: Option<u64>,
}

impl<'a> Event<'a> {
    /// An event `event` by `cluster`, counted in its metrics once written.
    pub(crate) fn new(event: Kind, cluster: &'a ClusterNode) -> Self {
        Self {
            telemetry: Some(cluster.telemetry()),
            ..Self::by(event, cluster.node_id())
        }
    }

    /// An event `event` by `node`, counted nowhere.
    fn by(event: Kind, node: &'a ClusterNodeId) -> Self {
        Self {
            event,
            node,
            telemetry: None,
            graph: None,
            epoch: None,
            revision: None,
        }
    }

    /// The graph the transition concerns.
    pub(crate) fn graph(mut self, graph: impl std::fmt::Display) -> Self {
        self.graph = Some(graph.to_string());
        self
    }

    /// The ownership epoch of the transition.
    pub(crate) fn epoch(mut self, epoch: Epoch) -> Self {
        self.epoch = Some(epoch.get());
        self
    }

    /// The etcd revision of the transaction.
    pub(crate) fn revision(mut self, revision: Revision) -> Self {
        self.revision = Some(revision.get());
        self
    }

    /// Writes the event: the transition was applied.
    pub(crate) fn applied(self, reason: &str) {
        self.write(Outcome::Applied, reason);
    }

    /// Writes the event: the transition was refused, and changed nothing.
    pub(crate) fn refused(self, reason: &str) {
        self.write(Outcome::Refused, reason);
    }

    /// Writes the event: the transition's outcome is lost, or the node lost
    /// what it held (a lease).
    pub(crate) fn lost(self, reason: &str) {
        self.write(Outcome::Lost, reason);
    }

    /// Writes the event for a transition that failed with `error`: `lost`
    /// when it may have been applied, `refused` otherwise.
    pub(crate) fn failed(self, error: &ControlPlaneError) {
        let reason = error.to_string();
        if error.may_have_applied() {
            self.lost(&reason);
        } else {
            self.refused(&reason);
        }
    }

    fn write(self, outcome: Outcome, reason: &str) {
        if let Some(telemetry) = self.telemetry {
            telemetry.audit_event(self.event, outcome);
        }
        let outcome = outcome.as_str();
        tracing::info!(
            target: TARGET,
            event = self.event.as_str(),
            node = %self.node,
            graph = self.graph,
            epoch = self.epoch,
            revision = self.revision,
            outcome,
            reason,
            "cluster audit event"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    /// Captured log output.
    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn events_carry_the_node_the_outcome_and_what_is_known() {
        let captured = Captured::default();
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(move || writer.clone())
            .finish();
        let node = ClusterNodeId::new("n1").unwrap();
        tracing::subscriber::with_default(subscriber, || {
            Event::by(Kind::Claim, &node)
                .graph("g_1")
                .epoch(Epoch::new(3))
                .revision(Revision::new(42))
                .applied("claimed");
            Event::by(Kind::Register, &node).refused("no lease");
            Event::by(Kind::LeaseLost, &node).lost("expired");
            Event::by(Kind::Claim, &node)
                .failed(&ControlPlaneError::OutcomeUnknown("timeout".into()));
            Event::by(Kind::Claim, &node).failed(&ControlPlaneError::Unavailable("down".into()));
        });
        let text = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        let events: Vec<serde_json::Value> = text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(events.len(), 5);
        assert!(events.iter().all(|event| event["target"] == TARGET));
        let first = &events[0]["fields"];
        assert_eq!(first["event"], "claim");
        assert_eq!(first["node"], "n1");
        assert_eq!(first["graph"], "g_1");
        assert_eq!(first["epoch"], 3);
        assert_eq!(first["revision"], 42);
        assert_eq!(first["outcome"], "applied");
        assert!(events[1]["fields"].get("graph").is_none());
        let outcomes: Vec<&str> = events
            .iter()
            .map(|event| event["fields"]["outcome"].as_str().unwrap())
            .collect();
        assert_eq!(outcomes, ["applied", "refused", "lost", "lost", "refused"]);
        std::io::Write::flush(&mut captured.clone()).unwrap();
    }

    #[test]
    fn event_names_are_distinct_snake_case() {
        let names: std::collections::BTreeSet<_> = Kind::ALL.iter().map(|k| k.as_str()).collect();
        assert_eq!(names.len(), Kind::ALL.len());
        assert!(
            names
                .iter()
                .all(|name| name.chars().all(|c| c.is_ascii_lowercase() || c == '_'))
        );
    }
}
