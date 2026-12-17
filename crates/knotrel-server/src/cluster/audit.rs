//! Control-plane audit events ([ADR 0035] decision 4).
//!
//! In cluster mode every node writes one structured log event on the
//! [`TARGET`] log target, at level INFO, for each control-plane transition
//! it performs or refuses: registration, lease loss and revocation, claims,
//! creations and deletions, the steps of a planned move, drains,
//! adoptions, and what the etcd authentication probe finds. The actor is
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

/// The log target of control-plane audit events.
pub(crate) const TARGET: &str = "knotrel::audit::cluster";

/// One audit event, written by [`Event::applied`], [`Event::refused`],
/// [`Event::lost`] or [`Event::failed`].
#[derive(Debug)]
#[must_use = "an audit event is written by applied, refused, lost or failed"]
pub(crate) struct Event<'a> {
    event: &'static str,
    node: &'a ClusterNodeId,
    graph: Option<String>,
    epoch: Option<u64>,
    revision: Option<u64>,
}

impl<'a> Event<'a> {
    /// An event named `event` by `node`.
    pub(crate) fn new(event: &'static str, node: &'a ClusterNodeId) -> Self {
        Self {
            event,
            node,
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
        self.write("applied", reason);
    }

    /// Writes the event: the transition was refused, and changed nothing.
    pub(crate) fn refused(self, reason: &str) {
        self.write("refused", reason);
    }

    /// Writes the event: the transition's outcome is lost, or the node lost
    /// what it held (a lease).
    pub(crate) fn lost(self, reason: &str) {
        self.write("lost", reason);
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

    fn write(self, outcome: &str, reason: &str) {
        tracing::info!(
            target: TARGET,
            event = self.event,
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
            Event::new("claim", &node)
                .graph("g_1")
                .epoch(Epoch::new(3))
                .revision(Revision::new(42))
                .applied("claimed");
            Event::new("register", &node).refused("no lease");
            Event::new("lease_lost", &node).lost("expired");
            Event::new("claim", &node).failed(&ControlPlaneError::OutcomeUnknown("timeout".into()));
            Event::new("claim", &node).failed(&ControlPlaneError::Unavailable("down".into()));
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
}
