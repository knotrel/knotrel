//! Whether this node serves its graphs (cluster readiness, #404).
//!
//! `GET /ready/cluster` answers 200 only when the node is ready as `/ready`
//! reports it and none of the [`Cause`]s below holds:
//!
//! - [`Cause::NoLease`]: the node holds no valid node lease, so it serves no
//!   graph ([ADR 0026] decision 4): before its first join, after its lease
//!   expired, and once it left the cluster;
//! - [`Cause::EtcdUnreachable`]: the last lease step (join or renewal) could
//!   not reach etcd ([ADR 0025]). The node may still serve until its lease
//!   deadline passes, but it cannot renew, claim, or locate other owners;
//! - [`Cause::Claiming`]: the node has not finished, since it started,
//!   resolving its moves and claiming its graphs again
//!   ([`crate::migration::recovery`], [ADR 0026] decision 5, [ADR 0031]);
//! - [`Cause::CutoverStuck`]: a move from this node is in a write cutover
//!   that outlasted its bound, or whose outcome is unknown ([ADR 0028]);
//! - [`Cause::Excluded`]: on control-plane layout 2, the operator excluded
//!   this node (its etcd write role was revoked, [ADR 0037] decision 9): it
//!   serves nothing and never joins again until it is restarted after being
//!   admitted again;
//! - [`Cause::InternalListener`]: the internal listener is not open: no node
//!   can copy a graph from this one, and no replica can follow a graph that it
//!   owns ([`crate::migration::listener`]).
//!
//! The causes are a closed list today, but readers must treat any other
//! value as not ready: later causes (such as the fail-closed path of
//! ADR 0035) are added to it. No cause carries a graph or tenant
//! identifier ([ADR 0015]).
//!
//! # Cost
//!
//! Reading the causes takes the lease mutex, three atomics, and the write
//! gates' mutex, whose map holds only graphs with writes in flight or in a
//! cutover: O(those graphs), never O(graphs on the node), and no control
//! plane call. A probe never waits for etcd.
//!
//! [ADR 0015]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0015-graph-runtime-and-registry.md
//! [ADR 0025]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0025-etcd-control-plane.md
//! [ADR 0026]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md
//! [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md
//! [ADR 0031]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0031-owner-loss-and-catalog-cleanup.md
//! [ADR 0037]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0037-per-node-write-isolation.md

use std::sync::atomic::{AtomicBool, Ordering};

use knotrel_cluster::ControlPlaneError;

/// Why a cluster node does not serve its graphs now, in the order
/// `GET /ready/cluster` reports them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Cause {
    /// No valid node lease.
    NoLease,
    /// The last lease step could not reach etcd.
    EtcdUnreachable,
    /// Moves and claims after the start are not settled yet.
    Claiming,
    /// A move's write cutover outlasted its bound or has an unknown outcome.
    CutoverStuck,
    /// The operator excluded this node from control-plane layout 2.
    Excluded,
    /// The internal listener is not open.
    InternalListener,
}

impl Cause {
    /// Every cause, in reporting order.
    #[cfg(test)]
    pub(crate) const ALL: [Self; 6] = [
        Self::NoLease,
        Self::EtcdUnreachable,
        Self::Claiming,
        Self::CutoverStuck,
        Self::Excluded,
        Self::InternalListener,
    ];

    /// The wire value.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::NoLease => "no_lease",
            Self::EtcdUnreachable => "etcd_unreachable",
            Self::Claiming => "claiming",
            Self::CutoverStuck => "cutover_stuck",
            Self::Excluded => "excluded",
            Self::InternalListener => "internal_listener",
        }
    }
}

/// What the node's background tasks report for its readiness; the lease
/// and the write gates are read where they live.
#[derive(Debug)]
pub(crate) struct Signals {
    /// False once a lease step failed to reach etcd, true again after one
    /// that reached it. True before the first step: a node that has not
    /// tried yet reports [`Cause::NoLease`] alone.
    reachable: AtomicBool,
    /// True until the recovery after the start has nothing left
    /// ([`crate::migration::recovery::Recovery::round`]).
    claiming: AtomicBool,
    /// False from the start of the internal listener until it is open. True
    /// in a node that starts none: only tests build one.
    listening: AtomicBool,
}

impl Default for Signals {
    fn default() -> Self {
        Self {
            reachable: AtomicBool::new(true),
            claiming: AtomicBool::new(true),
            listening: AtomicBool::new(true),
        }
    }
}

impl Signals {
    /// Records the outcome of a lease step (join, or renewal and
    /// advertisement): only an error that never got an answer from etcd
    /// marks it unreachable. A refusal, such as a conflict, came from etcd.
    pub(crate) fn lease_step<T>(&self, outcome: &Result<T, ControlPlaneError>) {
        let reached = !matches!(
            outcome,
            Err(ControlPlaneError::Unavailable(_) | ControlPlaneError::OutcomeUnknown(_))
        );
        self.reachable.store(reached, Ordering::Release);
    }

    /// Records that the recovery after the start has nothing left.
    pub(crate) fn claimed(&self) {
        self.claiming.store(false, Ordering::Release);
    }

    /// Records whether the internal listener is open.
    pub(crate) fn listens(&self, open: bool) {
        self.listening.store(open, Ordering::Release);
    }

    /// Whether the internal listener is open.
    pub(crate) fn is_listening(&self) -> bool {
        self.listening.load(Ordering::Acquire)
    }

    /// The causes that hold, given whether the node holds a valid lease,
    /// whether a cutover is stuck and whether the node is excluded, in
    /// reporting order.
    pub(crate) fn causes(
        &self,
        valid_lease: bool,
        cutover_stuck: bool,
        excluded: bool,
    ) -> Vec<Cause> {
        let held = [
            (!valid_lease, Cause::NoLease),
            (
                !self.reachable.load(Ordering::Acquire),
                Cause::EtcdUnreachable,
            ),
            (self.claiming.load(Ordering::Acquire), Cause::Claiming),
            (cutover_stuck, Cause::CutoverStuck),
            (excluded, Cause::Excluded),
            (!self.is_listening(), Cause::InternalListener),
        ];
        held.into_iter()
            .filter_map(|(holds, cause)| holds.then_some(cause))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn causes_keep_their_order_and_wire_values() {
        let signals = Signals::default();
        assert_eq!(
            signals.causes(false, true, false),
            [Cause::NoLease, Cause::Claiming, Cause::CutoverStuck]
        );
        signals.lease_step::<()>(&Err(ControlPlaneError::Unavailable("down".into())));
        signals.listens(false);
        assert_eq!(signals.causes(false, true, true), Cause::ALL);
        assert_eq!(
            Cause::ALL.map(Cause::as_str),
            [
                "no_lease",
                "etcd_unreachable",
                "claiming",
                "cutover_stuck",
                "excluded",
                "internal_listener"
            ]
        );
        for cause in Cause::ALL {
            assert_eq!(
                serde_json::to_value(cause).unwrap(),
                serde_json::Value::from(cause.as_str())
            );
        }
    }

    #[test]
    fn only_an_unanswered_step_marks_etcd_unreachable() {
        let signals = Signals::default();
        signals.lease_step::<()>(&Err(ControlPlaneError::OutcomeUnknown("timeout".into())));
        assert_eq!(
            signals.causes(true, false, false),
            [Cause::EtcdUnreachable, Cause::Claiming]
        );
        signals.lease_step::<()>(&Err(ControlPlaneError::Invalid("refused".into())));
        assert_eq!(signals.causes(true, false, false), [Cause::Claiming]);
        signals.lease_step::<()>(&Err(ControlPlaneError::Unavailable("down".into())));
        signals.lease_step(&Ok(()));
        signals.claimed();
        assert!(signals.causes(true, false, false).is_empty());
    }
}
