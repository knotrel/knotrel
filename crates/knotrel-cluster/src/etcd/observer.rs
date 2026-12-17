//! Observation of the requests an [`EtcdControlPlane`](super::EtcdControlPlane)
//! sends to etcd, for metrics.

use std::fmt;
use std::time::Duration;

/// Receives one call per request sent to etcd's gateway, once its outcome is
/// known ([`EtcdControlPlane::with_observer`](super::EtcdControlPlane::with_observer)).
///
/// One control-plane operation may send several requests: a write reads
/// what its preconditions depend on, then sends a transaction, and starts
/// again when the transaction's comparisons fail. Each request is observed
/// on its own. A transaction whose comparisons failed was answered by etcd,
/// so it is a [`EtcdOutcome::Success`].
///
/// The observer is called on the task that sent the request, after the
/// answer: it must be cheap and must not block.
pub trait EtcdObserver: Send + Sync + fmt::Debug {
    /// `rpc` finished with `outcome` after `elapsed`, measured from the call
    /// (waiting for a free connection included) to the complete answer, or,
    /// for [`EtcdRpc::Watch`], to the answer's head.
    fn request(&self, rpc: EtcdRpc, outcome: EtcdOutcome, elapsed: Duration);
}

/// The etcd gateway call a request made: a closed set, so it can label a
/// metric.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EtcdRpc {
    /// `/v3/kv/range`: a read.
    Range,
    /// `/v3/kv/txn`: a transaction, which reads at one revision or writes.
    Txn,
    /// `/v3/lease/grant`.
    LeaseGrant,
    /// `/v3/lease/keepalive`: a lease renewal.
    LeaseKeepAlive,
    /// `/v3/lease/revoke`.
    LeaseRevoke,
    /// `/v3/lease/timetolive`: whether leases are alive.
    LeaseTimeToLive,
    /// `/v3/watch`: opening a watch.
    Watch,
    /// `/v3/auth/authenticate`: obtaining a token.
    Authenticate,
    /// Any other gateway path.
    Other,
}

impl EtcdRpc {
    /// Every value, in declaration order.
    pub const ALL: [Self; 9] = [
        Self::Range,
        Self::Txn,
        Self::LeaseGrant,
        Self::LeaseKeepAlive,
        Self::LeaseRevoke,
        Self::LeaseTimeToLive,
        Self::Watch,
        Self::Authenticate,
        Self::Other,
    ];

    /// The call of a gateway `path`.
    #[must_use]
    pub fn of_path(path: &str) -> Self {
        match path {
            "/v3/kv/range" => Self::Range,
            "/v3/kv/txn" => Self::Txn,
            "/v3/lease/grant" => Self::LeaseGrant,
            "/v3/lease/keepalive" => Self::LeaseKeepAlive,
            "/v3/lease/revoke" => Self::LeaseRevoke,
            "/v3/lease/timetolive" => Self::LeaseTimeToLive,
            "/v3/watch" => Self::Watch,
            "/v3/auth/authenticate" => Self::Authenticate,
            _ => Self::Other,
        }
    }

    /// A stable lowercase name, such as `lease_keepalive`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Range => "range",
            Self::Txn => "txn",
            Self::LeaseGrant => "lease_grant",
            Self::LeaseKeepAlive => "lease_keepalive",
            Self::LeaseRevoke => "lease_revoke",
            Self::LeaseTimeToLive => "lease_timetolive",
            Self::Watch => "watch",
            Self::Authenticate => "authenticate",
            Self::Other => "other",
        }
    }
}

/// How a request to etcd ended: a closed set, so it can label a metric.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EtcdOutcome {
    /// etcd answered without an error.
    Success,
    /// etcd answered with an error, such as "request timed out", "permission
    /// denied" or "requested lease not found".
    Error,
    /// Nothing was sent: no endpoint accepted a connection, or every
    /// connection stayed busy for the request timeout.
    NotSent,
    /// The request may have been delivered, but no complete answer arrived
    /// within the request timeout, or the answer could not be read.
    NoAnswer,
}

impl EtcdOutcome {
    /// Every value, in declaration order.
    pub const ALL: [Self; 4] = [Self::Success, Self::Error, Self::NotSent, Self::NoAnswer];

    /// A stable lowercase name, such as `no_answer`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Error => "error",
            Self::NotSent => "not_sent",
            Self::NoAnswer => "no_answer",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_map_to_a_closed_set_of_names() {
        for rpc in EtcdRpc::ALL {
            if rpc != EtcdRpc::Other {
                let path = match rpc {
                    EtcdRpc::Range => "/v3/kv/range",
                    EtcdRpc::Txn => "/v3/kv/txn",
                    EtcdRpc::LeaseGrant => "/v3/lease/grant",
                    EtcdRpc::LeaseKeepAlive => "/v3/lease/keepalive",
                    EtcdRpc::LeaseRevoke => "/v3/lease/revoke",
                    EtcdRpc::LeaseTimeToLive => "/v3/lease/timetolive",
                    EtcdRpc::Watch => "/v3/watch",
                    EtcdRpc::Authenticate => "/v3/auth/authenticate",
                    EtcdRpc::Other => unreachable!(),
                };
                assert_eq!(EtcdRpc::of_path(path), rpc);
            }
        }
        assert_eq!(EtcdRpc::of_path("/v3/auth/user/add"), EtcdRpc::Other);
        assert_eq!(EtcdRpc::of_path("/v3/kv/range/x"), EtcdRpc::Other);
        let names: std::collections::HashSet<_> =
            EtcdRpc::ALL.iter().map(|rpc| rpc.as_str()).collect();
        assert_eq!(names.len(), EtcdRpc::ALL.len());
        let names: std::collections::HashSet<_> =
            EtcdOutcome::ALL.iter().map(|o| o.as_str()).collect();
        assert_eq!(names.len(), EtcdOutcome::ALL.len());
    }
}
