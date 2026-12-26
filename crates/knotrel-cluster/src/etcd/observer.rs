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
/// on its own. A read that one member cannot serve is sent again to another
/// member, and each attempt is a request: a read that ends well can leave a
/// failed attempt before its success. A transaction whose comparisons failed
/// was answered by etcd, so it is a [`EtcdOutcome::Success`].
///
/// The observer is called on the task that sent the request, after the
/// answer: it must be cheap and must not block.
pub trait EtcdObserver: Send + Sync + fmt::Debug {
    /// `rpc` finished with `outcome` after `elapsed`, measured from the call
    /// (waiting for a free connection included; for a read sent again, from
    /// the start of that attempt) to the complete answer, or, for
    /// [`EtcdRpc::Watch`], to the answer's head.
    fn request(&self, rpc: EtcdRpc, outcome: EtcdOutcome, elapsed: Duration);

    /// An authentication for `reason` ended with `outcome`
    /// ([ADR 0035](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md)):
    /// called once per token the client asks for, after trying the previous
    /// password too when the file's was refused. The `/v3/auth/authenticate`
    /// requests themselves are also reported to [`Self::request`]. Only a
    /// client with etcd authentication authenticates. Does nothing unless
    /// implemented.
    fn authentication(&self, reason: EtcdAuthReason, outcome: EtcdAuthOutcome) {
        let _ = (reason, outcome);
    }
}

/// Why the etcd client authenticated: a closed set, so it can label a
/// metric.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EtcdAuthReason {
    /// No token was held: the first request, the first after
    /// authentication was off, or a request that found the token dropped
    /// by another.
    Initial,
    /// The token reached half its lifetime and was replaced.
    Refresh,
    /// etcd refused the token (invalid, or the auth store changed): the
    /// client authenticated again and retried the request once.
    StaleToken,
}

impl EtcdAuthReason {
    /// Every value, in declaration order.
    pub const ALL: [Self; 3] = [Self::Initial, Self::Refresh, Self::StaleToken];

    /// A stable lowercase name, such as `stale_token`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Initial => "initial",
            Self::Refresh => "refresh",
            Self::StaleToken => "stale_token",
        }
    }
}

/// How an authentication ended: a closed set, so it can label a metric.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EtcdAuthOutcome {
    /// etcd issued a token.
    Success,
    /// etcd refused the user name and password (both the file's and the
    /// previous one), or answered another error.
    Refused,
    /// etcd answered that authentication is not enabled.
    NotEnabled,
    /// No answer: etcd unreachable, a timeout, or the password file could
    /// not be read.
    Failure,
}

impl EtcdAuthOutcome {
    /// Every value, in declaration order.
    pub const ALL: [Self; 4] = [
        Self::Success,
        Self::Refused,
        Self::NotEnabled,
        Self::Failure,
    ];

    /// A stable lowercase name, such as `not_enabled`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Refused => "refused",
            Self::NotEnabled => "not_enabled",
            Self::Failure => "failure",
        }
    }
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
    /// within its time limit (the request timeout; a third of it for a
    /// keep-alive, and for an attempt of a read that is not its last), or
    /// the answer could not be read.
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
        let paths = [
            ("/v3/kv/range", EtcdRpc::Range),
            ("/v3/kv/txn", EtcdRpc::Txn),
            ("/v3/lease/grant", EtcdRpc::LeaseGrant),
            ("/v3/lease/keepalive", EtcdRpc::LeaseKeepAlive),
            ("/v3/lease/revoke", EtcdRpc::LeaseRevoke),
            ("/v3/lease/timetolive", EtcdRpc::LeaseTimeToLive),
            ("/v3/watch", EtcdRpc::Watch),
            ("/v3/auth/authenticate", EtcdRpc::Authenticate),
            ("/v3/auth/user/add", EtcdRpc::Other),
            ("/v3/kv/range/x", EtcdRpc::Other),
        ];
        for (path, rpc) in paths {
            assert_eq!(EtcdRpc::of_path(path), rpc, "{path}");
        }
        // Every call but `Other` has exactly one path.
        let mapped: std::collections::HashSet<_> = paths.iter().map(|(_, rpc)| *rpc).collect();
        assert_eq!(mapped.len(), EtcdRpc::ALL.len());
        let names: std::collections::HashSet<_> =
            EtcdRpc::ALL.iter().map(|rpc| rpc.as_str()).collect();
        assert_eq!(names.len(), EtcdRpc::ALL.len());
        let names: std::collections::HashSet<_> =
            EtcdOutcome::ALL.iter().map(|o| o.as_str()).collect();
        assert_eq!(names.len(), EtcdOutcome::ALL.len());
        let names: std::collections::HashSet<_> =
            EtcdAuthReason::ALL.iter().map(|r| r.as_str()).collect();
        assert_eq!(names.len(), EtcdAuthReason::ALL.len());
        let names: std::collections::HashSet<_> =
            EtcdAuthOutcome::ALL.iter().map(|o| o.as_str()).collect();
        assert_eq!(names.len(), EtcdAuthOutcome::ALL.len());
    }

    /// An observer that only counts requests.
    #[derive(Debug, Default)]
    struct Requests(std::sync::atomic::AtomicUsize);

    impl EtcdObserver for Requests {
        fn request(&self, _: EtcdRpc, _: EtcdOutcome, _: Duration) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[test]
    fn authentications_are_ignored_unless_observed() {
        let observer = Requests::default();
        for reason in EtcdAuthReason::ALL {
            observer.authentication(reason, EtcdAuthOutcome::Success);
        }
        observer.request(EtcdRpc::Range, EtcdOutcome::Success, Duration::ZERO);
        assert_eq!(observer.0.load(std::sync::atomic::Ordering::Relaxed), 1);
    }
}
