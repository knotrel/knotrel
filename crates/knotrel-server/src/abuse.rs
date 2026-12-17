//! Rate limits per authenticated identity and audit output (issue #185, M8.4).
//!
//! Both are installed only with an enabled authentication extension, because
//! both need an identity that an authenticator verified:
//!
//! - [`rate_limit`] runs inside the authentication middleware and outside the
//!   shutdown gate, the request timeout and the handlers, so a throttled
//!   request is refused before its body is read and before admission.
//! - [`audit`] runs outside the authentication middleware, so it also sees
//!   401 responses. It places an [`AuditSlot`] in the request extensions; the
//!   authentication middleware, every authorization decision of
//!   [`crate::auth`] and [`rate_limit`] fill it, and one event on the
//!   [`AUDIT_TARGET`] target is written when the response is produced (or the
//!   request is dropped).

use crate::api::{ErrorCode, Route, error_response};
use crate::auth::{Action, AuditLevel, Grant, Principal, RateLimit, Resource};
use axum::{
    RequestExt,
    extract::{MatchedPath, RawPathParams, Request, State},
    http::{HeaderValue, StatusCode, header::RETRY_AFTER},
    middleware::Next,
    response::Response,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tokio::time::Instant;

/// The `tracing` target of audit events.
pub(crate) const AUDIT_TARGET: &str = "knotrel::audit";

/// Fixed client-visible message of every 429 response.
const RATE_LIMITED_MESSAGE: &str = "request rate limit exceeded";

/// Whether a request is exempt from the rate limit: probes, metrics scrapes
/// and feeder routes (`/v1/feeder/...` and any per-graph `.../feeder/...`
/// route). Requests to unregistered paths are limited.
fn exempt(request: &Request) -> bool {
    let Some(matched) = request.extensions().get::<MatchedPath>() else {
        return false;
    };
    let path = matched.as_str();
    path == Route::Health.as_str()
        || path == Route::Ready.as_str()
        || path == Route::ClusterReady.as_str()
        || path == Route::Metrics.as_str()
        || path.contains("/feeder/")
}

/// The key of a bucket: the authenticated `(tenant, subject)` pair.
type Key = (Option<String>, String);

/// A refused request: why, and how long until a retry can succeed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Throttled {
    pub(crate) reason: &'static str,
    pub(crate) retry_after: Duration,
}

/// Token buckets per identity, as a Generic Cell Rate Algorithm (GCRA; ATM
/// Forum Traffic Management 4.0, also ITU-T I.371 "virtual scheduling").
///
/// # Algorithm
///
/// With `n` requests per period `P` and a bucket of `b` requests, each
/// identity stores one number, its theoretical arrival time `tat`. A request
/// at time `t` computes `tat' = max(tat, t) + P/n`; it is allowed, and `tat`
/// becomes `tat'`, iff `tat' - t <= b·P/n`. Otherwise it is refused and may
/// succeed after `tat' - b·P/n - t`. This is exactly a token bucket of size
/// `b` refilled continuously at `n/P`; `tat <= t` means the bucket is full.
///
/// To keep the arithmetic exact for any `n` (60 s / 7 is not a whole number
/// of nanoseconds), times are stored scaled by `n`: one unit is `1/n`
/// nanosecond, so the interval `P/n` is exactly `P` (in nanoseconds) units.
/// Values fit `u128` for far longer than a process lives (`n <= 10^6`).
///
/// # Bounded table
///
/// At most `capacity` identities are tracked. An entry with `tat <= t` (a
/// full bucket) is equivalent to an absent one, so it may be dropped without
/// changing any decision. Only when a new identity arrives at a full table
/// are entries swept: `O(capacity)` once, after which `floor`, the smallest
/// `tat` left, is a lower bound on when the next entry becomes reclaimable
/// (`tat` values only grow). Until then a new identity is refused in `O(1)`
/// without sweeping, with `Retry-After` up to `floor`. A tracked identity is
/// never dropped or refused because of the cap. Every other operation is one
/// expected-`O(1)` hash map access under a mutex.
pub(crate) struct RateLimiter {
    requests: u128,
    period_ns: u128,
    window: u128,
    capacity: usize,
    origin: Instant,
    table: Mutex<Table>,
}

struct Table {
    buckets: HashMap<Key, u128>,
    floor: u128,
}

impl RateLimiter {
    pub(crate) fn new(limit: RateLimit) -> Self {
        Self::with_capacity(limit, RateLimit::MAX_TRACKED_IDENTITIES)
    }

    fn with_capacity(limit: RateLimit, capacity: usize) -> Self {
        let period_ns = limit.period().duration().as_nanos();
        Self {
            requests: u128::from(limit.requests()),
            period_ns,
            window: u128::from(limit.burst()) * period_ns,
            capacity,
            origin: Instant::now(),
            table: Mutex::new(Table {
                buckets: HashMap::new(),
                floor: 0,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Table> {
        // Every update below leaves the table consistent, so a panic elsewhere
        // while the lock was held cannot corrupt it.
        self.table.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Charges one request to `principal` now.
    pub(crate) fn check(&self, principal: &Principal) -> Result<(), Throttled> {
        let key = (
            principal.tenant().map(|tenant| tenant.as_str().to_owned()),
            principal.subject().to_owned(),
        );
        self.check_at(key, self.origin.elapsed())
    }

    /// Converts scaled units to a whole number of seconds, at least one.
    fn retry_after(&self, units: u128) -> Duration {
        let nanos = units.div_ceil(self.requests);
        let seconds = nanos.div_ceil(1_000_000_000).max(1);
        Duration::from_secs(u64::try_from(seconds).unwrap_or(u64::MAX))
    }

    /// Charges one request to `key` at `elapsed` since the limiter started.
    fn check_at(&self, key: Key, elapsed: Duration) -> Result<(), Throttled> {
        let now = elapsed.as_nanos() * self.requests;
        let mut table = self.lock();
        if !table.buckets.contains_key(&key) && table.buckets.len() >= self.capacity {
            if now >= table.floor {
                table.buckets.retain(|_, tat| *tat > now);
                table.floor = table.buckets.values().copied().min().unwrap_or(0);
            }
            if table.buckets.len() >= self.capacity {
                return Err(Throttled {
                    reason: "rate_table_full",
                    retry_after: self.retry_after(table.floor - now),
                });
            }
        }
        let tat = table.buckets.get(&key).copied().unwrap_or(now).max(now) + self.period_ns;
        if tat - now > self.window {
            return Err(Throttled {
                reason: "rate_limited",
                retry_after: self.retry_after(tat - self.window - now),
            });
        }
        table.buckets.insert(key, tat);
        Ok(())
    }

    #[cfg(test)]
    fn tracked(&self) -> usize {
        self.lock().buckets.len()
    }
}

/// The 429 response for a throttled request.
fn throttled_response(throttled: Throttled) -> Response {
    let mut response = error_response(
        StatusCode::TOO_MANY_REQUESTS,
        ErrorCode::RateLimited,
        RATE_LIMITED_MESSAGE.into(),
    );
    response.headers_mut().insert(
        RETRY_AFTER,
        HeaderValue::from(throttled.retry_after.as_secs()),
    );
    response
}

/// Charges every authenticated request that is not exempt to its identity.
pub(crate) async fn rate_limit(
    State(limiter): State<Arc<RateLimiter>>,
    request: Request,
    next: Next,
) -> Response {
    // The authentication middleware runs first and inserts the grant of every
    // request it lets through.
    let grant = request.extensions().get::<Grant>();
    let throttled = grant
        .filter(|_| !exempt(&request))
        .and_then(|grant| limiter.check(grant.principal()).err());
    let Some(throttled) = throttled else {
        return next.run(request).await;
    };
    let action = request
        .extensions()
        .get::<MatchedPath>()
        .and_then(|matched| {
            Route::ALL
                .into_iter()
                .find(|route| route.as_str() == matched.as_str())
        })
        .and_then(crate::auth::route_action)
        .map(|(action, _)| action);
    tracing::warn!(
        action = action.map(Action::as_str),
        reason = throttled.reason,
        "request refused: rate limited"
    );
    if let Some(audit) = request.extensions().get::<AuditSlot>() {
        audit.throttled(action, throttled.reason);
    }
    throttled_response(throttled)
}

/// The identity part of an audit record.
#[derive(Default)]
enum Identity {
    /// Authentication has not run (yet).
    #[default]
    Pending,
    /// An authenticator accepted the request.
    Verified(Arc<Principal>),
    /// 401, with the reason category.
    Unauthenticated(&'static str),
}

/// One authorization decision.
struct Decision {
    action: Action,
    resource: Option<Resource>,
    denied: Option<&'static str>,
}

/// How much an action matters for the audit: changes, then reads, then
/// probes and metrics.
fn rank(action: Action) -> u8 {
    match action {
        Action::Probe | Action::Metrics => 0,
        Action::Read | Action::Inspect => 1,
        _ => 2,
    }
}

#[derive(Default)]
struct Record {
    identity: Identity,
    decision: Option<Decision>,
    throttled: Option<(Option<Action>, &'static str)>,
}

/// The audit record of one request, shared through its extensions.
#[derive(Clone, Default)]
pub(crate) struct AuditSlot(Arc<Mutex<Record>>);

impl AuditSlot {
    fn lock(&self) -> MutexGuard<'_, Record> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn verified(&self, principal: Arc<Principal>) {
        self.lock().identity = Identity::Verified(principal);
    }

    pub(crate) fn unauthenticated(&self, reason: &'static str) {
        self.lock().identity = Identity::Unauthenticated(reason);
    }

    fn throttled(&self, action: Option<Action>, reason: &'static str) {
        self.lock().throttled = Some((action, reason));
    }

    /// Records an authorization decision. The deciding one is kept: the first
    /// denial, otherwise the most significant action allowed (a batch that
    /// needs `read` and `mutate` is recorded as `mutate`).
    pub(crate) fn decide(
        &self,
        action: Action,
        resource: Option<&Resource>,
        denied: Option<&'static str>,
    ) {
        let mut record = self.lock();
        let replace = match &record.decision {
            None => true,
            Some(current) if current.denied.is_some() => false,
            Some(current) => denied.is_some() || rank(action) >= rank(current.action),
        };
        if replace {
            record.decision = Some(Decision {
                action,
                resource: resource.cloned(),
                denied,
            });
        }
    }
}

/// The request facts an audit event needs besides its record.
struct Pending {
    slot: AuditSlot,
    level: AuditLevel,
    method: axum::http::Method,
    route: String,
    graph_param: Option<String>,
    request_id: Option<u64>,
    start: Instant,
    status: Option<u16>,
}

impl Drop for Pending {
    /// Writes the event when the response is produced, or when the request is
    /// dropped before that (then without a status).
    fn drop(&mut self) {
        emit(self);
    }
}

/// Wraps every request in an audit record and writes its event.
pub(crate) async fn audit(
    State(level): State<AuditLevel>,
    mut request: Request,
    next: Next,
) -> Response {
    let slot = AuditSlot::default();
    request.extensions_mut().insert(slot.clone());
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map_or("unmatched", MatchedPath::as_str)
        .to_owned();
    let params = request.extract_parts::<RawPathParams>().await.ok();
    let graph_param = params.as_ref().and_then(|params| {
        params
            .iter()
            .find(|(name, _)| *name == "graph_id")
            .map(|(_, value)| crate::logging::sanitize(value).to_string())
    });
    let mut pending = Pending {
        slot,
        level,
        method: request.method().clone(),
        route,
        graph_param,
        request_id: request
            .extensions()
            .get::<crate::logging::RequestId>()
            .map(|id| id.0),
        start: Instant::now(),
        status: None,
    };
    let response = next.run(request).await;
    pending.status = Some(response.status().as_u16());
    drop(pending);
    response
}

/// Writes the audit event of `pending`, if its level selects it.
fn emit(pending: &Pending) {
    let record = pending.slot.lock();
    let decision = record.decision.as_ref();
    let (outcome, reason, action) = match (&record.identity, &record.throttled) {
        (Identity::Unauthenticated(reason), _) => ("unauthenticated", Some(*reason), None),
        (_, Some((action, reason))) => ("rate_limited", Some(*reason), *action),
        _ => match decision {
            Some(Decision {
                action,
                denied: Some(reason),
                ..
            }) => ("forbidden", Some(*reason), Some(*action)),
            Some(decision) => ("allowed", None, Some(decision.action)),
            None => ("allowed", None, None),
        },
    };
    // A request that can write and failed counts as a change attempt even
    // when only a read was decided: a per-graph route looks the graph up
    // before it parses (and authorizes) the mutation.
    let failed_write = pending.status.is_none_or(|status| status >= 400)
        && !matches!(
            pending.method,
            axum::http::Method::GET | axum::http::Method::HEAD | axum::http::Method::OPTIONS
        );
    let selected = match (outcome, action.map(rank)) {
        (_, _) if pending.level == AuditLevel::Off => false,
        ("allowed", Some(0)) => false,
        ("allowed", Some(2)) => true,
        ("allowed", _) => pending.level == AuditLevel::All || failed_write,
        _ => true,
    };
    if !selected {
        return;
    }
    let (identity, actor, actor_tenant) = match &record.identity {
        Identity::Verified(principal) => (
            "verified",
            Some(principal.subject()),
            principal.tenant().map(|tenant| tenant.as_str()),
        ),
        // A 401 is never attributed to the subject the client claimed, and a
        // request authentication never saw has no verified identity either.
        Identity::Unauthenticated(_) | Identity::Pending => ("unauthenticated", None, None),
    };
    let (graph, graph_tenant) = match decision.and_then(|decision| decision.resource.as_ref()) {
        Some(Resource::Graph { id, tenant }) => (
            Some(id.as_str()),
            tenant.as_ref().map(|tenant| tenant.as_str()),
        ),
        Some(Resource::Tenant { tenant }) => {
            (pending.graph_param.as_deref(), Some(tenant.as_str()))
        }
        _ => (None, None),
    };
    // Only with a verified identity: a refused request names no graph it was
    // not authorized to see.
    let graph = graph.filter(|_| outcome != "unauthenticated");
    tracing::info!(
        target: AUDIT_TARGET,
        identity,
        outcome,
        status = pending.status,
        method = %pending.method,
        route = pending.route.as_str(),
        action = action.map(Action::as_str),
        graph,
        graph_tenant,
        actor,
        actor_tenant,
        reason,
        request_id = pending.request_id,
        latency_us = u64::try_from(pending.start.elapsed().as_micros()).unwrap_or(u64::MAX),
        "audit"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limiter(spec: &str, burst: Option<u32>, capacity: usize) -> RateLimiter {
        let mut limit: RateLimit = spec.parse().unwrap();
        if let Some(burst) = burst {
            limit = limit.with_burst(burst).unwrap();
        }
        RateLimiter::with_capacity(limit, capacity)
    }

    fn key(tenant: Option<&str>, subject: &str) -> Key {
        (tenant.map(str::to_owned), subject.to_owned())
    }

    const MS: Duration = Duration::from_millis(1);

    #[test]
    fn burst_then_steady_rate_with_exact_retry_after() {
        // 2 per second, burst 3: three at once, then one every 500 ms.
        let limiter = limiter("2/s", Some(3), 10);
        let alice = || key(Some("acme"), "alice");
        let t0 = Duration::ZERO;
        for _ in 0..3 {
            assert!(limiter.check_at(alice(), t0).is_ok());
        }
        let refused = limiter.check_at(alice(), t0).unwrap_err();
        assert_eq!(refused.reason, "rate_limited");
        // Next token after 500 ms, rounded up to whole seconds.
        assert_eq!(refused.retry_after, Duration::from_secs(1));
        assert!(limiter.check_at(alice(), 499 * MS).is_err());
        assert!(limiter.check_at(alice(), 500 * MS).is_ok());
        assert!(limiter.check_at(alice(), 500 * MS).is_err());
        assert!(limiter.check_at(alice(), 1000 * MS).is_ok());
        // Idle for the whole window: the bucket is full again (3 tokens).
        let later = Duration::from_secs(10);
        for _ in 0..3 {
            assert!(limiter.check_at(alice(), later).is_ok());
        }
        assert!(limiter.check_at(alice(), later).is_err());
    }

    #[test]
    fn per_minute_rates_are_exact_and_retry_after_counts_seconds() {
        // 7 per minute, burst 1: one request every 60/7 s ≈ 8.571 s.
        let limiter = limiter("7/min", Some(1), 10);
        let k = || key(None, "feeder");
        assert!(limiter.check_at(k(), Duration::ZERO).is_ok());
        let refused = limiter.check_at(k(), Duration::ZERO).unwrap_err();
        assert_eq!(refused.retry_after, Duration::from_secs(9));
        let first_refill = Duration::from_nanos(60_000_000_000_u64.div_ceil(7));
        assert!(
            limiter
                .check_at(k(), first_refill - Duration::from_nanos(1))
                .is_err()
        );
        assert!(limiter.check_at(k(), first_refill).is_ok());

        // 7 per minute, burst 7: exactly 60 s after emptying the bucket it is
        // full again, and not one nanosecond earlier (no rounding drift).
        let early = || self::limiter("7/min", None, 10);
        let (exact, almost) = (early(), early());
        for _ in 0..7 {
            assert!(exact.check_at(k(), Duration::ZERO).is_ok());
            assert!(almost.check_at(k(), Duration::ZERO).is_ok());
        }
        let minute = Duration::from_secs(60);
        for _ in 0..7 {
            assert!(exact.check_at(k(), minute).is_ok());
        }
        assert!(exact.check_at(k(), minute).is_err());
        for _ in 0..6 {
            assert!(
                almost
                    .check_at(k(), minute - Duration::from_nanos(1))
                    .is_ok()
            );
        }
        assert!(
            almost
                .check_at(k(), minute - Duration::from_nanos(1))
                .is_err()
        );
    }

    #[test]
    fn identities_and_tenants_are_isolated() {
        let limiter = limiter("1/s", None, 10);
        let t = Duration::ZERO;
        assert!(limiter.check_at(key(Some("acme"), "app"), t).is_ok());
        assert!(limiter.check_at(key(Some("acme"), "app"), t).is_err());
        // Same subject in another tenant, and the same subject without a
        // tenant, are other identities with their own budgets.
        assert!(limiter.check_at(key(Some("globex"), "app"), t).is_ok());
        assert!(limiter.check_at(key(None, "app"), t).is_ok());
        assert!(limiter.check_at(key(Some("acme"), "other"), t).is_ok());
    }

    #[test]
    fn a_full_table_keeps_serving_tracked_identities_and_refuses_new_ones() {
        // 1 per second, burst 2: an entry is reclaimable 2 s after its last
        // request at the latest.
        let limiter = limiter("1/s", Some(2), 3);
        let t0 = Duration::ZERO;
        for name in ["a", "b", "c"] {
            assert!(limiter.check_at(key(Some("acme"), name), t0).is_ok());
        }
        assert_eq!(limiter.tracked(), 3);
        // Saturated: a new identity is refused and told when to retry...
        let refused = limiter.check_at(key(Some("acme"), "d"), t0).unwrap_err();
        assert_eq!(refused.reason, "rate_table_full");
        assert_eq!(refused.retry_after, Duration::from_secs(1));
        // ...while tracked identities keep their own budget.
        assert!(limiter.check_at(key(Some("acme"), "a"), t0).is_ok());
        assert_eq!(
            limiter
                .check_at(key(Some("acme"), "a"), t0)
                .unwrap_err()
                .reason,
            "rate_limited"
        );
        // Another tenant gets no room either: the cap is global.
        assert_eq!(
            limiter
                .check_at(key(Some("globex"), "d"), 500 * MS)
                .unwrap_err()
                .reason,
            "rate_table_full"
        );
        // Recovery: after 1 s, b and c are full again (reclaimable); a is not.
        assert!(limiter.check_at(key(Some("acme"), "d"), 1000 * MS).is_ok());
        assert!(
            limiter
                .check_at(key(Some("globex"), "d"), 1000 * MS)
                .is_ok()
        );
        assert_eq!(limiter.tracked(), 3);
        // a was never evicted: it spent both tokens at 0 s and has refilled
        // exactly one since.
        assert!(limiter.check_at(key(Some("acme"), "a"), 1000 * MS).is_ok());
        assert!(limiter.check_at(key(Some("acme"), "a"), 1000 * MS).is_err());
    }

    #[test]
    fn a_refused_new_identity_is_answered_without_a_sweep_until_the_floor() {
        let limiter = limiter("1/s", Some(1), 1);
        assert!(limiter.check_at(key(None, "a"), Duration::ZERO).is_ok());
        let first = limiter
            .check_at(key(None, "b"), Duration::ZERO)
            .unwrap_err();
        assert_eq!(first.reason, "rate_table_full");
        assert_eq!(limiter.lock().floor, 1_000_000_000);
        assert!(limiter.check_at(key(None, "b"), 999 * MS).is_err());
        assert!(limiter.check_at(key(None, "b"), 1000 * MS).is_ok());
    }

    #[test]
    fn retry_after_is_rounded_up_to_whole_seconds() {
        let limiter = limiter("1000/s", Some(1), 1);
        assert_eq!(limiter.retry_after(1), Duration::from_secs(1));
        assert_eq!(limiter.retry_after(0), Duration::from_secs(1));
        let slow = self::limiter("1/min", Some(1), 1);
        assert!(slow.check_at(key(None, "x"), Duration::ZERO).is_ok());
        let refused = slow
            .check_at(key(None, "x"), Duration::from_secs(1))
            .unwrap_err();
        assert_eq!(refused.retry_after, Duration::from_secs(59));
    }

    #[test]
    fn the_deciding_decision_is_the_first_denial_or_the_most_significant_action() {
        let slot = AuditSlot::default();
        slot.decide(Action::Read, None, None);
        slot.decide(Action::Mutate, None, None);
        slot.decide(Action::Read, None, None);
        assert_eq!(
            slot.lock().decision.as_ref().unwrap().action,
            Action::Mutate
        );
        slot.decide(Action::Import, None, Some("missing_role"));
        slot.decide(Action::Mutate, None, Some("tenant_mismatch"));
        let record = slot.lock();
        let decision = record.decision.as_ref().unwrap();
        assert_eq!(
            (decision.action, decision.denied),
            (Action::Import, Some("missing_role"))
        );
    }
}
