//! One call: the routed attempts, the owner hints, the waits after
//! `graph_moving` and the resends of a deduplicated write, all within one
//! deadline.
//!
//! Hint rules (ADR 0027 decision 7, `docs/cluster-deployment.md`,
//! "Following owner hints"): the same request goes to `owner.url`; at most
//! three hints are followed; the client stops when a hint names the origin
//! that gave it, names the previous hint's node without a higher epoch, or
//! repeats an earlier hint; it follows only trusted origins and never an
//! `https://` origin to `http://`.
//!
//! A `503 shutting_down` answer (the node drains before a restart and
//! admitted nothing) sends the same request to the next endpoint that has
//! not answered `shutting_down` during this attempt, for every route except
//! a node route: each node is tried at most once, so a cluster whose nodes
//! all drain ends the attempt with the last `shutting_down` answer. The
//! hints start again from the new node, and a hint to a node that answered
//! `shutting_down` ends the attempt with that answer. An attempt therefore
//! sends at most `(MAX_HOPS + 1)` requests per configured start, plus the
//! `graph_moving` retries.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use serde::Deserialize;
use tokio::time::Instant;

use crate::config::{Origin, Scheme, Settings};
use crate::error::{Error, OutcomeUnknown, OwnerHint, RoutingError, RoutingErrorKind, ServerError};
use crate::model::{GraphId, IdempotencyKey};
use crate::transport::{Answer, Prepared, Transport};

/// The most hints followed for one request.
pub(crate) const MAX_HOPS: usize = 3;

/// Entries kept in each per-graph memory before it is cleared.
const MAX_REMEMBERED: usize = 1024;

/// Where a request may go.
#[derive(Clone, Debug)]
pub(crate) enum Scope {
    /// A route of one node (`/v1/info`, the default graph): the primary
    /// endpoint only, and a `421` is never followed (it would reach another
    /// node's default graph).
    Node,
    /// A route of a created graph, which any endpoint may answer with a
    /// hint to the owner; the owner is remembered.
    Graph(GraphId),
    /// A route any node of a cluster answers, with a hint when another
    /// node owns what it concerns (`POST /v1/graphs`).
    Any,
}

/// How the client learns whether the server deduplicates a write's key.
#[derive(Clone, Debug)]
pub(crate) enum Dedup {
    /// Never: the request is a read.
    Read,
    /// Always: `POST /v1/graphs` keeps its keys for 24 hours.
    Creation,
    /// When the created graph is `durable`.
    Graph(GraphId),
    /// When the default graph is durable (`GET /v1/info`).
    DefaultGraph,
}

/// One call of the API.
#[derive(Debug)]
pub(crate) struct Call {
    pub(crate) prepared: Prepared,
    pub(crate) scope: Scope,
    pub(crate) dedup: Dedup,
    pub(crate) key: Option<IdempotencyKey>,
}

impl Call {
    fn is_write(&self) -> bool {
        !matches!(self.dedup, Dedup::Read)
    }
}

/// How one routed attempt ended, when it did not succeed.
#[derive(Debug)]
enum Failed {
    /// This attempt applied nothing.
    NotApplied(Error),
    /// This attempt was a write that may have been applied.
    Unknown(Error),
}

/// The body of an error answer.
#[derive(Deserialize)]
struct ErrorBody {
    code: Option<String>,
    message: Option<String>,
    owner: Option<HintBody>,
}

#[derive(Deserialize)]
struct HintBody {
    node: String,
    url: String,
    epoch: String,
}

/// The engine shared by every handle of a client.
pub(crate) struct Router {
    pub(crate) settings: std::sync::Arc<Settings>,
    transport: Transport,
    /// The last known owner of each graph, dropped on its next 421 or 404.
    owners: Mutex<HashMap<GraphId, Origin>>,
    /// Graphs known to be `durable` (a mode never changes).
    durable: Mutex<HashSet<GraphId>>,
}

impl Router {
    pub(crate) fn new(settings: std::sync::Arc<Settings>) -> Result<Self, Error> {
        Ok(Self {
            transport: Transport::new(std::sync::Arc::clone(&settings))?,
            settings,
            owners: Mutex::new(HashMap::new()),
            durable: Mutex::new(HashSet::new()),
        })
    }

    /// Runs `call` and returns its successful answer.
    pub(crate) async fn call(&self, call: &Call) -> Result<Answer, Error> {
        let deadline = Instant::now() + self.settings.timeout;
        let mut resends = 0;
        loop {
            let cause = match self.attempt(call, deadline).await {
                Ok(answer) => return Ok(answer),
                Err(Failed::NotApplied(error)) if resends == 0 => return Err(error),
                // A resend that applied nothing leaves the first attempt's
                // outcome unknown.
                Err(Failed::NotApplied(error) | Failed::Unknown(error)) => error,
            };
            let deduplicated = match &call.key {
                Some(_) => self.deduplicated(&call.dedup, deadline).await,
                None => false,
            };
            if deduplicated && resends < self.settings.max_resends && Instant::now() < deadline {
                resends += 1;
                tracing::info!(
                    resend = resends,
                    "resending a write whose outcome is unknown, with the same idempotency key"
                );
                continue;
            }
            return Err(Error::OutcomeUnknown(OutcomeUnknown {
                idempotency_key: call.key.clone(),
                deduplicated,
                cause: Box::new(cause),
            }));
        }
    }

    /// Whether the server deduplicates the call's key; `false` when it
    /// cannot be confirmed before the deadline.
    async fn deduplicated(&self, dedup: &Dedup, deadline: Instant) -> bool {
        match dedup {
            Dedup::Read | Dedup::Creation => matches!(dedup, Dedup::Creation),
            Dedup::Graph(id) => {
                if self.lock_durable().contains(id) {
                    return true;
                }
                let lookup = Call {
                    prepared: Prepared {
                        method: http::Method::GET,
                        path: format!("/v1/graphs/{id}"),
                        body: None,
                        idempotency_key: None,
                    },
                    scope: Scope::Graph(id.clone()),
                    dedup: Dedup::Read,
                    key: None,
                };
                let durable = match self.attempt(&lookup, deadline).await {
                    Ok(answer) => {
                        serde_json::from_slice::<crate::model::GraphResource>(&answer.body)
                            .is_ok_and(|resource| resource.is_durable())
                    }
                    Err(_) => false,
                };
                if durable {
                    self.remember_durable(id);
                }
                durable
            }
            Dedup::DefaultGraph => {
                let lookup = Call {
                    prepared: Prepared {
                        method: http::Method::GET,
                        path: "/v1/info".to_owned(),
                        body: None,
                        idempotency_key: None,
                    },
                    scope: Scope::Node,
                    dedup: Dedup::Read,
                    key: None,
                };
                match self.attempt(&lookup, deadline).await {
                    Ok(answer) => serde_json::from_slice::<crate::model::ServerInfo>(&answer.body)
                        .is_ok_and(|info| info.default_graph_is_durable()),
                    Err(_) => false,
                }
            }
        }
    }

    fn lock_owners(&self) -> std::sync::MutexGuard<'_, HashMap<GraphId, Origin>> {
        self.owners.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn lock_durable(&self) -> std::sync::MutexGuard<'_, HashSet<GraphId>> {
        self.durable.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn remember_durable(&self, id: &GraphId) {
        let mut durable = self.lock_durable();
        if durable.len() >= MAX_REMEMBERED {
            durable.clear();
        }
        durable.insert(id.clone());
    }

    fn remember_owner(&self, id: &GraphId, origin: &Origin) {
        let mut owners = self.lock_owners();
        if owners.len() >= MAX_REMEMBERED && !owners.contains_key(id) {
            owners.clear();
        }
        owners.insert(id.clone(), origin.clone());
    }

    /// Forgets the remembered owner of the graph of `scope`, if any.
    fn forget_owner(&self, scope: &Scope) {
        if let Scope::Graph(id) = scope {
            self.lock_owners().remove(id);
        }
    }

    /// The origins a request starts at, in order: the remembered owner of
    /// its graph, then the endpoints (only the primary one for a node
    /// route).
    fn starts(&self, scope: &Scope) -> Vec<Origin> {
        match scope {
            Scope::Node => vec![self.settings.endpoints[0].clone()],
            Scope::Graph(_) | Scope::Any => {
                let mut starts: Vec<Origin> = match scope {
                    Scope::Graph(id) => self.lock_owners().get(id).cloned().into_iter().collect(),
                    _ => Vec::new(),
                };
                for endpoint in &self.settings.endpoints {
                    if !starts.contains(endpoint) {
                        starts.push(endpoint.clone());
                    }
                }
                starts
            }
        }
    }

    /// One routed attempt: sends the request, follows owner hints and waits
    /// out `graph_moving`, until an answer that ends the attempt.
    async fn attempt(&self, call: &Call, deadline: Instant) -> Result<Answer, Failed> {
        let starts = self.starts(&call.scope);
        let mut next_start = 1;
        let mut target = starts[0].clone();
        let mut hints: Vec<OwnerHint> = Vec::new();
        let mut moving_retries = 0;
        // The origins that answered `shutting_down` during this attempt:
        // never sent to again, so at most one per node.
        let mut draining: Vec<Origin> = Vec::new();
        let mut last_shutting_down: Option<ServerError> = None;
        loop {
            let answer = match self
                .transport
                .exchange(&target, &call.prepared, deadline)
                .await
            {
                Ok(answer) => answer,
                Err(failure) if !failure.sent => {
                    if hints.is_empty()
                        && let Some(next) = next_endpoint(&starts, &mut next_start, &draining)
                    {
                        self.forget_owner(&call.scope);
                        tracing::debug!(origin = %target, "endpoint unreachable, trying the next one");
                        target = next;
                        continue;
                    }
                    return Err(Failed::NotApplied(Error::Transport(failure.error)));
                }
                Err(failure) if call.is_write() => {
                    return Err(Failed::Unknown(Error::Transport(failure.error)));
                }
                Err(failure) => return Err(Failed::NotApplied(Error::Transport(failure.error))),
            };
            if (200..300).contains(&answer.status) {
                if let Scope::Graph(id) = &call.scope {
                    self.remember_owner(id, &target);
                }
                return Ok(answer);
            }
            let error = server_error(&answer, &target);
            if matches!(error.status, 404 | 421) {
                self.forget_owner(&call.scope);
            }
            if error.status == 421
                && error.is("graph_not_owned")
                && !matches!(call.scope, Scope::Node)
            {
                match next_hop(&target, &error, &hints, &self.settings) {
                    // The owner drains: its answer is the last
                    // `shutting_down`, which ends the attempt below.
                    Ok((_, origin)) if draining.contains(&origin) => {
                        tracing::debug!(origin = %origin, "the owner hinted at is shutting down");
                        let last = last_shutting_down.take().unwrap_or(error);
                        return Err(Failed::NotApplied(Error::Server(Box::new(last))));
                    }
                    Ok((hint, origin)) => {
                        tracing::debug!(
                            owner = %hint.node,
                            origin = %origin,
                            epoch = hint.epoch,
                            hop = hints.len() + 1,
                            "following an owner hint"
                        );
                        hints.push(hint);
                        target = origin;
                        continue;
                    }
                    Err(kind) => {
                        tracing::warn!(
                            reason = ?kind,
                            owner = error.owner.as_ref().map(|owner| owner.node.as_str()),
                            "owner hint not followed"
                        );
                        return Err(Failed::NotApplied(Error::Routing(Box::new(RoutingError {
                            kind,
                            answer: error,
                        }))));
                    }
                }
            }
            if error.status == 503
                && error.is("graph_moving")
                && moving_retries < self.settings.max_moving_retries
            {
                let wait = error.retry_after.unwrap_or(Duration::from_secs(1));
                if Instant::now() + wait < deadline {
                    moving_retries += 1;
                    tracing::debug!(
                        retry_after_ms = wait.as_millis() as u64,
                        retry = moving_retries,
                        "the graph is moving; retrying after Retry-After"
                    );
                    tokio::time::sleep(wait).await;
                    continue;
                }
            }
            if error.status == 503
                && error.is("shutting_down")
                && !matches!(call.scope, Scope::Node)
            {
                draining.push(target.clone());
                last_shutting_down = Some(error.clone());
                if let Some(next) = next_endpoint(&starts, &mut next_start, &draining) {
                    self.forget_owner(&call.scope);
                    tracing::debug!(
                        origin = %target,
                        next = %next,
                        "the node is shutting down; trying the next endpoint"
                    );
                    // A fresh start: the next node gives its own hints.
                    hints.clear();
                    target = next;
                    continue;
                }
            }
            let unknown = call.is_write() && may_have_applied(&error, &call.dedup);
            let error = Error::Server(Box::new(error));
            return Err(if unknown {
                Failed::Unknown(error)
            } else {
                Failed::NotApplied(error)
            });
        }
    }
}

/// The next origin of `starts`, from `*next` on, that has not answered
/// `shutting_down`; advances `*next` past it. `None` when none is left.
fn next_endpoint(starts: &[Origin], next: &mut usize, draining: &[Origin]) -> Option<Origin> {
    while let Some(origin) = starts.get(*next) {
        *next += 1;
        if !draining.contains(origin) {
            return Some(origin.clone());
        }
    }
    None
}

/// The server error of a non-success answer.
fn server_error(answer: &Answer, origin: &Origin) -> ServerError {
    let body = serde_json::from_slice::<ErrorBody>(&answer.body).ok();
    let (code, message, owner) = match body {
        Some(body) => (body.code, body.message, body.owner),
        None => (None, None, None),
    };
    ServerError {
        status: answer.status,
        code,
        message,
        retry_after: answer.retry_after,
        owner: owner.and_then(|owner| {
            Some(OwnerHint {
                epoch: owner.epoch.parse().ok()?,
                node: owner.node,
                url: owner.url,
            })
        }),
        origin: origin.to_string(),
    }
}

/// Decides whether the hint of `answer`, received from `target`, is
/// followed: the hint and the origin to send to, or why not.
fn next_hop(
    target: &Origin,
    answer: &ServerError,
    previous: &[OwnerHint],
    settings: &Settings,
) -> Result<(OwnerHint, Origin), RoutingErrorKind> {
    if previous.len() >= MAX_HOPS {
        return Err(RoutingErrorKind::TooManyHops);
    }
    let hint = answer.owner.clone().ok_or(RoutingErrorKind::InvalidHint)?;
    let origin = Origin::parse(&hint.url).map_err(|_| RoutingErrorKind::InvalidHint)?;
    if origin == *target {
        return Err(RoutingErrorKind::Loop);
    }
    if let Some(last) = previous.last()
        && last.node == hint.node
        && hint.epoch <= last.epoch
    {
        return Err(RoutingErrorKind::Loop);
    }
    if previous
        .iter()
        .any(|seen| seen.node == hint.node && seen.epoch == hint.epoch)
    {
        return Err(RoutingErrorKind::Loop);
    }
    if target.scheme == Scheme::Https && origin.scheme == Scheme::Http {
        return Err(RoutingErrorKind::Downgrade);
    }
    if !settings.is_trusted(&origin) {
        return Err(RoutingErrorKind::UntrustedOwner);
    }
    Ok((hint, origin))
}

/// Whether a write answered with `error` may have been applied. Client
/// errors (`4xx`) and the `503` answers that the contract declares free of
/// effect apply nothing; any other server error does not exclude a commit.
fn may_have_applied(error: &ServerError, dedup: &Dedup) -> bool {
    if error.status < 500 {
        return false;
    }
    match error.code.as_deref() {
        Some(
            "graph_moving"
            | "graph_owner_unavailable"
            | "busy"
            | "memory_busy"
            | "shutting_down"
            | "too_many_connections",
        ) => false,
        // A default-graph worker failure refuses before execution, but a
        // creation answers `unavailable` when its owner did not confirm.
        Some("unavailable") => matches!(dedup, Dedup::Creation),
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ClientBuilder;

    fn settings(trusted: &[&str]) -> Settings {
        let mut builder = ClientBuilder::new().endpoint("https://a.example").unwrap();
        for url in trusted {
            builder = builder.trusted_endpoint(url).unwrap();
        }
        let client = builder.build().unwrap();
        (*client.router.settings).clone()
    }

    fn answer(node: &str, url: &str, epoch: u64) -> ServerError {
        ServerError {
            status: 421,
            code: Some("graph_not_owned".to_owned()),
            message: None,
            retry_after: None,
            owner: Some(OwnerHint {
                node: node.to_owned(),
                url: url.to_owned(),
                epoch,
            }),
            origin: "https://a.example:443".to_owned(),
        }
    }

    fn hint(node: &str, epoch: u64) -> OwnerHint {
        OwnerHint {
            node: node.to_owned(),
            url: format!("https://{node}.example"),
            epoch,
        }
    }

    #[test]
    fn hints_follow_the_rules_of_the_contract() {
        let settings = settings(&["https://b.example", "http://c.example"]);
        let a = Origin::parse("https://a.example").unwrap();
        let b = Origin::parse("https://b.example").unwrap();
        let (followed, origin) =
            next_hop(&a, &answer("b", "https://B.example/", 3), &[], &settings).unwrap();
        assert_eq!((followed.epoch, origin), (3, b.clone()));
        let refuse = |target: &Origin, answer: ServerError, previous: &[OwnerHint]| {
            next_hop(target, &answer, previous, &settings).unwrap_err()
        };
        // The node names itself.
        assert_eq!(
            refuse(&a, answer("a", "https://a.example:443", 3), &[]),
            RoutingErrorKind::Loop
        );
        // The previous hint's node without a higher epoch.
        assert_eq!(
            refuse(&a, answer("b", "https://b.example", 3), &[hint("b", 3)]),
            RoutingErrorKind::Loop
        );
        assert!(
            next_hop(
                &a,
                &answer("b", "https://b.example", 4),
                &[hint("b", 3)],
                &settings
            )
            .is_ok()
        );
        // An earlier hint repeated.
        assert_eq!(
            refuse(
                &a,
                answer("b", "https://b.example", 3),
                &[hint("b", 3), hint("c", 1)]
            ),
            RoutingErrorKind::Loop
        );
        // Three hints already followed.
        assert_eq!(
            refuse(
                &a,
                answer("b", "https://b.example", 9),
                &[hint("x", 1), hint("y", 1), hint("z", 1)]
            ),
            RoutingErrorKind::TooManyHops
        );
        // Never from https to http, even to a trusted origin.
        assert_eq!(
            refuse(&a, answer("c", "http://c.example", 1), &[]),
            RoutingErrorKind::Downgrade
        );
        assert!(
            next_hop(
                &Origin::parse("http://x").unwrap(),
                &answer("c", "http://c.example", 1),
                &[],
                &settings
            )
            .is_ok()
        );
        // Untrusted and malformed hints.
        assert_eq!(
            refuse(&a, answer("d", "https://d.example", 1), &[]),
            RoutingErrorKind::UntrustedOwner
        );
        assert_eq!(
            refuse(&a, answer("d", "https://d.example/path", 1), &[]),
            RoutingErrorKind::InvalidHint
        );
        let mut ownerless = answer("b", "https://b.example", 1);
        ownerless.owner = None;
        assert_eq!(refuse(&a, ownerless, &[]), RoutingErrorKind::InvalidHint);
    }

    #[test]
    fn only_answers_free_of_effect_exclude_a_commit() {
        let error = |status: u16, code: Option<&str>| ServerError {
            status,
            code: code.map(str::to_owned),
            message: None,
            retry_after: None,
            owner: None,
            origin: String::new(),
        };
        let graph = Dedup::Graph(GraphId::new("g").unwrap());
        assert!(!may_have_applied(
            &error(422, Some("invalid_request")),
            &graph
        ));
        assert!(!may_have_applied(&error(307, None), &graph));
        for code in [
            "graph_moving",
            "graph_owner_unavailable",
            "busy",
            "memory_busy",
            "shutting_down",
            "too_many_connections",
            "unavailable",
        ] {
            assert!(!may_have_applied(&error(503, Some(code)), &graph), "{code}");
        }
        assert!(may_have_applied(
            &error(503, Some("unavailable")),
            &Dedup::Creation
        ));
        for code in [
            Some("commit_unconfirmed"),
            Some("request_timeout"),
            Some("durability_failed"),
            None,
        ] {
            assert!(may_have_applied(&error(503, code), &graph), "{code:?}");
        }
        assert!(may_have_applied(&error(502, None), &graph));
    }

    #[test]
    fn per_graph_memories_are_bounded() {
        let client = ClientBuilder::new()
            .endpoint("http://a")
            .unwrap()
            .build()
            .unwrap();
        let router = &client.router;
        let origin = Origin::parse("http://a").unwrap();
        for n in 0..=MAX_REMEMBERED {
            let id = GraphId::new(&format!("g_{n}")).unwrap();
            router.remember_owner(&id, &origin);
            router.remember_durable(&id);
        }
        assert_eq!(router.lock_owners().len(), 1);
        assert_eq!(router.lock_durable().len(), 1);
        // A known graph's owner is replaced without clearing the others.
        let id = GraphId::new("g_x").unwrap();
        router.remember_owner(&id, &origin);
        router.remember_owner(&id, &origin);
        assert_eq!(router.lock_owners().len(), 2);
    }

    #[test]
    fn error_bodies_are_read_leniently() {
        let origin = Origin::parse("http://a").unwrap();
        let read = |body: &str| {
            server_error(
                &Answer {
                    status: 421,
                    retry_after: None,
                    body: bytes::Bytes::from(body.to_owned()),
                },
                &origin,
            )
        };
        assert_eq!(read("").code, None);
        let hinted = read(
            r#"{"result":"error","code":"graph_not_owned","message":"m","owner":{"node":"n2","url":"http://b","epoch":"18446744073709551615"}}"#,
        );
        assert_eq!(hinted.owner.unwrap().epoch, u64::MAX);
        let bad_epoch = read(
            r#"{"code":"graph_not_owned","owner":{"node":"n2","url":"http://b","epoch":"-1"}}"#,
        );
        assert!(bad_epoch.owner.is_none());
        assert_eq!(bad_epoch.code.as_deref(), Some("graph_not_owned"));
    }
}
