//! Token authentication on etcd's JSON gateway
//! ([ADR 0035](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md)
//! decision 1).
//!
//! The node authenticates as its etcd user and sends the token in the
//! `Authorization` header of every request and new watch. At most one
//! authentication is in flight at a time: requests wait for it on the token
//! slot's lock. A refusal with code 16 (invalid token), or code 3 with
//! "revision of auth store is old" or "user name is empty", applied nothing:
//! the node drops the token, authenticates again and retries once.
//!
//! The authentication probe ([`Authenticator::probe`]) reads the rollback
//! record without a token, then with one. Its outcome, and code 9
//! ("authentication is not enabled") from an authentication, feed the
//! [`AuthGuard`], which decides when the node writes nothing.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hyper::body::Incoming;
use serde_json::{Value as Json, json};

use crate::auth::{AuthGuard, AuthProbe, EtcdAuth, EtcdAuthMode, token_lifetime_secs};
use crate::error::ControlPlaneError;
use crate::plane::ControlPlaneResult;

use super::kvs;
use super::observer::{EtcdAuthOutcome, EtcdAuthReason};
use super::transport::{Failure, Lane, Transport};

/// The error of a request refused because this node stopped writing.
pub(super) const FENCED: &str = "etcd authentication was turned off without a rollback record; \
     this node sends nothing to etcd but authentication probes until it is on again";

/// The value of the rollback record that makes a disable expected.
const ROLLBACK: &[u8] = b"rollback";

/// A token and when to refresh it.
struct Token {
    value: Arc<str>,
    issued: Instant,
    /// Half of the token's lifetime: the probe refreshes it after that.
    refresh_after: Duration,
}

/// Why an authentication did not produce a token.
enum Refused {
    /// Code 9: authentication is not enabled.
    NotEnabled,
    /// Any other failure.
    Failure(Failure),
}

/// The authentication state of one [`super::EtcdControlPlane`].
pub(super) struct Authenticator {
    auth: EtcdAuth,
    guard: Mutex<AuthGuard>,
    /// The current token. Its lock is held while authenticating, so one
    /// authentication is in flight at a time.
    token: tokio::sync::Mutex<Option<Token>>,
    /// The last password etcd accepted, tried when the file's password is
    /// refused: during a rotation the file changes before etcd does.
    previous_password: Mutex<Option<String>>,
    /// The base64 key of the rollback record.
    record_key: String,
}

impl std::fmt::Debug for Authenticator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never the password, never the token.
        f.debug_struct("Authenticator")
            .field("mode", &self.auth.mode())
            .field("user", &self.auth.user())
            .finish_non_exhaustive()
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether `failure` is a refusal that a new token may cure: nothing was
/// applied, and none of them is an unknown outcome.
fn stale_token(failure: &Failure) -> bool {
    match failure {
        Failure::Status { code: 16, .. } => true,
        Failure::Status { code: 3, message } => {
            message.contains("revision of auth store is old") || empty_user(message)
        }
        _ => false,
    }
}

/// Why a node without credentials can do nothing: etcd has
/// authentication on.
pub(crate) const AUTH_REQUIRED: &str = "etcd has authentication on and answers a request without \
     credentials with \"user name is empty\"";

/// etcd's answer to a request without a token while authentication is on.
fn empty_user(message: &str) -> bool {
    message.contains("user name is empty")
}

/// etcd's answer to a wrong user name or password.
fn bad_password(failure: &Failure) -> bool {
    matches!(failure, Failure::Status { code: 3, message } if message.contains("authentication failed"))
}

/// Adds the cause and the fix to etcd's refusal of a certificate with a
/// common name.
pub(super) fn explain(failure: Failure) -> Failure {
    match failure {
        Failure::Status { code, message } if message.contains("CommonName") => Failure::Status {
            code,
            message: format!(
                "{message} (etcd authentication is on, and etcd's gateway refuses a client \
                 certificate with a common name: reissue this node's etcd client certificate \
                 without a common name)"
            ),
        },
        other => other,
    }
}

impl Authenticator {
    /// The authentication of `auth`, for keys under `prefix`.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] when a mode other than `none` has no
    /// user or no password file, or the password file cannot be read or is
    /// empty.
    pub(super) fn new(auth: EtcdAuth, prefix: &str) -> Result<Self, ControlPlaneError> {
        if auth.mode() != EtcdAuthMode::None {
            if auth.user().is_empty() {
                return Err(ControlPlaneError::Invalid(
                    "etcd authentication needs a user name".into(),
                ));
            }
            read_password(&auth)?;
        }
        let guard = AuthGuard::new(auth.mode(), auth.seen_enabled());
        Ok(Self {
            auth,
            guard: Mutex::new(guard),
            token: tokio::sync::Mutex::new(None),
            previous_password: Mutex::new(None),
            record_key: super::codec::base64_encode(format!("{prefix}admin/etcd-auth").as_bytes()),
        })
    }

    /// Whether requests other than probes are refused.
    pub(super) fn fenced(&self) -> bool {
        lock(&self.guard).fenced()
    }

    /// Posts `body` to `path` with the current token, re-authenticating and
    /// retrying once on a stale token. Refused at once while fenced.
    pub(super) async fn post(
        &self,
        transport: &Transport,
        lane: Lane,
        path: &str,
        body: Vec<u8>,
    ) -> Result<Json, Failure> {
        self.send(transport, lane, path, body, Route::Once).await
    }

    /// [`Self::post`] for a read, which the transport may send again on
    /// another member ([`Transport::post_read`]). The caller decides that
    /// `body` changes nothing in etcd. A stale token still causes at most
    /// one new authentication and one more read.
    pub(super) async fn post_read(
        &self,
        transport: &Transport,
        lane: Lane,
        path: &str,
        body: Vec<u8>,
    ) -> Result<Json, Failure> {
        self.send(transport, lane, path, body, Route::Read).await
    }

    async fn send(
        &self,
        transport: &Transport,
        lane: Lane,
        path: &str,
        body: Vec<u8>,
        how: Route,
    ) -> Result<Json, Failure> {
        let probe = how == Route::Probe;
        let post = |body: Vec<u8>, token: Option<Arc<str>>| async move {
            if how == Route::Read {
                transport
                    .post_read(lane, path, body, token.as_deref())
                    .await
            } else {
                transport.post(lane, path, body, token.as_deref()).await
            }
        };
        let token = self
            .token(transport, probe, EtcdAuthReason::Initial)
            .await?;
        match post(body.clone(), token.clone()).await {
            Err(failure) if self.retries(&failure, token.as_deref()) => {
                self.invalidate(token.as_deref()).await;
                let token = self
                    .token(transport, probe, EtcdAuthReason::StaleToken)
                    .await?;
                post(body, token).await.map_err(explain)
            }
            other => other.map_err(explain),
        }
    }

    /// Opens a watch stream with the current token, re-authenticating and
    /// retrying once on a stale token. Refused at once while fenced.
    /// Returns the stream and its endpoint; `after` is passed on to
    /// [`Transport::stream`].
    pub(super) async fn stream(
        &self,
        transport: &Transport,
        path: &str,
        body: Vec<u8>,
        after: Option<usize>,
    ) -> Result<(Incoming, usize), Failure> {
        let token = self
            .token(transport, false, EtcdAuthReason::Initial)
            .await?;
        match transport
            .stream(path, body.clone(), token.as_deref(), after)
            .await
        {
            Err(failure) if self.retries(&failure, token.as_deref()) => {
                self.invalidate(token.as_deref()).await;
                let token = self
                    .token(transport, false, EtcdAuthReason::StaleToken)
                    .await?;
                transport
                    .stream(path, body, token.as_deref(), after)
                    .await
                    .map_err(explain)
            }
            other => other.map_err(explain),
        }
    }

    /// Whether a request sent with `token` that failed this way is retried
    /// with a new token. A request sent without a token while
    /// authentication was taken as off retries only on "user name is
    /// empty": authentication is on now.
    fn retries(&self, failure: &Failure, token: Option<&str>) -> bool {
        if self.auth.mode() == EtcdAuthMode::None || !stale_token(failure) {
            return false;
        }
        if token.is_some() {
            return true;
        }
        let empty = matches!(failure, Failure::Status { message, .. } if empty_user(message));
        if empty {
            lock(&self.guard).expect_token();
        }
        empty
    }

    /// Forgets `used` if it is still the current token.
    async fn invalidate(&self, used: Option<&str>) {
        let mut slot = self.token.lock().await;
        if slot
            .as_ref()
            .is_some_and(|token| Some(&*token.value) == used)
        {
            *slot = None;
        }
    }

    /// The token to send: none in mode `none` or while authentication is
    /// accepted as off, else the current one, authenticating first when
    /// there is none. A probe passes the fence; nothing else does.
    /// `reason` says why a token is obtained when none is held, for the
    /// observer.
    async fn token(
        &self,
        transport: &Transport,
        probe: bool,
        reason: EtcdAuthReason,
    ) -> Result<Option<Arc<str>>, Failure> {
        {
            let guard = lock(&self.guard);
            if guard.fenced() && !probe {
                return Err(Failure::NotSent(FENCED.into()));
            }
            if guard.tokenless() {
                return Ok(None);
            }
        }
        let mut slot = self.token.lock().await;
        if let Some(token) = slot.as_ref() {
            return Ok(Some(Arc::clone(&token.value)));
        }
        match self.authenticate_for(transport, reason).await {
            Ok(token) => {
                let value = Arc::clone(&token.value);
                *slot = Some(token);
                lock(&self.guard).observe_enabled(None);
                Ok(Some(value))
            }
            Err(Refused::NotEnabled) => {
                let mut guard = lock(&self.guard);
                guard.observe_disabled();
                if guard.tokenless() {
                    Ok(None)
                } else {
                    Err(Failure::NotSent(FENCED.into()))
                }
            }
            Err(Refused::Failure(failure)) => Err(failure),
        }
    }

    /// [`Self::authenticate`], reported to the transport's observer with
    /// `reason`.
    async fn authenticate_for(
        &self,
        transport: &Transport,
        reason: EtcdAuthReason,
    ) -> Result<Token, Refused> {
        let result = self.authenticate(transport).await;
        if let Some(observer) = transport.observer() {
            let outcome = match &result {
                Ok(_) => EtcdAuthOutcome::Success,
                Err(Refused::NotEnabled) => EtcdAuthOutcome::NotEnabled,
                Err(Refused::Failure(Failure::Status { .. })) => EtcdAuthOutcome::Refused,
                Err(Refused::Failure(_)) => EtcdAuthOutcome::Failure,
            };
            observer.authentication(reason, outcome);
        }
        result
    }

    /// Authenticates with the password file's password, then with the last
    /// password etcd accepted if the file's is refused.
    async fn authenticate(&self, transport: &Transport) -> Result<Token, Refused> {
        let password = read_password(&self.auth)
            .map_err(|error| Refused::Failure(Failure::NotSent(error.to_string())))?;
        match self.authenticate_with(transport, &password).await {
            Ok(token) => {
                *lock(&self.previous_password) = Some(password);
                Ok(token)
            }
            Err(Refused::Failure(failure)) if bad_password(&failure) => {
                let previous = lock(&self.previous_password).clone();
                match previous {
                    Some(previous) if previous != password => {
                        self.authenticate_with(transport, &previous).await
                    }
                    _ => Err(Refused::Failure(failure)),
                }
            }
            Err(refused) => Err(refused),
        }
    }

    async fn authenticate_with(
        &self,
        transport: &Transport,
        password: &str,
    ) -> Result<Token, Refused> {
        let body = json!({"name": self.auth.user(), "password": password});
        let body = serde_json::to_vec(&body).expect("a JSON value always encodes");
        match transport
            .post(Lane::Lease, "/v3/auth/authenticate", body, None)
            .await
        {
            Ok(answer) => {
                let value = answer
                    .get("token")
                    .and_then(Json::as_str)
                    .filter(|token| !token.is_empty())
                    .ok_or_else(|| {
                        Refused::Failure(Failure::Sent(
                            "etcd answered an authentication without a token".into(),
                        ))
                    })?;
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |since| since.as_secs());
                let lifetime = token_lifetime_secs(value, now);
                Ok(Token {
                    value: Arc::from(value),
                    issued: Instant::now(),
                    refresh_after: Duration::from_secs(lifetime / 2),
                })
            }
            Err(Failure::Status { code: 9, .. }) => Err(Refused::NotEnabled),
            Err(Failure::Status { code, message }) => {
                Err(Refused::Failure(explain(Failure::Status {
                    code,
                    message: format!(
                        "etcd refused the authentication of user {:?}: {message}",
                        self.auth.user()
                    ),
                })))
            }
            Err(other) => Err(Refused::Failure(other)),
        }
    }

    /// Replaces the token once half its lifetime passed. A failed refresh
    /// keeps the current token, which may still be valid; "authentication
    /// is not enabled" is a disable.
    async fn refresh_if_due(&self, transport: &Transport) {
        let mut slot = self.token.lock().await;
        let due = slot
            .as_ref()
            .is_none_or(|token| token.issued.elapsed() >= token.refresh_after);
        if !due {
            return;
        }
        match self
            .authenticate_for(transport, EtcdAuthReason::Refresh)
            .await
        {
            Ok(token) => *slot = Some(token),
            Err(Refused::NotEnabled) => {
                lock(&self.guard).observe_disabled();
            }
            Err(Refused::Failure(_)) => {}
        }
    }

    /// The authentication probe of ADR 0035 decision 1: a count-only read
    /// of the rollback record without a token, then, if etcd refuses it
    /// because authentication is on, the same read with the token, which
    /// updates the node's copy of the record. Both go on the lease lane.
    /// A node whose user name and password etcd refuses gets
    /// [`AuthProbe::Refused`].
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Unavailable`] when a read got no answer or
    /// another refusal: the probe proves nothing either way.
    pub(super) async fn probe(&self, transport: &Transport) -> ControlPlaneResult<AuthProbe> {
        let tokenless = json!({"key": self.record_key, "count_only": true});
        if self.auth.mode() == EtcdAuthMode::None {
            // A node without credentials: one request tells whether etcd
            // accepts it at all.
            let tokenless = serde_json::to_vec(&tokenless).expect("a JSON value always encodes");
            return match transport
                .post(Lane::Lease, "/v3/kv/range", tokenless, None)
                .await
            {
                Ok(_) => Ok(AuthProbe::NotUsed),
                Err(Failure::Status { code: 3, message }) if empty_user(&message) => {
                    Err(ControlPlaneError::Invalid(AUTH_REQUIRED.to_owned()))
                }
                Err(failure) => Err(explain(failure).for_read()),
            };
        }
        let tokenless = serde_json::to_vec(&tokenless).expect("a JSON value always encodes");
        match transport
            .post(Lane::Lease, "/v3/kv/range", tokenless, None)
            .await
        {
            // A disabled cluster accepts a request without a token.
            Ok(_) => return Ok(lock(&self.guard).observe_disabled()),
            Err(Failure::Status { code: 3, message }) if empty_user(&message) => {}
            Err(failure) => return Err(explain(failure).for_read()),
        }
        lock(&self.guard).expect_token();
        let read = json!({"key": self.record_key});
        let read = serde_json::to_vec(&read).expect("a JSON value always encodes");
        // An authentication etcd refuses, for the first token or after the
        // current one was refused, reports the refusal.
        let answer = match self
            .send(transport, Lane::Lease, "/v3/kv/range", read, Route::Probe)
            .await
        {
            Err(failure) if bad_password(&failure) => return Ok(AuthProbe::Refused),
            other => other.map_err(Failure::for_read)?,
        };
        let rollback = kvs(&answer)?.first().is_some_and(|kv| kv.value == ROLLBACK);
        let outcome = lock(&self.guard).observe_enabled(Some(rollback));
        self.refresh_if_due(transport).await;
        Ok(outcome)
    }
}

/// How [`Authenticator::send`] sends a request.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Route {
    /// Once, as [`Transport::post`] does: writes and every other request.
    Once,
    /// As a read the transport may send again ([`Transport::post_read`]).
    Read,
    /// Once, as a probe of the authentication state, which works without a
    /// token while authentication is off.
    Probe,
}

/// The password in the password file, without a trailing line break.
fn read_password(auth: &EtcdAuth) -> Result<String, ControlPlaneError> {
    let Some(path) = auth.password_file() else {
        return Err(ControlPlaneError::Invalid(
            "etcd authentication needs a password file".into(),
        ));
    };
    let text = std::fs::read_to_string(path).map_err(|error| {
        ControlPlaneError::Invalid(format!(
            "cannot read the etcd password file {}: {error}",
            path.display()
        ))
    })?;
    let password = text.trim_end_matches(['\n', '\r']);
    if password.is_empty() {
        return Err(ControlPlaneError::Invalid(format!(
            "the etcd password file {} is empty",
            path.display()
        )));
    }
    Ok(password.to_owned())
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::io::Write as _;
    use std::path::PathBuf;

    use super::super::codec::base64_encode;
    use super::super::fake::{Reply, fixture, serve_with_token};
    use super::*;
    use crate::{ControlPlane, EtcdConfig, EtcdControlPlane, LeaseId};

    /// A scripted etcd with authentication: passwords it accepts, tokens
    /// it issued, and refusals queued for the next requests.
    #[derive(Debug, Default)]
    struct Fake {
        enabled: bool,
        passwords: Vec<String>,
        issued: Vec<String>,
        /// Tokens refused with code 16 from now on.
        revoked: Vec<String>,
        /// Refusals of the next non-authentication requests sent with a
        /// token.
        refusals: VecDeque<(u32, String)>,
        record: Option<String>,
        /// Authentications answered "not enabled" while requests are
        /// still refused without a token: etcd between a disable and the
        /// next request.
        authentication_off: bool,
        /// (path, token) of every request.
        log: Vec<(String, Option<String>)>,
    }

    type Shared = Arc<Mutex<Fake>>;

    fn refusal(code: u32, message: &str) -> Reply {
        Reply::Json(400, json!({"code": code, "message": message}).to_string())
    }

    fn handle(fake: &Shared, path: &str, body: &str, token: Option<&str>) -> Reply {
        let mut fake = lock(fake);
        fake.log.push((path.to_owned(), token.map(str::to_owned)));
        if path == "/v3/auth/authenticate" {
            if !fake.enabled || fake.authentication_off {
                return refusal(9, "etcdserver: authentication is not enabled");
            }
            let body: Json = serde_json::from_str(body).unwrap();
            let password = body["password"].as_str().unwrap().to_owned();
            if !fake.passwords.contains(&password) {
                return refusal(
                    3,
                    "etcdserver: authentication failed, invalid user ID or password",
                );
            }
            let token = format!("token{}.{}", fake.issued.len(), fake.issued.len());
            fake.issued.push(token.clone());
            return Reply::Json(200, json!({ "token": token }).to_string());
        }
        if fake.enabled {
            let Some(token) = token else {
                return refusal(3, "etcdserver: user name is empty");
            };
            if fake.revoked.iter().any(|revoked| revoked == token) {
                return refusal(16, "etcdserver: invalid auth token");
            }
            if let Some((code, message)) = fake.refusals.pop_front() {
                return refusal(code, &message);
            }
        }
        let kvs = match (&fake.record, body.contains("count_only")) {
            (Some(record), false) => json!([{
                "key": base64_encode(b"/k/admin/etcd-auth"),
                "value": base64_encode(record.as_bytes()),
                "mod_revision": "2",
            }]),
            _ => json!([]),
        };
        Reply::Json(
            200,
            json!({"header": {"revision": "3"}, "kvs": kvs, "TTL": "10"}).to_string(),
        )
    }

    async fn fake(enabled: bool, passwords: &[&str]) -> (Shared, String) {
        let shared: Shared = Arc::new(Mutex::new(Fake {
            enabled,
            passwords: passwords.iter().map(|&p| p.to_owned()).collect(),
            ..Fake::default()
        }));
        let handler = Arc::clone(&shared);
        let endpoint =
            serve_with_token(move |path, body, token| handle(&handler, path, body, token)).await;
        (shared, endpoint)
    }

    fn password_file(name: &str, text: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "knotrel-cluster-auth-{}-{name}",
            std::process::id()
        ));
        std::fs::File::create(&path)
            .unwrap()
            .write_all(text.as_bytes())
            .unwrap();
        path
    }

    fn client(endpoint: &str, auth: EtcdAuth) -> EtcdControlPlane {
        let mut config = EtcdConfig::new(
            vec![endpoint.to_owned()],
            fixture("ca.pem"),
            fixture("client.pem"),
            fixture("client-key.pem"),
        );
        config.prefix = "/k/".into();
        config.request_timeout = Duration::from_secs(5);
        EtcdControlPlane::connect_with_auth(config, auth).unwrap()
    }

    fn sent(fake: &Shared, path: &str) -> Vec<Option<String>> {
        lock(fake)
            .log
            .iter()
            .filter(|(sent, _)| sent == path)
            .map(|(_, token)| token.clone())
            .collect()
    }

    #[tokio::test]
    async fn requests_carry_one_token_and_retry_once_after_a_refusal() {
        let (fake, endpoint) = fake(true, &["secret"]).await;
        let file = password_file("one-token", "secret\n");
        let cp = client(&endpoint, EtcdAuth::password("n1", &file));
        cp.current_revision().await.unwrap();
        cp.keep_alive(LeaseId::new(5)).await.unwrap();
        // One authentication, its token on every request.
        assert_eq!(lock(&fake).issued, ["token0.0"]);
        let tokens = sent(&fake, "/v3/kv/range");
        assert_eq!(tokens, [Some("token0.0".to_owned())]);
        assert_eq!(
            sent(&fake, "/v3/lease/keepalive"),
            [Some("token0.0".to_owned())]
        );

        // A refused token (code 16): authenticate again, retry once.
        lock(&fake).revoked.push("token0.0".into());
        cp.current_revision().await.unwrap();
        assert_eq!(lock(&fake).issued.len(), 2);
        // The auth store changed (JWT), then the token was refused again:
        // one retry only, and the refusal is reported.
        for message in [
            "etcdserver: revision of auth store is old",
            "etcdserver: revision of auth store is old",
        ] {
            lock(&fake).refusals.push_back((3, message.into()));
        }
        assert!(cp.current_revision().await.is_err());
        assert_eq!(lock(&fake).issued.len(), 3);
        // Permission denied is not a token problem: no retry.
        lock(&fake)
            .refusals
            .push_back((7, "etcdserver: permission denied".into()));
        let error = cp.current_revision().await.unwrap_err();
        assert!(!error.may_have_applied(), "{error}");
        assert_eq!(lock(&fake).issued.len(), 3);
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn concurrent_requests_share_one_authentication() {
        let (fake, endpoint) = fake(true, &["secret"]).await;
        let file = password_file("concurrent", "secret");
        let cp = Arc::new(client(&endpoint, EtcdAuth::password("n1", &file)));
        let calls: Vec<_> = (0..8)
            .map(|_| {
                let cp = Arc::clone(&cp);
                tokio::spawn(async move { cp.current_revision().await })
            })
            .collect();
        for call in calls {
            call.await.unwrap().unwrap();
        }
        assert_eq!(lock(&fake).issued.len(), 1);
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn a_disable_without_a_rollback_record_fences_the_node() {
        let (fake, endpoint) = fake(true, &["secret"]).await;
        let file = password_file("fence", "secret");
        let cp = client(&endpoint, EtcdAuth::password("n1", &file));
        assert_eq!(
            cp.probe_auth().await.unwrap(),
            AuthProbe::Enabled { rollback: false }
        );
        // The probe's first read went without a token, the second with one.
        assert_eq!(
            sent(&fake, "/v3/kv/range"),
            [None, Some("token0.0".to_owned())]
        );

        lock(&fake).enabled = false;
        assert_eq!(cp.probe_auth().await.unwrap(), AuthProbe::Disabled);
        let before = lock(&fake).log.len();
        // Nothing but probes is sent: keep-alives included.
        let error = cp.keep_alive(LeaseId::new(5)).await.unwrap_err();
        assert!(error.to_string().contains("rollback record"), "{error}");
        assert!(!error.may_have_applied());
        assert!(cp.current_revision().await.is_err());
        assert!(
            cp.watch(crate::WatchScope::All, crate::Revision::ZERO)
                .await
                .is_err()
        );
        assert_eq!(lock(&fake).log.len(), before);
        assert_eq!(cp.probe_auth().await.unwrap(), AuthProbe::Disabled);

        // On again: the next probe lifts the fence.
        lock(&fake).enabled = true;
        assert_eq!(
            cp.probe_auth().await.unwrap(),
            AuthProbe::Enabled { rollback: false }
        );
        cp.keep_alive(LeaseId::new(5)).await.unwrap();
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn a_rollback_record_read_while_on_makes_the_disable_expected() {
        let (fake, endpoint) = fake(true, &["secret"]).await;
        let file = password_file("rollback", "secret");
        let cp = client(&endpoint, EtcdAuth::password("n1", &file));
        lock(&fake).record = Some("rollback".into());
        assert_eq!(
            cp.probe_auth().await.unwrap(),
            AuthProbe::Enabled { rollback: true }
        );
        lock(&fake).enabled = false;
        assert_eq!(cp.probe_auth().await.unwrap(), AuthProbe::RolledBack);
        // The node continues, without a token.
        cp.current_revision().await.unwrap();
        assert_eq!(sent(&fake, "/v3/kv/range").last(), Some(&None));

        // A record found while authentication is off is never trusted.
        let (fake, endpoint) = super::tests::fake(false, &["secret"]).await;
        lock(&fake).record = Some("rollback".into());
        let cp = client(&endpoint, EtcdAuth::password("n1", &file));
        assert_eq!(cp.probe_auth().await.unwrap(), AuthProbe::Disabled);
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn transition_works_without_a_token_until_authentication_is_on() {
        let (fake, endpoint) = fake(false, &["secret"]).await;
        let file = password_file("transition", "secret");
        let cp = client(&endpoint, EtcdAuth::transition("n1", &file, false));
        // Authentication is not enabled: no token.
        cp.current_revision().await.unwrap();
        assert_eq!(cp.probe_auth().await.unwrap(), AuthProbe::Migrating);
        assert!(sent(&fake, "/v3/kv/range").iter().all(Option::is_none));

        // The operator enables it: the next request is refused for want of
        // a token, authenticates and is retried with one.
        lock(&fake).enabled = true;
        cp.current_revision().await.unwrap();
        assert_eq!(
            sent(&fake, "/v3/kv/range").last(),
            Some(&Some("token0.0".to_owned()))
        );
        assert_eq!(
            cp.probe_auth().await.unwrap(),
            AuthProbe::Enabled { rollback: false }
        );
        // From now on it behaves as `password`.
        lock(&fake).enabled = false;
        assert_eq!(cp.probe_auth().await.unwrap(), AuthProbe::Disabled);

        // A node that already authenticated before a restart, too.
        let cp = client(&endpoint, EtcdAuth::transition("n1", &file, true));
        assert_eq!(cp.probe_auth().await.unwrap(), AuthProbe::Disabled);
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn a_password_node_that_finds_authentication_off_refuses_to_work() {
        let (_fake, endpoint) = fake(false, &["secret"]).await;
        let file = password_file("off", "secret");
        let cp = client(&endpoint, EtcdAuth::password("n1", &file));
        // Code 9 from the authentication is the second signal.
        let error = cp.current_revision().await.unwrap_err();
        assert!(error.to_string().contains("rollback record"), "{error}");
        assert!(cp.current_revision().await.is_err());
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn a_rotated_password_falls_back_to_the_previous_one() {
        let (fake, endpoint) = fake(true, &["old"]).await;
        let file = password_file("rotation", "old\n");
        let cp = client(&endpoint, EtcdAuth::password("n1", &file));
        cp.current_revision().await.unwrap();
        // The file changes first; etcd still has the old password.
        std::fs::write(&file, "new\n").unwrap();
        let first = lock(&fake).issued[0].clone();
        lock(&fake).revoked.push(first);
        cp.current_revision().await.unwrap();
        assert_eq!(lock(&fake).issued.len(), 2);
        // Then `etcdctl user passwd`: the old password and tokens go.
        let second = lock(&fake).issued[1].clone();
        {
            let mut fake = lock(&fake);
            fake.passwords = vec!["new".into()];
            fake.revoked.push(second);
        }
        cp.current_revision().await.unwrap();
        // A wrong password with nothing to fall back on is reported,
        // never with the password in it.
        std::fs::write(&file, "wrong").unwrap();
        let cp = client(&endpoint, EtcdAuth::password("n1", &file));
        let error = cp.current_revision().await.unwrap_err().to_string();
        assert!(error.contains("authentication of user \"n1\""), "{error}");
        assert!(!error.contains("wrong"), "{error}");
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn tokens_are_refreshed_by_the_probe_after_half_their_lifetime() {
        let (fake, endpoint) = fake(true, &["secret"]).await;
        let file = password_file("refresh", "secret");
        let cp = client(&endpoint, EtcdAuth::password("n1", &file));
        cp.probe_auth().await.unwrap();
        assert_eq!(lock(&fake).issued.len(), 1);
        cp.probe_auth().await.unwrap();
        assert_eq!(lock(&fake).issued.len(), 1);
        // Half the lifetime passed.
        cp.auth.token.lock().await.as_mut().unwrap().refresh_after = Duration::ZERO;
        cp.probe_auth().await.unwrap();
        assert_eq!(lock(&fake).issued.len(), 2);
        // A refresh that fails keeps the token, which may still be valid.
        cp.auth.token.lock().await.as_mut().unwrap().refresh_after = Duration::ZERO;
        std::fs::remove_file(&file).unwrap();
        cp.probe_auth().await.unwrap();
        assert_eq!(lock(&fake).issued.len(), 2);
        assert!(cp.auth.token.lock().await.is_some());
        std::fs::write(&file, "secret").unwrap();
        // A refresh that finds authentication off is a disable.
        cp.auth.token.lock().await.as_mut().unwrap().refresh_after = Duration::ZERO;
        lock(&fake).authentication_off = true;
        let _ = cp.probe_auth().await;
        assert_eq!(lock(&fake).issued.len(), 2);
        assert!(cp.auth.fenced());
        let _ = std::fs::remove_file(file);
    }

    /// Records every reported authentication.
    #[derive(Debug, Default)]
    struct Authentications(Mutex<Vec<(EtcdAuthReason, EtcdAuthOutcome)>>);

    impl crate::EtcdObserver for Authentications {
        fn request(&self, _: crate::EtcdRpc, _: crate::EtcdOutcome, _: Duration) {}

        fn authentication(&self, reason: EtcdAuthReason, outcome: EtcdAuthOutcome) {
            lock(&self.0).push((reason, outcome));
        }
    }

    #[tokio::test]
    async fn authentications_are_reported_with_their_reason_and_outcome() {
        let (fake, endpoint) = fake(true, &["secret"]).await;
        let file = password_file("observed", "secret");
        let seen = Arc::new(Authentications::default());
        let cp = client(&endpoint, EtcdAuth::password("n1", &file))
            .with_observer(Arc::clone(&seen) as Arc<dyn crate::EtcdObserver>);
        cp.current_revision().await.unwrap();
        // A refused token: authenticate again for the retry.
        lock(&fake).revoked.push("token0.0".into());
        cp.current_revision().await.unwrap();
        // Half the lifetime passed: the probe refreshes the token; then
        // etcd refuses every password, then authentication is off, then
        // the password file cannot be read.
        cp.auth.token.lock().await.as_mut().unwrap().refresh_after = Duration::ZERO;
        cp.probe_auth().await.unwrap();
        cp.auth.token.lock().await.as_mut().unwrap().refresh_after = Duration::ZERO;
        lock(&fake).passwords.clear();
        cp.probe_auth().await.unwrap();
        cp.auth.token.lock().await.as_mut().unwrap().refresh_after = Duration::ZERO;
        lock(&fake).authentication_off = true;
        let _ = cp.probe_auth().await;
        std::fs::remove_file(&file).unwrap();
        cp.auth.token.lock().await.take();
        lock(&fake).authentication_off = false;
        let _ = cp.auth.refresh_if_due(&cp.transport).await;
        use EtcdAuthOutcome as O;
        use EtcdAuthReason as R;
        assert_eq!(
            *lock(&seen.0),
            [
                (R::Initial, O::Success),
                (R::StaleToken, O::Success),
                (R::Refresh, O::Success),
                (R::Refresh, O::Refused),
                (R::Refresh, O::NotEnabled),
                (R::Refresh, O::Failure),
            ]
        );
    }

    #[tokio::test]
    async fn a_probe_reports_a_refused_password_and_changes_nothing() {
        let (fake, endpoint) = fake(true, &["right"]).await;
        let file = password_file("refused", "wrong\n");
        let cp = client(&endpoint, EtcdAuth::password("n1", &file));
        assert_eq!(cp.probe_auth().await.unwrap(), AuthProbe::Refused);
        assert!(!AuthProbe::Refused.stops_the_node());
        assert!(!cp.auth.fenced());
        // The tokened read is not sent without a token.
        assert_eq!(sent(&fake, "/v3/kv/range"), [None]);
        // Once the file holds the right password, the next probe passes.
        std::fs::write(&file, "right\n").unwrap();
        assert_eq!(
            cp.probe_auth().await.unwrap(),
            AuthProbe::Enabled { rollback: false }
        );
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn probes_without_an_answer_prove_nothing() {
        // Only the tokenless read is sent: it gets no useful answer.
        let endpoint = serve_with_token(|_, _, _| refusal(14, "etcdserver: no leader")).await;
        let file = password_file("unknown", "secret");
        let cp = client(&endpoint, EtcdAuth::password("n1", &file));
        assert!(cp.probe_auth().await.is_err());
        assert!(!cp.auth.fenced());
        // Without authentication, no answer proves nothing either.
        let none = client(&endpoint, EtcdAuth::none());
        assert!(matches!(
            none.probe_auth().await,
            Err(ControlPlaneError::Unavailable(_))
        ));
        // etcd with authentication on refuses a node without credentials.
        let on = serve_with_token(|_, _, _| refusal(3, "etcdserver: user name is empty")).await;
        let none = client(&on, EtcdAuth::none());
        assert!(matches!(
            none.probe_auth().await,
            Err(ControlPlaneError::Invalid(message)) if message == AUTH_REQUIRED
        ));
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn watches_retry_with_a_new_token_and_deliver_nothing_once_fenced() {
        let (fake, endpoint) = fake(true, &["secret"]).await;
        let file = password_file("watch", "secret");
        let cp = client(&endpoint, EtcdAuth::password("n1", &file));
        cp.current_revision().await.unwrap();
        let first = lock(&fake).issued[0].clone();
        lock(&fake).revoked.push(first);
        let mut watch = cp
            .watch(crate::WatchScope::Catalog, crate::Revision::ZERO)
            .await
            .unwrap();
        assert_eq!(
            sent(&fake, "/v3/watch"),
            [Some("token0.0".to_owned()), Some("token1.1".to_owned())]
        );
        // Authentication goes off: the probe fences the node, and the
        // open watch delivers nothing more.
        lock(&fake).enabled = false;
        assert_eq!(cp.probe_auth().await.unwrap(), AuthProbe::Disabled);
        assert_eq!(
            watch.next().await.unwrap_err(),
            ControlPlaneError::Unavailable(FENCED.to_owned())
        );
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn a_tokenless_request_retries_only_when_authentication_is_on() {
        let (_fake, endpoint) = fake(false, &["secret"]).await;
        let file = password_file("tokenless", "secret");
        let cp = client(&endpoint, EtcdAuth::transition("n1", &file, false));
        let stale = Failure::Status {
            code: 16,
            message: "etcdserver: invalid auth token".into(),
        };
        assert!(!cp.auth.retries(&stale, None));
        assert!(cp.auth.retries(&stale, Some("token")));
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn failed_authentications_are_reported() {
        let file = password_file("failures", "secret");
        // An answer without a token.
        // Only the authentication is sent: it fails.
        let endpoint = serve_with_token(|_, _, _| Reply::Json(200, "{}".into())).await;
        let cp = client(&endpoint, EtcdAuth::password("n1", &file));
        let error = cp.current_revision().await.unwrap_err().to_string();
        assert!(error.contains("without a token"), "{error}");
        // No answer at all.
        let endpoint = serve_with_token(|_, _, _| Reply::Close).await;
        let cp = client(&endpoint, EtcdAuth::password("n1", &file));
        assert!(cp.current_revision().await.is_err());
        // A token that cannot be sent in a header.
        let endpoint = serve_with_token(|_, _, _| {
            Reply::Json(200, json!({"token": "bad\ntoken"}).to_string())
        })
        .await;
        let cp = client(&endpoint, EtcdAuth::password("n1", &file));
        let error = cp.current_revision().await.unwrap_err().to_string();
        assert!(error.contains("not a valid header value"), "{error}");
        // A password file that went away.
        let (_fake, endpoint) = fake(true, &["secret"]).await;
        let gone = password_file("gone", "secret");
        let cp = client(&endpoint, EtcdAuth::password("n1", &gone));
        std::fs::remove_file(&gone).unwrap();
        let error = cp.current_revision().await.unwrap_err().to_string();
        assert!(
            error.contains("cannot read the etcd password file"),
            "{error}"
        );
        // Without a password file there is nothing to read.
        let error = read_password(&EtcdAuth::none()).unwrap_err().to_string();
        assert!(error.contains("needs a password file"), "{error}");
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn a_certificate_with_a_common_name_is_explained() {
        let endpoint = serve_with_token(|_, _, _| {
            refusal(
                14,
                "CommonName of client sending a request against gateway will be ignored",
            )
        })
        .await;
        let cp = client(&endpoint, EtcdAuth::none());
        let error = cp.current_revision().await.unwrap_err().to_string();
        assert!(error.contains("without a common name"), "{error}");
    }

    #[test]
    fn password_files_are_checked_when_connecting() {
        let config = EtcdConfig::new(
            vec!["https://127.0.0.1:1".into()],
            fixture("ca.pem"),
            fixture("client.pem"),
            fixture("client-key.pem"),
        );
        let empty = password_file("empty", "\n");
        for (auth, what) in [
            (
                EtcdAuth::password("n1", "/nonexistent/knotrel-pw"),
                "cannot read",
            ),
            (EtcdAuth::password("n1", &empty), "is empty"),
            (EtcdAuth::password("", &empty), "user name"),
        ] {
            let error = EtcdControlPlane::connect_with_auth(config.clone(), auth).unwrap_err();
            assert!(error.to_string().contains(what), "{error}");
        }
        let file = password_file("debug", "hunter2");
        let auth = Authenticator::new(EtcdAuth::password("n1", &file), "/k/").unwrap();
        let debug = format!("{auth:?}");
        assert!(
            debug.contains("n1") && !debug.contains("hunter2"),
            "{debug}"
        );
        for path in [empty, file] {
            let _ = std::fs::remove_file(path);
        }
    }
}
