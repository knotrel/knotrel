//! Per-node etcd authentication: settings, probe outcomes and the state
//! machine that decides when a node must stop writing
//! ([ADR 0035](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md)).

use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use crate::error::ControlPlaneError;

/// How a node authenticates to etcd (`KNOTREL_CLUSTER_ETCD_AUTH`).
///
/// ```
/// use knotrel_cluster::EtcdAuthMode;
///
/// assert_eq!("transition".parse::<EtcdAuthMode>()?, EtcdAuthMode::Transition);
/// assert_eq!(EtcdAuthMode::default(), EtcdAuthMode::None);
/// assert!("token".parse::<EtcdAuthMode>().is_err());
/// # Ok::<(), knotrel_cluster::ControlPlaneError>(())
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum EtcdAuthMode {
    /// No etcd user: requests carry no token, as in 1.7 (the default).
    #[default]
    None,
    /// The node authenticates as its etcd user and sends a token with every
    /// request. Authentication turned off without a rollback record stops
    /// the node.
    Password,
    /// Migration mode: like [`Self::Password`], except that while etcd
    /// answers that authentication is not enabled the node works without a
    /// token. Once it has authenticated it behaves as `Password`.
    Transition,
}

impl EtcdAuthMode {
    /// The mode's name: `none`, `password` or `transition`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Password => "password",
            Self::Transition => "transition",
        }
    }
}

impl fmt::Display for EtcdAuthMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for EtcdAuthMode {
    type Err = ControlPlaneError;

    /// Parses `none`, `password` or `transition`.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] for any other text.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "none" => Ok(Self::None),
            "password" => Ok(Self::Password),
            "transition" => Ok(Self::Transition),
            other => Err(ControlPlaneError::Invalid(format!(
                "unknown etcd authentication mode {other:?}: expected none, password or transition"
            ))),
        }
    }
}

/// The etcd authentication of one node: its mode, its etcd user (the node
/// identifier) and the file that holds its password.
///
/// ```
/// use knotrel_cluster::{EtcdAuth, EtcdAuthMode};
///
/// let auth = EtcdAuth::password("n1", "/etc/knotrel/etcd-password");
/// assert_eq!(auth.mode(), EtcdAuthMode::Password);
/// assert_eq!(auth.user(), "n1");
/// assert_eq!(EtcdAuth::none().mode(), EtcdAuthMode::None);
/// // A transition node that already authenticated behaves as `password`.
/// let seen = EtcdAuth::transition("n1", "/etc/knotrel/etcd-password", true);
/// assert!(seen.seen_enabled());
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EtcdAuth {
    mode: EtcdAuthMode,
    user: String,
    password_file: Option<PathBuf>,
    seen_enabled: bool,
}

impl Default for EtcdAuth {
    fn default() -> Self {
        Self::none()
    }
}

impl EtcdAuth {
    /// No authentication ([`EtcdAuthMode::None`]).
    #[must_use]
    pub fn none() -> Self {
        Self {
            mode: EtcdAuthMode::None,
            user: String::new(),
            password_file: None,
            seen_enabled: false,
        }
    }

    /// Authentication as etcd user `user` with the password in
    /// `password_file` ([`EtcdAuthMode::Password`]).
    #[must_use]
    pub fn password(user: impl Into<String>, password_file: impl Into<PathBuf>) -> Self {
        Self {
            mode: EtcdAuthMode::Password,
            user: user.into(),
            password_file: Some(password_file.into()),
            seen_enabled: false,
        }
    }

    /// Migration mode ([`EtcdAuthMode::Transition`]). `seen_enabled` is
    /// whether this node already authenticated once (recorded in its data
    /// directory): it then behaves as [`EtcdAuthMode::Password`].
    #[must_use]
    pub fn transition(
        user: impl Into<String>,
        password_file: impl Into<PathBuf>,
        seen_enabled: bool,
    ) -> Self {
        Self {
            mode: EtcdAuthMode::Transition,
            user: user.into(),
            password_file: Some(password_file.into()),
            seen_enabled,
        }
    }

    /// The mode.
    #[must_use]
    pub fn mode(&self) -> EtcdAuthMode {
        self.mode
    }

    /// The etcd user (empty for [`EtcdAuthMode::None`]).
    #[must_use]
    pub fn user(&self) -> &str {
        &self.user
    }

    /// The password file, unless the mode is [`EtcdAuthMode::None`].
    #[must_use]
    pub fn password_file(&self) -> Option<&Path> {
        self.password_file.as_deref()
    }

    /// Whether a transition node already authenticated once.
    #[must_use]
    pub fn seen_enabled(&self) -> bool {
        self.seen_enabled
    }
}

/// What one authentication probe found
/// ([`ControlPlane::probe_auth`](crate::ControlPlane::probe_auth)).
///
/// ```
/// use knotrel_cluster::AuthProbe;
///
/// assert!(AuthProbe::Disabled.stops_the_node());
/// assert!(!AuthProbe::Enabled { rollback: false }.stops_the_node());
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthProbe {
    /// The node uses no etcd authentication ([`EtcdAuthMode::None`]): there
    /// is nothing to probe.
    NotUsed,
    /// Authentication is on and the node holds a valid token. `rollback` is
    /// whether the rollback record (`<prefix>admin/etcd-auth`) says
    /// `rollback`.
    Enabled {
        /// Whether root wrote the rollback record.
        rollback: bool,
    },
    /// A transition node found authentication off: it works without a
    /// token until it can authenticate.
    Migrating,
    /// Authentication was turned off after a rollback record the node read
    /// while it was still on: the node continues without a token.
    RolledBack,
    /// Authentication was turned off without a rollback record. The control
    /// plane refuses every request except probes until a probe finds
    /// authentication on again: the node must stop serving.
    Disabled,
    /// Authentication is on, but etcd refused the node's user name and
    /// password: a wrong password file, or a user that root deleted or
    /// whose password root changed. The node's requests fail until it
    /// authenticates again; the cluster's authentication did not change.
    Refused,
}

impl AuthProbe {
    /// Whether the node must stop serving and writing.
    #[must_use]
    pub fn stops_the_node(self) -> bool {
        self == Self::Disabled
    }
}

/// Where a node stands with etcd authentication.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    /// Nothing observed yet.
    Unknown,
    /// Authentication is on.
    On,
    /// Transition mode with authentication off.
    Migrating,
    /// Turned off after a rollback record.
    RolledBack,
    /// Turned off unexpectedly: the node writes nothing.
    Fenced,
}

/// The decisions of ADR 0035 decision 1 on what a node observed, shared by
/// the etcd and in-memory control planes.
///
/// # Invariants
///
/// - `Fenced` is entered only from an observation that authentication is
///   off, in a mode other than `none`, without a rollback record read while
///   authentication was on (and not in transition mode before the node
///   ever authenticated);
/// - it is left only through an observation that authentication is on;
/// - a rollback record counts only when read with a token (authentication
///   on): a record found while authentication is off is never trusted.
#[derive(Debug)]
pub(crate) struct AuthGuard {
    mode: EtcdAuthMode,
    seen: bool,
    phase: Phase,
    rollback_record: bool,
}

impl AuthGuard {
    pub(crate) fn new(mode: EtcdAuthMode, seen: bool) -> Self {
        Self {
            mode,
            seen,
            phase: Phase::Unknown,
            rollback_record: false,
        }
    }

    pub(crate) fn mode(&self) -> EtcdAuthMode {
        self.mode
    }

    pub(crate) fn phase(&self) -> Phase {
        self.phase
    }

    /// Whether requests other than probes must be refused.
    pub(crate) fn fenced(&self) -> bool {
        self.phase == Phase::Fenced
    }

    /// Whether requests go without a token: in mode `none`, and while
    /// authentication is off and accepted as such.
    pub(crate) fn tokenless(&self) -> bool {
        self.mode == EtcdAuthMode::None
            || matches!(self.phase, Phase::Migrating | Phase::RolledBack)
    }

    /// etcd refused a request without a token because authentication is
    /// on: the next request authenticates. A fenced node stays fenced until
    /// [`Self::observe_enabled`].
    pub(crate) fn expect_token(&mut self) {
        if matches!(self.phase, Phase::Migrating | Phase::RolledBack) {
            self.phase = Phase::Unknown;
        }
    }

    /// Authentication is on. `record` is the rollback record as read with a
    /// token, when it was read.
    pub(crate) fn observe_enabled(&mut self, record: Option<bool>) -> AuthProbe {
        if self.mode == EtcdAuthMode::None {
            return AuthProbe::NotUsed;
        }
        self.seen = true;
        if let Some(rollback) = record {
            self.rollback_record = rollback;
        }
        self.phase = Phase::On;
        AuthProbe::Enabled {
            rollback: self.rollback_record,
        }
    }

    /// Authentication is off: etcd answered a request without a token, or
    /// answered an authentication with "authentication is not enabled".
    pub(crate) fn observe_disabled(&mut self) -> AuthProbe {
        match self.mode {
            EtcdAuthMode::None => AuthProbe::NotUsed,
            EtcdAuthMode::Transition if !self.seen => {
                self.phase = Phase::Migrating;
                AuthProbe::Migrating
            }
            _ if self.phase == Phase::RolledBack || self.rollback_record => {
                self.phase = Phase::RolledBack;
                AuthProbe::RolledBack
            }
            _ => {
                self.phase = Phase::Fenced;
                AuthProbe::Disabled
            }
        }
    }
}

/// The lifetime assumed for a simple token: etcd's default
/// `--auth-token-ttl` of 300 seconds. A simple token is extended by use, so
/// a refresh at half of it is early rather than late.
pub(crate) const SIMPLE_TOKEN_LIFETIME_SECS: u64 = 300;

/// The lifetime of a token issued at `now_unix` (seconds since the Unix
/// epoch): from a JWT's `exp` claim, else [`SIMPLE_TOKEN_LIFETIME_SECS`].
/// Clamped to 10 seconds .. 1 day, so a clock skew between the node and
/// etcd can neither make the node refresh in a loop nor never.
pub(crate) fn token_lifetime_secs(token: &str, now_unix: u64) -> u64 {
    let exp = jwt_exp(token);
    exp.map_or(SIMPLE_TOKEN_LIFETIME_SECS, |exp| {
        exp.saturating_sub(now_unix)
    })
    .clamp(10, 86_400)
}

/// The `exp` claim of a JWT (`header.payload.signature`, base64url), if
/// `token` is one.
fn jwt_exp(token: &str) -> Option<u64> {
    let mut parts = token.split('.');
    let (_, payload, _) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let standard: String = payload
        .chars()
        .map(|c| match c {
            '-' => '+',
            '_' => '/',
            other => other,
        })
        .collect();
    let bytes = crate::etcd::base64_decode(&standard)?;
    let claims: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    claims.get("exp")?.as_u64()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn modes_parse_and_print() {
        for mode in [
            EtcdAuthMode::None,
            EtcdAuthMode::Password,
            EtcdAuthMode::Transition,
        ] {
            assert_eq!(mode.to_string().parse::<EtcdAuthMode>().unwrap(), mode);
        }
        assert!("Password".parse::<EtcdAuthMode>().is_err());
        assert_eq!(EtcdAuth::default(), EtcdAuth::none());
        let auth = EtcdAuth::transition("n1", "/p", false);
        assert_eq!(auth.password_file(), Some(Path::new("/p")));
        assert!(!auth.seen_enabled());
        assert_eq!(EtcdAuth::none().password_file(), None);
    }

    #[test]
    fn an_unexpected_disable_fences_and_a_rollback_record_does_not() {
        let mut guard = AuthGuard::new(EtcdAuthMode::Password, false);
        assert!(!guard.tokenless());
        // Off at startup, with no record read while on: fenced.
        assert_eq!(guard.observe_disabled(), AuthProbe::Disabled);
        assert!(guard.fenced());
        // On again: unfenced.
        assert_eq!(
            guard.observe_enabled(Some(false)),
            AuthProbe::Enabled { rollback: false }
        );
        assert!(!guard.fenced());
        // The record read while on makes the disable expected.
        assert_eq!(
            guard.observe_enabled(Some(true)),
            AuthProbe::Enabled { rollback: true }
        );
        assert_eq!(guard.observe_disabled(), AuthProbe::RolledBack);
        assert!(guard.tokenless() && !guard.fenced());
        assert_eq!(guard.observe_disabled(), AuthProbe::RolledBack);
        // A record deleted before the disable cancels the rollback.
        guard.observe_enabled(Some(false));
        assert_eq!(guard.observe_disabled(), AuthProbe::Disabled);
        // An observation without a record keeps the last one read.
        guard.observe_enabled(Some(true));
        guard.observe_enabled(None);
        assert_eq!(guard.observe_disabled(), AuthProbe::RolledBack);
    }

    #[test]
    fn transition_works_without_a_token_until_it_authenticates() {
        let mut guard = AuthGuard::new(EtcdAuthMode::Transition, false);
        assert_eq!(guard.observe_disabled(), AuthProbe::Migrating);
        assert!(guard.tokenless());
        assert_eq!(guard.phase(), Phase::Migrating);
        guard.observe_enabled(None);
        assert_eq!(guard.phase(), Phase::On);
        // Seen once: from now on an unexpected disable fences.
        assert_eq!(guard.observe_disabled(), AuthProbe::Disabled);
        let mut seen = AuthGuard::new(EtcdAuthMode::Transition, true);
        assert_eq!(seen.observe_disabled(), AuthProbe::Disabled);
        let mut none = AuthGuard::new(EtcdAuthMode::None, false);
        assert_eq!(none.observe_disabled(), AuthProbe::NotUsed);
        assert_eq!(none.observe_enabled(None), AuthProbe::NotUsed);
        assert!(none.tokenless() && !none.fenced());
        assert_eq!(none.mode(), EtcdAuthMode::None);
    }

    #[test]
    fn token_lifetimes_come_from_the_jwt_or_the_simple_default() {
        // {"alg":"none"} . {"exp":1000,"username":"n1"} . sig
        let payload = crate::etcd::base64_encode(br#"{"exp":1000,"username":"n1"}"#)
            .replace('+', "-")
            .replace('/', "_")
            .trim_end_matches('=')
            .to_owned();
        let jwt = format!("eyJhbGciOiJub25lIn0.{payload}.c2ln");
        assert_eq!(token_lifetime_secs(&jwt, 700), 300);
        assert_eq!(token_lifetime_secs(&jwt, 400), 600);
        // Clamped: an expired or far-future claim.
        assert_eq!(token_lifetime_secs(&jwt, 2000), 10);
        assert_eq!(token_lifetime_secs(&jwt, 0), 1000);
        // base64url digits that differ from standard base64: `-` and `_`.
        // {"exp":1000000100,"k":"~~~?"}
        let url_safe = "eyJhbGciOiJub25lIn0.eyJleHAiOjEwMDAwMDAxMDAsImsiOiJ-fn4_In0.c2ln";
        assert_eq!(token_lifetime_secs(url_safe, 1_000_000_000), 100);
        // A simple token: `<random>.<index>`.
        assert_eq!(
            token_lifetime_secs("AbCdEf.42", 0),
            SIMPLE_TOKEN_LIFETIME_SECS
        );
        assert_eq!(
            token_lifetime_secs("a.!!!.c", 0),
            SIMPLE_TOKEN_LIFETIME_SECS
        );
        assert_eq!(
            token_lifetime_secs("a.b.c.d", 0),
            SIMPLE_TOKEN_LIFETIME_SECS
        );
    }
}
