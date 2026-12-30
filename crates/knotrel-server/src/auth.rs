//! Optional authentication and authorization extension (experimental, new in 1.3).
//!
//! Knotrel itself has no credentials. This module defines how a request
//! becomes a [`Principal`] (an [`Authenticator`]) and whether that principal
//! may perform an [`Action`] on a [`Resource`] (an [`Authorizer`]), following
//! [ADR 0017](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0017-authentication-and-trust-boundary.md).
//!
//! **The default keeps the behavior of earlier releases:** with
//! [`Authentication::none`] (the default of [`crate::ServerConfig`]) no check
//! is installed, identity headers are never read and every request is served
//! as before. The supported exposures stay loopback, a trusted network and a
//! gateway; untrusted exposure stays unsupported even with an extension
//! installed.
//!
//! # Gateway-verified identity
//!
//! The first implementation, [`GatewayIdentity`] (`KNOTREL_AUTH=gateway-identity`),
//! trusts an identity that a gateway has already verified and forwards in
//! three request headers:
//!
//! | Header | Required | Value |
//! | --- | --- | --- |
//! | `X-Knotrel-Auth-Subject` | yes | 1–256 bytes of printable ASCII, no leading or trailing space |
//! | `X-Knotrel-Auth-Tenant` | no | a [`TenantId`] |
//! | `X-Knotrel-Auth-Roles` | no | comma-separated role names (see [`Action::as_str`]), at most 16 |
//!
//! Every header name starting with [`IDENTITY_HEADER_PREFIX`] is reserved. A
//! missing subject, a malformed value, a header sent more than once, an
//! unknown role or any other header with the reserved prefix answers 401
//! `unauthenticated`. Each role grants exactly the action of the same name
//! ([`RoleAuthorizer`]); a missing role answers 403 `forbidden`. The role
//! `cluster-admin` exists only in cluster mode: without it the server's
//! gateway identity treats it as an unknown role, as in 1.4.
//!
//! Two deployment conditions keep a client from forging an identity, and both
//! are **requirements**: the gateway strips or overwrites every identity
//! header on every forwarded request, and only the gateway (trusted peers)
//! can reach the listener. [`GatewayIdentity::with_trusted_peers`] adds an
//! optional peer allowlist as defense in depth; it does not replace either
//! condition.
//!
//! ```rust
//! use knotrel_server::ServerConfig;
//! use knotrel_server::auth::{Authentication, GatewayIdentity, PeerRange};
//!
//! let gateway: PeerRange = "10.0.0.5".parse()?;
//! let config = ServerConfig::default().with_authentication(Authentication::gateway_identity(
//!     GatewayIdentity::new().with_trusted_peers(vec![gateway]),
//! ));
//! assert_eq!(config.authentication().mode(), Some("gateway-identity"));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! # Client certificates
//!
//! [`ClientCertificates`] (`KNOTREL_AUTH=client-certificate`, experimental,
//! new in 1.9) needs no gateway: the client proves who it is in the TLS
//! handshake of [`crate::ServerConfig::with_tls`], and a file maps its
//! certificate to a subject, a tenant and roles
//! ([ADR 0055](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0055-client-certificate-identity.md)).
//! A request with an identity header is refused there.
//!
//! See the [HTTP API documentation](https://github.com/knotrel/knotrel/blob/main/docs/http-api.md#authentication-opt-in)
//! for the wire contract and the
//! [deployment guide](https://github.com/knotrel/knotrel/blob/main/docs/deployment.md#gateway-verified-identity)
//! for the gateway configuration.

use crate::abuse::AuditSlot;
use crate::api::{ErrorCode, Route, error_response};
pub use crate::client_certificates::ClientCertificates;
use crate::client_certificates::PeerCertificate;
use axum::{
    extract::{MatchedPath, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header::WWW_AUTHENTICATE},
    middleware::Next,
    response::Response,
};
use std::{
    error::Error,
    fmt,
    net::{IpAddr, SocketAddr},
    panic::RefUnwindSafe,
    str::FromStr,
    sync::Arc,
};

/// Prefix reserved for identity headers set by a trusted gateway
/// (lowercase; HTTP field names are case-insensitive).
pub const IDENTITY_HEADER_PREFIX: &str = "x-knotrel-auth-";
/// Header carrying the authenticated subject.
pub const SUBJECT_HEADER: &str = "x-knotrel-auth-subject";
/// Header carrying the principal's tenant, if any.
pub const TENANT_HEADER: &str = "x-knotrel-auth-tenant";
/// Header carrying the principal's comma-separated roles.
pub const ROLES_HEADER: &str = "x-knotrel-auth-roles";

/// Largest accepted subject, in bytes.
const MAX_SUBJECT_BYTES: usize = 256;
/// Largest accepted tenant identifier, in bytes.
const MAX_TENANT_BYTES: usize = 63;
/// Largest number of entries accepted in the roles header.
const MAX_ROLES: usize = 16;

/// Fixed client-visible message of every 401 response.
const UNAUTHENTICATED_MESSAGE: &str = "missing or invalid gateway identity";
/// Fixed client-visible message of every 403 response.
const FORBIDDEN_MESSAGE: &str = "the principal is not allowed to perform this action";
/// Challenge sent with every 401 response (RFC 9110, section 11.6.1).
const CHALLENGE: &str = "KnotrelGateway realm=\"knotrel\"";

/// An operation class that an [`Authorizer`] allows or denies.
///
/// Each request maps to exactly one action, except `POST /v1/operations` and
/// `POST /v1/batch`, which need [`Action::Read`] and, when they contain at
/// least one operation that is not a query, also [`Action::Mutate`]. With
/// [`RoleAuthorizer`], each action is granted by the role of the same name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum Action {
    /// `GET /health` and `GET /ready`.
    Probe,
    /// `GET /metrics`.
    Metrics,
    /// `GET /v1/info`, `GET /v1/stats` and query operations.
    Read,
    /// The inspection routes `GET /v1/nodes…` and `GET /v1/edges`.
    Inspect,
    /// Operations that change the graph (`link`, `cut`, lifecycle changes…)
    /// and the bulk import of an empty durable graph (new in 1.8).
    Mutate,
    /// Feeder session, heartbeat, barrier and gap declarations.
    FeederControl,
    /// Feeder events.
    FeederData,
    /// Feeder imports.
    Import,
    /// Graph administration: creating, updating and deleting graph resources
    /// (`POST /v1/graphs`, `PATCH` and `DELETE /v1/graphs/{graph_id}`), and
    /// snapshots of the default graph (`POST /v1/snapshots`).
    GraphAdmin,
    /// Tenant administration: with [`RoleAuthorizer`], acting on the
    /// resources of any tenant (the `tenant` query parameter of the graph
    /// resource routes), still subject to each action's own role.
    TenantAdmin,
    /// Cluster administration (cluster mode, experimental, new in 1.5): the
    /// `/v1/cluster/` routes, which see and act on every node and every
    /// tenant's graphs.
    ClusterAdmin,
}

impl Action {
    /// Every action, in declaration order.
    pub const ALL: [Self; 11] = [
        Self::Probe,
        Self::Metrics,
        Self::Read,
        Self::Inspect,
        Self::Mutate,
        Self::FeederControl,
        Self::FeederData,
        Self::Import,
        Self::GraphAdmin,
        Self::TenantAdmin,
        Self::ClusterAdmin,
    ];

    /// The action's name, which is also the role that grants it:
    /// `probe`, `metrics`, `read`, `inspect`, `mutate`, `feeder-control`,
    /// `feeder-data`, `import`, `graph-admin`, `tenant-admin` or
    /// `cluster-admin`.
    ///
    /// ```rust
    /// use knotrel_server::auth::Action;
    ///
    /// assert_eq!(Action::FeederControl.as_str(), "feeder-control");
    /// assert_eq!(Action::parse("feeder-control"), Some(Action::FeederControl));
    /// assert_eq!(Action::parse("admin"), None);
    /// ```
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Probe => "probe",
            Self::Metrics => "metrics",
            Self::Read => "read",
            Self::Inspect => "inspect",
            Self::Mutate => "mutate",
            Self::FeederControl => "feeder-control",
            Self::FeederData => "feeder-data",
            Self::Import => "import",
            Self::GraphAdmin => "graph-admin",
            Self::TenantAdmin => "tenant-admin",
            Self::ClusterAdmin => "cluster-admin",
        }
    }

    /// Parses an action (role) name as spelled by [`Self::as_str`]; names are
    /// case-sensitive.
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|action| action.as_str() == name)
    }

    const fn bit(self) -> u16 {
        1 << self as u16
    }
}

impl fmt::Display for Action {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// A validated tenant identifier: 1–63 bytes of lowercase ASCII letters,
/// digits, `-` and `_`, starting with a letter or digit.
///
/// ```rust
/// use knotrel_server::auth::TenantId;
///
/// assert_eq!(TenantId::new("acme-01")?.as_str(), "acme-01");
/// assert!(TenantId::new("Acme").is_err());
/// assert!(TenantId::new("").is_err());
/// # Ok::<(), knotrel_server::auth::IdentityError>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TenantId(String);

impl TenantId {
    /// Validates `value` as a tenant identifier.
    ///
    /// # Errors
    ///
    /// Returns [`IdentityError`] if `value` does not follow the grammar above.
    pub fn new(value: impl Into<String>) -> Result<Self, IdentityError> {
        let value = value.into();
        if is_identifier(&value, MAX_TENANT_BYTES) {
            Ok(Self(value))
        } else {
            Err(IdentityError("invalid tenant identifier"))
        }
    }

    /// The identifier as text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TenantId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Lowercase identifier grammar shared by tenants: `[a-z0-9][a-z0-9_-]*`.
fn is_identifier(value: &str, max: usize) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= max
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

/// A rejected identity value; [`fmt::Display`] names the rule, never the value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdentityError(&'static str);

impl fmt::Display for IdentityError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

impl Error for IdentityError {}

/// Who made a request: a subject, an optional tenant and a set of roles.
///
/// Built by an [`Authenticator`] from what a trusted component verified, never
/// from the request body. Roles are [`Action`]s: with [`RoleAuthorizer`] a
/// role grants exactly the action of the same name.
///
/// ```rust
/// use knotrel_server::auth::{Action, Principal, TenantId};
///
/// let reader = Principal::new("svc-reports")?
///     .with_tenant(TenantId::new("acme")?)
///     .with_role(Action::Read);
/// assert!(reader.has_role(Action::Read));
/// assert!(!reader.has_role(Action::Mutate));
/// assert_eq!(reader.tenant().map(TenantId::as_str), Some("acme"));
/// # Ok::<(), knotrel_server::auth::IdentityError>(())
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct Principal {
    subject: String,
    tenant: Option<TenantId>,
    roles: u16,
}

impl Principal {
    /// A principal with `subject`, no tenant and no roles.
    ///
    /// # Errors
    ///
    /// Returns [`IdentityError`] unless `subject` is 1–256 bytes of printable
    /// ASCII (space to `~`) without leading or trailing space.
    pub fn new(subject: impl Into<String>) -> Result<Self, IdentityError> {
        let subject = subject.into();
        if is_subject(subject.as_bytes()) {
            Ok(Self {
                subject,
                tenant: None,
                roles: 0,
            })
        } else {
            Err(IdentityError("invalid subject"))
        }
    }

    /// The implicit principal of a server without authentication: subject
    /// `local`, no tenant and every role.
    pub fn local() -> Self {
        Self {
            subject: "local".into(),
            tenant: None,
            roles: Action::ALL
                .iter()
                .fold(0, |roles, action| roles | action.bit()),
        }
    }

    /// Returns the principal with `tenant` set.
    pub fn with_tenant(mut self, tenant: TenantId) -> Self {
        self.tenant = Some(tenant);
        self
    }

    /// Returns the principal with `role` added.
    pub fn with_role(mut self, role: Action) -> Self {
        self.roles |= role.bit();
        self
    }

    /// The authenticated subject (user name, client ID, certificate name…).
    pub fn subject(&self) -> &str {
        &self.subject
    }

    /// The principal's tenant, if any.
    pub fn tenant(&self) -> Option<&TenantId> {
        self.tenant.as_ref()
    }

    /// Whether the principal holds `role`.
    pub fn has_role(&self, role: Action) -> bool {
        self.roles & role.bit() != 0
    }

    /// The principal's roles, in [`Action::ALL`] order.
    pub fn roles(&self) -> impl Iterator<Item = Action> + '_ {
        Action::ALL.into_iter().filter(|role| self.has_role(*role))
    }
}

/// Redacts the subject and tenant, so a principal never reaches a log by accident.
impl fmt::Debug for Principal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Principal")
            .field("subject", &"<redacted>")
            .field("tenant", &self.tenant.as_ref().map(|_| "<redacted>"))
            .field("roles", &self.roles().collect::<Vec<_>>())
            .finish()
    }
}

fn is_subject(bytes: &[u8]) -> bool {
    !bytes.is_empty()
        && bytes.len() <= MAX_SUBJECT_BYTES
        && bytes.iter().all(|&b| (b' '..=b'~').contains(&b))
        && bytes.first() != Some(&b' ')
        && bytes.last() != Some(&b' ')
}

/// What an action applies to.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Resource {
    /// The server as a whole (probes and metrics).
    Server,
    /// The graph resources of one tenant: creating and listing graphs.
    Tenant {
        /// The tenant whose graphs are listed or created.
        tenant: TenantId,
    },
    /// One graph, optionally owned by a tenant.
    Graph {
        /// The graph identifier (`default` for the single graph of this release).
        id: String,
        /// The owning tenant; `None` means any tenant may access the graph,
        /// subject to roles.
        tenant: Option<TenantId>,
    },
    /// The cluster as a whole: its nodes and every tenant's graphs (the
    /// cluster administration routes; cluster mode, experimental, new in
    /// 1.5).
    Cluster,
}

impl Resource {
    /// A graph resource.
    pub fn graph(id: impl Into<String>, tenant: Option<TenantId>) -> Self {
        Self::Graph {
            id: id.into(),
            tenant,
        }
    }
}

/// The parts of a request an [`Authenticator`] may inspect: method, path,
/// headers and, when the listener provides it, the peer address. The body is
/// never available, so authentication always happens before the body is read.
pub struct RequestHead<'a> {
    method: &'a str,
    path: &'a str,
    headers: &'a HeaderMap,
    peer: Option<SocketAddr>,
    certificate: Option<&'a PeerCertificate>,
}

impl RequestHead<'_> {
    /// The request method, such as `GET`.
    pub fn method(&self) -> &str {
        self.method
    }

    /// The request path, without the query string.
    pub fn path(&self) -> &str {
        self.path
    }

    /// The raw values of header `name` (case-insensitive), in order.
    pub fn header_values<'b>(&'b self, name: &'b str) -> impl Iterator<Item = &'b [u8]> + 'b {
        self.headers
            .get_all(name)
            .into_iter()
            .map(HeaderValue::as_bytes)
    }

    /// The names of every header present, lowercase, once per occurrence.
    pub fn header_names(&self) -> impl Iterator<Item = &str> + '_ {
        self.headers.iter().map(|(name, _)| name.as_str())
    }

    /// The peer address of the connection, when [`crate::serve()`] accepted it
    /// with a peer allowlist configured; `None` otherwise.
    pub fn peer(&self) -> Option<SocketAddr> {
        self.peer
    }
}

/// An authentication failure, answered with 401 `unauthenticated`.
///
/// The reason is a static category for logs (such as `missing_subject`); the
/// client always receives the same fixed message, so no credential or header
/// value is ever echoed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unauthenticated {
    reason: &'static str,
}

impl Unauthenticated {
    /// A failure with log category `reason`.
    pub const fn new(reason: &'static str) -> Self {
        Self { reason }
    }

    /// The log category.
    pub const fn reason(&self) -> &'static str {
        self.reason
    }
}

impl fmt::Display for Unauthenticated {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "unauthenticated: {}", self.reason)
    }
}

impl Error for Unauthenticated {}

/// An authorization failure, answered with 403 `forbidden`.
///
/// Like [`Unauthenticated`], it carries only a static log category.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Forbidden {
    reason: &'static str,
}

impl Forbidden {
    /// A failure with log category `reason`.
    pub const fn new(reason: &'static str) -> Self {
        Self { reason }
    }

    /// The log category.
    pub const fn reason(&self) -> &'static str {
        self.reason
    }
}

impl fmt::Display for Forbidden {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "forbidden: {}", self.reason)
    }
}

impl Error for Forbidden {}

/// Turns a request into a [`Principal`] before the body is read and before
/// admission.
///
/// Implementations are synchronous: per-request calls to a remote service
/// (token introspection) are excluded by ADR 0017. The `RefUnwindSafe` bound
/// keeps [`crate::ServerConfig`] unwind-safe; types without unsynchronized
/// interior mutability (`Cell`, `RefCell`) satisfy it automatically.
pub trait Authenticator: Send + Sync + RefUnwindSafe + 'static {
    /// Authenticates `request`.
    ///
    /// # Errors
    ///
    /// Returns [`Unauthenticated`] when the request carries no acceptable
    /// identity; the server answers 401 `unauthenticated`.
    fn authenticate(&self, request: &RequestHead<'_>) -> Result<Principal, Unauthenticated>;
}

/// Decides whether a [`Principal`] may perform an [`Action`] on a [`Resource`].
///
/// Like [`Authenticator`], it is synchronous and `RefUnwindSafe`.
pub trait Authorizer: Send + Sync + RefUnwindSafe + 'static {
    /// Authorizes `action` on `resource` for `principal`.
    ///
    /// # Errors
    ///
    /// Returns [`Forbidden`] to deny; the server answers 403 `forbidden`.
    fn authorize(
        &self,
        principal: &Principal,
        action: Action,
        resource: &Resource,
    ) -> Result<(), Forbidden>;
}

/// The default authorizer: a principal may perform an action iff it holds the
/// role of the same name and, for a graph owned by a tenant or a tenant's
/// graph resources, has that tenant or holds [`Action::TenantAdmin`].
///
/// ```rust
/// use knotrel_server::auth::{Action, Authorizer, Principal, Resource, RoleAuthorizer, TenantId};
///
/// let acme = TenantId::new("acme")?;
/// let writer = Principal::new("app")?.with_tenant(acme.clone()).with_role(Action::Mutate);
/// let own = Resource::graph("orders", Some(acme));
/// let other = Resource::graph("billing", Some(TenantId::new("globex")?));
/// assert!(RoleAuthorizer.authorize(&writer, Action::Mutate, &own).is_ok());
/// assert!(RoleAuthorizer.authorize(&writer, Action::Read, &own).is_err());
/// assert!(RoleAuthorizer.authorize(&writer, Action::Mutate, &other).is_err());
///
/// // A tenant administrator may act on another tenant's graphs, but only
/// // with the role of the action itself.
/// let admin = Principal::new("ops")?.with_role(Action::TenantAdmin).with_role(Action::Read);
/// let globex = Resource::Tenant { tenant: TenantId::new("globex")? };
/// assert!(RoleAuthorizer.authorize(&admin, Action::Read, &globex).is_ok());
/// assert!(RoleAuthorizer.authorize(&admin, Action::GraphAdmin, &globex).is_err());
/// # Ok::<(), knotrel_server::auth::IdentityError>(())
/// ```
#[derive(Clone, Copy, Debug, Default)]
pub struct RoleAuthorizer;

impl Authorizer for RoleAuthorizer {
    fn authorize(
        &self,
        principal: &Principal,
        action: Action,
        resource: &Resource,
    ) -> Result<(), Forbidden> {
        if !principal.has_role(action) {
            return Err(Forbidden::new("missing_role"));
        }
        let owner = match resource {
            Resource::Graph {
                tenant: Some(owner),
                ..
            }
            | Resource::Tenant { tenant: owner } => Some(owner),
            _ => None,
        };
        if let Some(owner) = owner
            && principal.tenant() != Some(owner)
            && !principal.has_role(Action::TenantAdmin)
        {
            return Err(Forbidden::new("tenant_mismatch"));
        }
        Ok(())
    }
}

/// An IP address or CIDR range of trusted peers, such as `10.0.0.5`,
/// `10.0.1.0/24` or `fd00::/8`.
///
/// IPv4-mapped IPv6 peers (`::ffff:10.0.0.5`, seen on dual-stack listeners)
/// match the IPv4 range.
///
/// ```rust
/// use knotrel_server::auth::PeerRange;
///
/// let range: PeerRange = "10.0.1.0/24".parse()?;
/// assert!(range.contains("10.0.1.77".parse()?));
/// assert!(range.contains("::ffff:10.0.1.77".parse()?));
/// assert!(!range.contains("10.0.2.1".parse()?));
/// assert!("10.0.1.0/33".parse::<PeerRange>().is_err());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerRange {
    network: IpAddr,
    prefix: u8,
}

impl PeerRange {
    /// Whether `address` lies in the range.
    pub fn contains(&self, address: IpAddr) -> bool {
        match (self.network, address.to_canonical()) {
            (IpAddr::V4(network), IpAddr::V4(address)) => {
                let mask = u32::MAX
                    .checked_shl(32 - u32::from(self.prefix))
                    .unwrap_or(0);
                u32::from(network) & mask == u32::from(address) & mask
            }
            (IpAddr::V6(network), IpAddr::V6(address)) => {
                let mask = u128::MAX
                    .checked_shl(128 - u32::from(self.prefix))
                    .unwrap_or(0);
                u128::from(network) & mask == u128::from(address) & mask
            }
            _ => false,
        }
    }
}

impl FromStr for PeerRange {
    type Err = IdentityError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let invalid = || IdentityError("peer must be an IP address or CIDR range");
        let (address, prefix) = match text.split_once('/') {
            Some((address, prefix)) => (address, Some(prefix)),
            None => (text, None),
        };
        let network = address.parse::<IpAddr>().map_err(|_| invalid())?;
        let network = network.to_canonical();
        let max = if network.is_ipv4() { 32 } else { 128 };
        let prefix = match prefix {
            None => max,
            Some(prefix) if !prefix.is_empty() && prefix.bytes().all(|b| b.is_ascii_digit()) => {
                prefix.parse::<u8>().map_err(|_| invalid())?
            }
            Some(_) => return Err(invalid()),
        };
        if prefix > max {
            return Err(invalid());
        }
        Ok(Self { network, prefix })
    }
}

impl fmt::Display for PeerRange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}/{}", self.network, self.prefix)
    }
}

/// Authenticator that trusts the identity headers set by a gateway (ADR 0017, Q9).
///
/// It is safe only when **both** deployment conditions hold: the gateway
/// strips or overwrites every `X-Knotrel-Auth-*` header the client sent, on
/// every forwarded request, and only the gateway can reach the listener. See
/// the module documentation for the header grammar.
#[derive(Clone, Debug, Default)]
pub struct GatewayIdentity {
    trusted_peers: Option<Vec<PeerRange>>,
}

impl GatewayIdentity {
    /// A gateway-identity authenticator without a peer allowlist.
    pub fn new() -> Self {
        Self::default()
    }

    /// Accepts requests only from connections whose peer address lies in one
    /// of `peers` (defense in depth). The peer is the address of the TCP
    /// connection as accepted by [`crate::serve()`], not a forwarding header.
    /// A router served by another listener has no peer address, so every
    /// request is refused there. An empty list refuses every request.
    pub fn with_trusted_peers(mut self, peers: Vec<PeerRange>) -> Self {
        self.trusted_peers = Some(peers);
        self
    }

    /// The peer allowlist, if one is configured.
    pub fn trusted_peers(&self) -> Option<&[PeerRange]> {
        self.trusted_peers.as_deref()
    }
}

impl Authenticator for GatewayIdentity {
    /// Authenticates a request without cluster mode: `cluster-admin` is an
    /// unknown role, as in 1.4.
    fn authenticate(&self, request: &RequestHead<'_>) -> Result<Principal, Unauthenticated> {
        self.identify(request, false)
    }
}

/// The gateway identity of a server in cluster mode, which also accepts the
/// role `cluster-admin`.
struct ClusterGatewayIdentity(GatewayIdentity);

impl Authenticator for ClusterGatewayIdentity {
    fn authenticate(&self, request: &RequestHead<'_>) -> Result<Principal, Unauthenticated> {
        self.0.identify(request, true)
    }
}

impl GatewayIdentity {
    /// Reads the identity headers; `cluster` says whether the role
    /// `cluster-admin` exists (cluster mode).
    fn identify(
        &self,
        request: &RequestHead<'_>,
        cluster: bool,
    ) -> Result<Principal, Unauthenticated> {
        if let Some(peers) = &self.trusted_peers {
            let trusted = request
                .peer()
                .is_some_and(|peer| peers.iter().any(|range| range.contains(peer.ip())));
            if !trusted {
                return Err(Unauthenticated::new("peer_not_trusted"));
            }
        }
        for name in request.header_names() {
            if name.starts_with(IDENTITY_HEADER_PREFIX)
                && ![SUBJECT_HEADER, TENANT_HEADER, ROLES_HEADER].contains(&name)
            {
                return Err(Unauthenticated::new("unknown_identity_header"));
            }
        }
        let subject = single_value(request, SUBJECT_HEADER)?
            .ok_or(Unauthenticated::new("missing_subject"))?;
        if !is_subject(subject) {
            return Err(Unauthenticated::new("malformed_subject"));
        }
        let mut principal = Principal {
            // Validated as printable ASCII above, so the conversion is lossless.
            subject: String::from_utf8_lossy(subject).into_owned(),
            tenant: None,
            roles: 0,
        };
        if let Some(tenant) = single_value(request, TENANT_HEADER)? {
            let tenant = std::str::from_utf8(tenant)
                .ok()
                .and_then(|tenant| TenantId::new(tenant).ok())
                .ok_or(Unauthenticated::new("malformed_tenant"))?;
            principal.tenant = Some(tenant);
        }
        if let Some(roles) = single_value(request, ROLES_HEADER)? {
            let roles =
                std::str::from_utf8(roles).map_err(|_| Unauthenticated::new("malformed_roles"))?;
            let mut count = 0;
            for role in roles.split(',').map(|role| role.trim_matches(' ')) {
                if role.is_empty() {
                    continue;
                }
                count += 1;
                if count > MAX_ROLES {
                    return Err(Unauthenticated::new("too_many_roles"));
                }
                let role = Action::parse(role)
                    .filter(|role| cluster || *role != Action::ClusterAdmin)
                    .ok_or(Unauthenticated::new("unknown_role"))?;
                principal.roles |= role.bit();
            }
        }
        Ok(principal)
    }
}

/// The identity of [`Authentication::client_certificate`]. Identity headers
/// are refused rather than ignored: a gateway that still sends them would
/// otherwise act with its own rights for every one of its users.
struct CertificateIdentity(ClientCertificates);

impl Authenticator for CertificateIdentity {
    fn authenticate(&self, request: &RequestHead<'_>) -> Result<Principal, Unauthenticated> {
        let certificate = request
            .certificate
            .ok_or(Unauthenticated::new("no_client_certificate"))?;
        if request
            .header_names()
            .any(|name| name.starts_with(IDENTITY_HEADER_PREFIX))
        {
            return Err(Unauthenticated::new("identity_header_refused"));
        }
        self.0
            .identify(certificate, rustls::pki_types::UnixTime::now())
    }
}

/// The value of a header that must appear at most once.
fn single_value<'a>(
    request: &'a RequestHead<'_>,
    name: &'a str,
) -> Result<Option<&'a [u8]>, Unauthenticated> {
    let mut values = request.header_values(name);
    let first = values.next();
    if values.next().is_some() {
        return Err(Unauthenticated::new("duplicate_identity_header"));
    }
    Ok(first)
}

/// The length of a [`RateLimit`]'s period.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RatePeriod {
    /// One second (`<n>/s`).
    Second,
    /// One minute (`<n>/min`).
    Minute,
}

impl RatePeriod {
    /// The period's name in `GET /v1/info`: `second` or `minute`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Second => "second",
            Self::Minute => "minute",
        }
    }

    /// The period's duration.
    pub const fn duration(self) -> std::time::Duration {
        match self {
            Self::Second => std::time::Duration::from_secs(1),
            Self::Minute => std::time::Duration::from_secs(60),
        }
    }
}

/// A request rate limit per authenticated identity (experimental, new in 1.4;
/// issue #185, M8.4).
///
/// Each identity, the pair `(tenant, subject)` of its [`Principal`], gets its
/// own bucket of [`Self::burst`] requests, refilled continuously at
/// [`Self::requests`] per [`Self::period`]. A request over the limit answers
/// 429 `rate_limited` with `Retry-After`, before its body is read and before
/// admission. Probes, metrics scrapes and the feeder routes are not limited:
/// the feeder is bounded by its session fence and reserved admission lanes.
///
/// A rate limit needs an identity that an authenticator verified, so it is
/// attached to an enabled [`Authentication`] with
/// [`Authentication::with_rate_limit`]. At most
/// [`Self::MAX_TRACKED_IDENTITIES`] identities are tracked; see that constant
/// for what a new identity gets when the table is full.
///
/// ```rust
/// use knotrel_server::auth::{Authentication, GatewayIdentity, RateLimit, RatePeriod};
///
/// let limit: RateLimit = "100/s".parse()?;
/// assert_eq!((limit.requests(), limit.period(), limit.burst()), (100, RatePeriod::Second, 100));
/// let limit = limit.with_burst(20)?;
/// let auth = Authentication::gateway_identity(GatewayIdentity::new()).with_rate_limit(limit)?;
/// assert_eq!(auth.rate_limit(), Some(limit));
/// assert!(Authentication::none().with_rate_limit(limit).is_err());
/// assert!("0/s".parse::<RateLimit>().is_err());
/// # Ok::<(), knotrel_server::auth::ControlError>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RateLimit {
    requests: u32,
    period: RatePeriod,
    burst: u32,
}

impl RateLimit {
    /// Largest accepted request count per period and bucket size.
    pub const MAX_REQUESTS: u32 = 1_000_000;

    /// Largest number of identities tracked at once.
    ///
    /// Identities already tracked are always served according to their own
    /// budget. An entry can be reclaimed once it has been idle long enough
    /// for its bucket to be full again; dropping it then loses nothing,
    /// because a new bucket starts full. When the table is full and no entry
    /// can be reclaimed, a request from an identity that is not tracked
    /// answers 429 `rate_limited`, with `Retry-After` set to the time until
    /// the first entry can be reclaimed.
    pub const MAX_TRACKED_IDENTITIES: usize = 10_000;

    /// A limit of `requests` per second, with a burst of the same size.
    ///
    /// # Errors
    ///
    /// [`ControlError`] unless `requests` is between 1 and [`Self::MAX_REQUESTS`].
    pub fn per_second(requests: u32) -> Result<Self, ControlError> {
        Self::new(requests, RatePeriod::Second)
    }

    /// A limit of `requests` per minute, with a burst of the same size.
    ///
    /// # Errors
    ///
    /// [`ControlError`] unless `requests` is between 1 and [`Self::MAX_REQUESTS`].
    pub fn per_minute(requests: u32) -> Result<Self, ControlError> {
        Self::new(requests, RatePeriod::Minute)
    }

    fn new(requests: u32, period: RatePeriod) -> Result<Self, ControlError> {
        if !(1..=Self::MAX_REQUESTS).contains(&requests) {
            return Err(ControlError(
                "the request rate must be between 1 and 1000000",
            ));
        }
        Ok(Self {
            requests,
            period,
            burst: requests,
        })
    }

    /// The same rate with a bucket of `burst` requests.
    ///
    /// # Errors
    ///
    /// [`ControlError`] unless `burst` is between 1 and [`Self::MAX_REQUESTS`].
    pub fn with_burst(mut self, burst: u32) -> Result<Self, ControlError> {
        if !(1..=Self::MAX_REQUESTS).contains(&burst) {
            return Err(ControlError("the burst must be between 1 and 1000000"));
        }
        self.burst = burst;
        Ok(self)
    }

    /// Requests refilled per period.
    pub fn requests(&self) -> u32 {
        self.requests
    }

    /// The refill period.
    pub fn period(&self) -> RatePeriod {
        self.period
    }

    /// The bucket size: requests an idle identity may send at once.
    pub fn burst(&self) -> u32 {
        self.burst
    }
}

impl FromStr for RateLimit {
    type Err = ControlError;

    /// Parses `<n>/s` or `<n>/min` (`n` a decimal integer from 1 to
    /// [`RateLimit::MAX_REQUESTS`], no sign or spaces).
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let invalid = ControlError("the rate limit must be <n>/s or <n>/min");
        let (count, period) = text.split_once('/').ok_or(invalid.clone())?;
        if count.is_empty() || !count.bytes().all(|b| b.is_ascii_digit()) {
            return Err(invalid);
        }
        let count: u32 = count
            .parse()
            .map_err(|_| ControlError("the request rate must be between 1 and 1000000"))?;
        match period {
            "s" => Self::per_second(count),
            "min" => Self::per_minute(count),
            _ => Err(invalid),
        }
    }
}

/// Which requests produce an audit event (experimental, new in 1.4; issue
/// #185, M8.4).
///
/// Audit events are structured log events on the `knotrel::audit` target at
/// level INFO, written once per request when its response is produced. They
/// carry the verified actor (subject and tenant), the action, the graph and
/// the outcome; never a body, a header value other than the verified subject
/// and tenant, a role list or a peer address. A request that fails
/// authentication is never attributed to the subject it claimed. Audit events
/// are log output, not a tamper-evident store. Like a rate limit, audit needs
/// a verified identity and is attached with [`Authentication::with_audit`].
///
/// ```rust
/// use knotrel_server::auth::AuditLevel;
///
/// assert_eq!("changes".parse::<AuditLevel>()?, AuditLevel::Changes);
/// assert_eq!(AuditLevel::default(), AuditLevel::Off);
/// # Ok::<(), knotrel_server::auth::ControlError>(())
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum AuditLevel {
    /// No audit events (the default).
    #[default]
    Off,
    /// Every request whose action changes state ([`Action::Mutate`],
    /// [`Action::FeederControl`], [`Action::FeederData`], [`Action::Import`],
    /// [`Action::GraphAdmin`], [`Action::TenantAdmin`]), allowed or refused,
    /// and every other refusal (401, 403, 429), probes included.
    Changes,
    /// Like [`Self::Changes`], plus allowed reads and inspection. Successful
    /// probes and metrics scrapes are never audited.
    All,
}

impl AuditLevel {
    /// The level's name: `off`, `changes` or `all`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Changes => "changes",
            Self::All => "all",
        }
    }
}

impl FromStr for AuditLevel {
    type Err = ControlError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "off" => Ok(Self::Off),
            "changes" => Ok(Self::Changes),
            "all" => Ok(Self::All),
            _ => Err(ControlError("the audit level must be off, changes or all")),
        }
    }
}

/// An invalid rate limit or audit setting, or one attached to
/// [`Authentication::none`], which has no verified identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControlError(&'static str);

impl fmt::Display for ControlError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

impl Error for ControlError {}

#[derive(Clone)]
enum Kind {
    None,
    Gateway(GatewayIdentity),
    Certificate(ClientCertificates),
    Custom {
        authenticator: Arc<dyn Authenticator>,
        authorizer: Arc<dyn Authorizer>,
    },
}

/// The authentication extension a server uses; see [`crate::ServerConfig::with_authentication`].
///
/// [`Authentication::none`] is the default.
#[derive(Clone)]
pub struct Authentication {
    kind: Kind,
    rate_limit: Option<RateLimit>,
    audit: AuditLevel,
}

impl Authentication {
    /// No authentication: every request is served as in earlier releases and
    /// identity headers are ignored (`KNOTREL_AUTH=none`).
    pub fn none() -> Self {
        Self::of(Kind::None)
    }

    /// Gateway-verified identity with [`RoleAuthorizer`]
    /// (`KNOTREL_AUTH=gateway-identity`).
    pub fn gateway_identity(gateway: GatewayIdentity) -> Self {
        Self::of(Kind::Gateway(gateway))
    }

    /// Identity from client certificates with [`RoleAuthorizer`]
    /// (`KNOTREL_AUTH=client-certificate`, experimental, new in 1.9).
    ///
    /// It needs [`crate::ServerConfig::with_tls`] and [`crate::serve()`],
    /// which reads the certificate of each connection. The routers panic
    /// without the first, and a router served by another listener refuses
    /// every request.
    pub fn client_certificate(certificates: ClientCertificates) -> Self {
        Self::of(Kind::Certificate(certificates))
    }

    /// A caller-supplied authenticator and authorizer.
    pub fn custom(authenticator: Arc<dyn Authenticator>, authorizer: Arc<dyn Authorizer>) -> Self {
        Self::of(Kind::Custom {
            authenticator,
            authorizer,
        })
    }

    fn of(kind: Kind) -> Self {
        Self {
            kind,
            rate_limit: None,
            audit: AuditLevel::Off,
        }
    }

    /// Limits the request rate of each authenticated identity
    /// (`KNOTREL_RATE_LIMIT`, `KNOTREL_RATE_LIMIT_BURST`); see [`RateLimit`].
    ///
    /// # Errors
    ///
    /// [`ControlError`] for [`Self::none`]: without a verified identity there
    /// is no trustworthy key to limit by.
    pub fn with_rate_limit(mut self, limit: RateLimit) -> Result<Self, ControlError> {
        if !self.is_enabled() {
            return Err(ControlError(
                "a rate limit requires an authentication mode with a verified identity",
            ));
        }
        self.rate_limit = Some(limit);
        Ok(self)
    }

    /// Selects which requests produce audit events (`KNOTREL_AUDIT`); see
    /// [`AuditLevel`].
    ///
    /// # Errors
    ///
    /// [`ControlError`] for [`Self::none`] with a level other than
    /// [`AuditLevel::Off`]: audit events record a verified actor.
    pub fn with_audit(mut self, level: AuditLevel) -> Result<Self, ControlError> {
        if !self.is_enabled() && level != AuditLevel::Off {
            return Err(ControlError(
                "audit requires an authentication mode with a verified identity",
            ));
        }
        self.audit = level;
        Ok(self)
    }

    /// The rate limit, if one is configured.
    pub fn rate_limit(&self) -> Option<RateLimit> {
        self.rate_limit
    }

    /// The audit level ([`AuditLevel::Off`] by default).
    pub fn audit(&self) -> AuditLevel {
        self.audit
    }

    /// Whether requests are authenticated.
    pub fn is_enabled(&self) -> bool {
        !matches!(self.kind, Kind::None)
    }

    /// The mode reported by `GET /v1/info` as `authentication`:
    /// `gateway-identity`, `client-certificate`, `custom`, or `None` when
    /// disabled.
    pub fn mode(&self) -> Option<&'static str> {
        match self.kind {
            Kind::None => None,
            Kind::Gateway(_) => Some("gateway-identity"),
            Kind::Certificate(_) => Some("client-certificate"),
            Kind::Custom { .. } => Some("custom"),
        }
    }

    /// The gateway-identity settings, when that mode is selected.
    pub fn gateway(&self) -> Option<&GatewayIdentity> {
        match &self.kind {
            Kind::Gateway(gateway) => Some(gateway),
            _ => None,
        }
    }

    /// The client certificate settings, when that mode is selected.
    pub(crate) fn client_certificates(&self) -> Option<&ClientCertificates> {
        match &self.kind {
            Kind::Certificate(certificates) => Some(certificates),
            _ => None,
        }
    }

    /// The verifier of client certificates, when that mode is selected.
    pub(crate) fn verifier(&self) -> Option<Arc<dyn rustls::server::danger::ClientCertVerifier>> {
        self.client_certificates().map(ClientCertificates::verifier)
    }

    /// The installed checks, or `None` when disabled. `cluster` says whether
    /// the server runs in cluster mode, the only mode in which gateway
    /// identity accepts the role `cluster-admin`.
    pub(crate) fn checks(&self, cluster: bool) -> Option<Arc<Checks>> {
        let (authenticator, authorizer): (Arc<dyn Authenticator>, Arc<dyn Authorizer>) =
            match &self.kind {
                Kind::None => return None,
                Kind::Gateway(gateway) if cluster => (
                    Arc::new(ClusterGatewayIdentity(gateway.clone())),
                    Arc::new(RoleAuthorizer),
                ),
                Kind::Gateway(gateway) => (Arc::new(gateway.clone()), Arc::new(RoleAuthorizer)),
                Kind::Certificate(certificates) => (
                    Arc::new(CertificateIdentity(certificates.clone())),
                    Arc::new(RoleAuthorizer),
                ),
                Kind::Custom {
                    authenticator,
                    authorizer,
                } => (Arc::clone(authenticator), Arc::clone(authorizer)),
            };
        Some(Arc::new(Checks {
            authenticator,
            authorizer,
            mode: self.mode().unwrap_or("custom"),
            rate_limit: self.rate_limit,
        }))
    }

    /// Whether the connection's peer address must be attached to requests.
    pub(crate) fn needs_peer(&self) -> bool {
        self.gateway()
            .is_some_and(|gateway| gateway.trusted_peers.is_some())
    }
}

impl Default for Authentication {
    fn default() -> Self {
        Self::none()
    }
}

impl fmt::Debug for Authentication {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            Kind::None => formatter.write_str("Authentication::None"),
            Kind::Gateway(gateway) => formatter
                .debug_tuple("Authentication::GatewayIdentity")
                .field(gateway)
                .finish(),
            Kind::Certificate(certificates) => formatter
                .debug_tuple("Authentication::ClientCertificate")
                .field(certificates)
                .finish(),
            Kind::Custom { .. } => formatter.write_str("Authentication::Custom"),
        }?;
        if let Some(limit) = self.rate_limit {
            write!(
                formatter,
                " rate_limit={}/{} burst={}",
                limit.requests,
                limit.period.as_str(),
                limit.burst
            )?;
        }
        if self.audit != AuditLevel::Off {
            write!(formatter, " audit={}", self.audit.as_str())?;
        }
        Ok(())
    }
}

/// The installed authenticator and authorizer, shared by the middleware.
pub(crate) struct Checks {
    authenticator: Arc<dyn Authenticator>,
    authorizer: Arc<dyn Authorizer>,
    mode: &'static str,
    rate_limit: Option<RateLimit>,
}

/// The connection's peer address, attached by [`crate::serve()`] when needed.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PeerAddr(pub(crate) SocketAddr);

/// The authenticated request context, stored in request extensions.
#[derive(Clone)]
pub(crate) struct Grant {
    principal: Arc<Principal>,
    checks: Arc<Checks>,
    /// The request's audit record, when audit is enabled.
    audit: Option<AuditSlot>,
}

impl Grant {
    /// The mode reported by `GET /v1/info`.
    pub(crate) fn mode(&self) -> &'static str {
        self.checks.mode
    }

    /// The rate limit reported by `GET /v1/info`.
    pub(crate) fn rate_limit(&self) -> Option<RateLimit> {
        self.checks.rate_limit
    }

    /// The verified principal.
    pub(crate) fn principal(&self) -> &Principal {
        &self.principal
    }

    /// Authorizes `action` on `resource`; returns the 403 response on refusal.
    /// Every decision is recorded for the audit event.
    fn refusal(&self, action: Action, resource: &Resource) -> Option<Response> {
        let decision = self
            .checks
            .authorizer
            .authorize(&self.principal, action, resource);
        if let Some(audit) = &self.audit {
            audit.decide(
                action,
                Some(resource),
                decision.as_ref().err().map(Forbidden::reason),
            );
        }
        let denied = decision.err()?;
        tracing::warn!(
            action = action.as_str(),
            reason = denied.reason(),
            "request refused: forbidden"
        );
        Some(forbidden_response())
    }

    /// Records a refusal decided outside the authorizer (graph scope checks).
    fn record_denial(&self, action: Action, reason: &'static str) {
        if let Some(audit) = &self.audit {
            audit.decide(action, None, Some(reason));
        }
    }
}

/// The single graph of this release; it belongs to no tenant.
fn default_graph() -> Resource {
    Resource::graph(crate::api::DEFAULT_GRAPH_ID, None)
}

/// The action and resource of a registered route (method checks stay with the
/// router), or `None` for the graph resource routes, whose handlers resolve
/// the tenant and authorize through [`graph_scope`].
pub(crate) fn route_action(route: Route) -> Option<(Action, Resource)> {
    Some(match route {
        Route::Health | Route::Ready | Route::ClusterReady => (Action::Probe, Resource::Server),
        Route::Metrics => (Action::Metrics, Resource::Server),
        Route::Info | Route::Stats | Route::Operations | Route::Batch => {
            (Action::Read, default_graph())
        }
        Route::Nodes | Route::Node | Route::NodeEdges | Route::Edges => {
            (Action::Inspect, default_graph())
        }
        Route::FeederSession | Route::FeederHeartbeat | Route::FeederBarrier | Route::FeederGap => {
            (Action::FeederControl, default_graph())
        }
        Route::Import => (Action::Mutate, default_graph()),
        Route::FeederEvents => (Action::FeederData, default_graph()),
        Route::FeederImport => (Action::Import, default_graph()),
        Route::Snapshots => (Action::GraphAdmin, default_graph()),
        Route::ClusterNodes
        | Route::ClusterGraphs
        | Route::ClusterGraph
        | Route::ClusterGraphMove
        | Route::ClusterNodeDrain
        | Route::ClusterGraphAdopt
        | Route::ClusterGraphPromote
        | Route::ClusterCopies
        | Route::ClusterCopy
        | Route::ClusterCopyRelease => (Action::ClusterAdmin, Resource::Cluster),
        Route::Graphs | Route::Graph | Route::Backups | Route::Backup | Route::BackupRestore => {
            return None;
        }
    })
}

/// Why a graph resource request has no tenant scope.
#[derive(Debug)]
pub(crate) enum ScopeError {
    /// The `tenant` parameter is malformed, or given without authentication.
    InvalidSelection(&'static str),
    /// 403 `forbidden` (already logged).
    Forbidden,
}

/// Resolves the tenant that owns the graphs of a graph resource request and
/// authorizes `action` on it (#155).
///
/// The tenant always comes from the authenticated principal, never from a
/// body, metadata or header:
///
/// - without authentication (`grant` is `None`): the runtime's local default
///   tenant; a `tenant` selection is refused (there is no identity to
///   authorize it);
/// - with a `selection` (the `tenant` query parameter): that tenant, only for
///   a principal holding [`Action::TenantAdmin`] (403 otherwise);
/// - otherwise the principal's tenant; a principal without one gets 403.
///
/// `action` is then authorized on [`Resource::Tenant`]. This runs before any
/// graph lookup, so a missing role answers 403 whether or not the graph
/// exists, and lookups happen only in the resolved tenant's scope.
pub(crate) fn graph_scope(
    grant: Option<&Grant>,
    selection: Option<&str>,
    action: Action,
) -> Result<knotrel_runtime::TenantId, ScopeError> {
    let Some(grant) = grant else {
        return match selection {
            Some(_) => Err(ScopeError::InvalidSelection(
                "the tenant parameter requires authentication",
            )),
            None => Ok(knotrel_runtime::TenantId::local_default()),
        };
    };
    let tenant = match selection {
        Some(name) => {
            let tenant = TenantId::new(name)
                .map_err(|_| ScopeError::InvalidSelection("the tenant parameter is malformed"))?;
            if !grant.principal.has_role(Action::TenantAdmin) {
                grant.record_denial(action, "tenant_selection_denied");
                tracing::warn!(
                    action = action.as_str(),
                    reason = "tenant_selection_denied",
                    "request refused: forbidden"
                );
                return Err(ScopeError::Forbidden);
            }
            tenant
        }
        None => match grant.principal.tenant() {
            Some(tenant) => tenant.clone(),
            None => {
                grant.record_denial(action, "tenant_required");
                tracing::warn!(
                    action = action.as_str(),
                    reason = "tenant_required",
                    "request refused: forbidden"
                );
                return Err(ScopeError::Forbidden);
            }
        },
    };
    let resource = Resource::Tenant {
        tenant: tenant.clone(),
    };
    if grant.refusal(action, &resource).is_some() {
        return Err(ScopeError::Forbidden);
    }
    if selection.is_some() {
        tracing::info!(
            action = action.as_str(),
            "tenant administrator acting on a selected tenant"
        );
    }
    // The authentication grammar is a subset of the runtime's.
    Ok(knotrel_runtime::TenantId::new(tenant.as_str())
        .expect("an authenticated tenant is a valid runtime tenant"))
}

/// Authenticates every request and authorizes its route's action, before the
/// body is read and before admission.
///
/// Installed only when authentication is enabled. Requests to unregistered
/// paths are authenticated and then passed on (they answer 404). The
/// mutation check of `/v1/operations` and `/v1/batch` happens in their
/// handlers through [`mutation_refusal`], after parsing and before admission.
pub(crate) async fn middleware(
    State(checks): State<Arc<Checks>>,
    mut request: Request,
    next: Next,
) -> Response {
    let peer = request.extensions().get::<PeerAddr>().map(|peer| peer.0);
    let head = RequestHead {
        method: request.method().as_str(),
        path: request.uri().path(),
        headers: request.headers(),
        peer,
        certificate: request
            .extensions()
            .get::<Arc<PeerCertificate>>()
            .map(|certificate| &**certificate),
    };
    let audit = request.extensions().get::<AuditSlot>().cloned();
    let principal = match checks.authenticator.authenticate(&head) {
        Ok(principal) => Arc::new(principal),
        Err(failure) => {
            tracing::warn!(
                reason = failure.reason(),
                "request refused: unauthenticated"
            );
            if let Some(audit) = &audit {
                audit.unauthenticated(failure.reason());
            }
            return unauthenticated_response();
        }
    };
    if let Some(audit) = &audit {
        audit.verified(Arc::clone(&principal));
    }
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .and_then(|matched| {
            Route::ALL
                .into_iter()
                .find(|route| route.as_str() == matched.as_str())
        });
    let grant = Grant {
        principal,
        checks,
        audit,
    };
    if let Some((action, resource)) = route.and_then(route_action)
        && let Some(response) = grant.refusal(action, &resource)
    {
        return response;
    }
    request.extensions_mut().insert(grant);
    next.run(request).await
}

/// The 403 response for a request that contains a mutation when the
/// principal lacks [`Action::Mutate`]; `None` passes, and so does every
/// request without authentication (`grant` is `None`).
pub(crate) fn mutation_refusal(grant: Option<&Grant>, mutates: bool) -> Option<Response> {
    match grant {
        Some(grant) if mutates => grant.refusal(Action::Mutate, &default_graph()),
        _ => None,
    }
}

fn unauthenticated_response() -> Response {
    let mut response = error_response(
        StatusCode::UNAUTHORIZED,
        ErrorCode::Unauthenticated,
        UNAUTHENTICATED_MESSAGE.into(),
    );
    response
        .headers_mut()
        .insert(WWW_AUTHENTICATE, HeaderValue::from_static(CHALLENGE));
    response
}

pub(crate) fn forbidden_response() -> Response {
    error_response(
        StatusCode::FORBIDDEN,
        ErrorCode::Forbidden,
        FORBIDDEN_MESSAGE.into(),
    )
}

/// The startup warning stating the two trust conditions of gateway identity.
pub(crate) fn log_trust_conditions(config: &crate::ServerConfig) {
    let Some(gateway) = config.authentication().gateway() else {
        return;
    };
    let trusted_peers = gateway.trusted_peers().map(|peers| {
        peers
            .iter()
            .map(PeerRange::to_string)
            .collect::<Vec<_>>()
            .join(",")
    });
    tracing::warn!(
        address = %config.address(),
        trusted_peers = trusted_peers.as_deref().unwrap_or("any"),
        "gateway identity enabled: Knotrel trusts the X-Knotrel-Auth-* headers of every request. \
         Required: (1) the gateway strips or overwrites these headers on every forwarded request; \
         (2) only the gateway can reach this listener"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn head<'a>(headers: &'a HeaderMap, peer: Option<SocketAddr>) -> RequestHead<'a> {
        RequestHead {
            method: "GET",
            path: "/v1/info",
            headers,
            peer,
            certificate: None,
        }
    }

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.append(
                axum::http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        map
    }

    fn reason(pairs: &[(&str, &str)]) -> &'static str {
        let map = headers(pairs);
        GatewayIdentity::new()
            .authenticate(&head(&map, None))
            .unwrap_err()
            .reason()
    }

    #[test]
    fn parses_a_full_identity() {
        let map = headers(&[
            ("X-Knotrel-Auth-Subject", "CN=feeder 1, O=Acme"),
            ("x-knotrel-auth-tenant", "acme"),
            (
                "x-knotrel-auth-roles",
                " feeder-control ,feeder-data,, import",
            ),
        ]);
        let principal = GatewayIdentity::new()
            .authenticate(&head(&map, None))
            .unwrap();
        assert_eq!(principal.subject(), "CN=feeder 1, O=Acme");
        assert_eq!(principal.tenant().unwrap().as_str(), "acme");
        assert_eq!(
            principal.roles().collect::<Vec<_>>(),
            [Action::FeederControl, Action::FeederData, Action::Import]
        );
    }

    #[test]
    fn cluster_mode_accepts_the_cluster_admin_role() {
        let map = headers(&[
            ("x-knotrel-auth-subject", "operator"),
            ("x-knotrel-auth-roles", "read,cluster-admin"),
        ]);
        let cluster = ClusterGatewayIdentity(GatewayIdentity::new());
        let principal = cluster.authenticate(&head(&map, None)).unwrap();
        assert_eq!(
            principal.roles().collect::<Vec<_>>(),
            [Action::Read, Action::ClusterAdmin]
        );
        let map = headers(&[
            ("x-knotrel-auth-subject", "operator"),
            ("x-knotrel-auth-roles", "cluster-admin,admin"),
        ]);
        assert_eq!(
            cluster
                .authenticate(&head(&map, None))
                .unwrap_err()
                .reason(),
            "unknown_role"
        );
    }

    #[test]
    fn rejects_malformed_identities() {
        assert_eq!(reason(&[]), "missing_subject");
        assert_eq!(
            reason(&[("x-knotrel-auth-roles", "read")]),
            "missing_subject"
        );
        assert_eq!(
            reason(&[("x-knotrel-auth-subject", " padded")]),
            "malformed_subject"
        );
        assert_eq!(
            reason(&[("x-knotrel-auth-subject", &"a".repeat(257))]),
            "malformed_subject"
        );
        assert_eq!(
            reason(&[
                ("x-knotrel-auth-subject", "a"),
                ("x-knotrel-auth-subject", "b")
            ]),
            "duplicate_identity_header"
        );
        assert_eq!(
            reason(&[
                ("x-knotrel-auth-subject", "a"),
                ("x-knotrel-auth-admin", "1")
            ]),
            "unknown_identity_header"
        );
        assert_eq!(
            reason(&[
                ("x-knotrel-auth-subject", "a"),
                ("x-knotrel-auth-tenant", "ACME")
            ]),
            "malformed_tenant"
        );
        assert_eq!(
            reason(&[
                ("x-knotrel-auth-subject", "a"),
                ("x-knotrel-auth-roles", "read,admin")
            ]),
            "unknown_role"
        );
        assert_eq!(
            reason(&[
                ("x-knotrel-auth-subject", "a"),
                ("x-knotrel-auth-roles", "Read")
            ]),
            "unknown_role"
        );
        // Without cluster mode `cluster-admin` is unknown, as in 1.4, alone
        // or among valid roles.
        for roles in ["cluster-admin", "read,cluster-admin,mutate"] {
            assert_eq!(
                reason(&[
                    ("x-knotrel-auth-subject", "a"),
                    ("x-knotrel-auth-roles", roles)
                ]),
                "unknown_role"
            );
        }
        let many = vec!["read"; 17].join(",");
        assert_eq!(
            reason(&[
                ("x-knotrel-auth-subject", "a"),
                ("x-knotrel-auth-roles", &many)
            ]),
            "too_many_roles"
        );
        let sixteen = vec!["read"; 16].join(",");
        let map = headers(&[
            ("x-knotrel-auth-subject", "a"),
            ("x-knotrel-auth-roles", &sixteen),
        ]);
        assert!(
            GatewayIdentity::new()
                .authenticate(&head(&map, None))
                .is_ok()
        );
        let mut binary = HeaderMap::new();
        binary.insert(
            SUBJECT_HEADER,
            HeaderValue::from_bytes(b"caf\xc3\xa9").unwrap(),
        );
        assert_eq!(
            GatewayIdentity::new()
                .authenticate(&head(&binary, None))
                .unwrap_err()
                .reason(),
            "malformed_subject"
        );
    }

    #[test]
    fn peer_allowlist_fails_closed() {
        let map = headers(&[("x-knotrel-auth-subject", "gw")]);
        let gateway =
            GatewayIdentity::new().with_trusted_peers(vec!["10.0.0.0/8".parse().unwrap()]);
        let inside: SocketAddr = "10.1.2.3:4000".parse().unwrap();
        let mapped: SocketAddr = "[::ffff:10.1.2.3]:4000".parse().unwrap();
        let outside: SocketAddr = "192.168.1.1:4000".parse().unwrap();
        assert!(gateway.authenticate(&head(&map, Some(inside))).is_ok());
        assert!(gateway.authenticate(&head(&map, Some(mapped))).is_ok());
        for peer in [Some(outside), None] {
            assert_eq!(
                gateway
                    .authenticate(&head(&map, peer))
                    .unwrap_err()
                    .reason(),
                "peer_not_trusted"
            );
        }
        let empty = GatewayIdentity::new().with_trusted_peers(Vec::new());
        assert!(empty.authenticate(&head(&map, Some(inside))).is_err());
    }

    #[test]
    fn peer_ranges_parse_strictly() {
        for valid in [
            "127.0.0.1",
            "0.0.0.0/0",
            "10.0.0.0/8",
            "::1",
            "fd00::/8",
            "::/0",
        ] {
            assert!(valid.parse::<PeerRange>().is_ok(), "{valid}");
        }
        for invalid in [
            "",
            "10.0.0.0/",
            "10.0.0.0/33",
            "::/129",
            "10.0.0.0/+8",
            "host",
            "10.0.0.0/8/8",
        ] {
            assert!(invalid.parse::<PeerRange>().is_err(), "{invalid}");
        }
        let v6: PeerRange = "fd00::/8".parse().unwrap();
        assert!(v6.contains("fd12::1".parse().unwrap()));
        assert!(!v6.contains("fe80::1".parse().unwrap()));
        assert!(!v6.contains("10.0.0.1".parse().unwrap()));
        let host: PeerRange = "::1".parse().unwrap();
        assert!(host.contains("::1".parse().unwrap()));
        assert!(
            "::/0"
                .parse::<PeerRange>()
                .unwrap()
                .contains("2001:db8::1".parse().unwrap())
        );
        let any: PeerRange = "0.0.0.0/0".parse().unwrap();
        assert!(any.contains("203.0.113.9".parse().unwrap()));
        assert!(!any.contains("::1".parse().unwrap()));
        assert_eq!(
            "10.0.0.1".parse::<PeerRange>().unwrap().to_string(),
            "10.0.0.1/32"
        );
    }

    #[test]
    fn roles_grant_only_their_action() {
        for granted in Action::ALL {
            let principal = Principal::new("p").unwrap().with_role(granted);
            for action in Action::ALL {
                let result = RoleAuthorizer.authorize(&principal, action, &Resource::Server);
                assert_eq!(result.is_ok(), action == granted, "{granted} -> {action}");
            }
        }
        let local = Principal::local();
        assert!(Action::ALL.iter().all(|action| local.has_role(*action)));
    }

    #[test]
    fn tenant_scoping() {
        let acme = TenantId::new("acme").unwrap();
        let owned = Resource::graph("g", Some(acme.clone()));
        let open = Resource::graph("g", None);
        let tenantless = Principal::new("p").unwrap().with_role(Action::Read);
        let member = tenantless.clone().with_tenant(acme);
        let stranger = tenantless
            .clone()
            .with_tenant(TenantId::new("globex").unwrap());
        assert!(
            RoleAuthorizer
                .authorize(&member, Action::Read, &owned)
                .is_ok()
        );
        for principal in [&tenantless, &stranger] {
            assert_eq!(
                RoleAuthorizer
                    .authorize(principal, Action::Read, &owned)
                    .unwrap_err()
                    .reason(),
                "tenant_mismatch"
            );
            assert!(
                RoleAuthorizer
                    .authorize(principal, Action::Read, &open)
                    .is_ok()
            );
        }
    }

    #[test]
    fn debug_output_redacts_identity() {
        let principal = Principal::new("alice@example.com")
            .unwrap()
            .with_tenant(TenantId::new("secret-tenant").unwrap())
            .with_role(Action::Read);
        let debug = format!("{principal:?}");
        assert!(!debug.contains("alice"), "{debug}");
        assert!(!debug.contains("secret-tenant"), "{debug}");
        assert!(debug.contains("Read"), "{debug}");
    }

    #[test]
    fn display_debug_and_defaults_name_no_values() {
        assert_eq!(Action::Mutate.to_string(), "mutate");
        assert_eq!(TenantId::new("acme").unwrap().to_string(), "acme");
        assert_eq!(
            TenantId::new("NOPE").unwrap_err().to_string(),
            "invalid tenant identifier"
        );
        assert_eq!(
            Unauthenticated::new("missing_subject").to_string(),
            "unauthenticated: missing_subject"
        );
        let forbidden = Forbidden::new("missing_role");
        assert_eq!(forbidden.reason(), "missing_role");
        assert_eq!(forbidden.to_string(), "forbidden: missing_role");
        assert!(Principal::new(" x").is_err());

        let none = Authentication::default();
        assert!(!none.is_enabled());
        assert_eq!(none.mode(), None);
        assert!(none.checks(false).is_none());
        assert!(!none.needs_peer());
        assert_eq!(format!("{none:?}"), "Authentication::None");
        let gateway = Authentication::gateway_identity(
            GatewayIdentity::new().with_trusted_peers(vec!["10.0.0.5".parse().unwrap()]),
        );
        assert!(gateway.needs_peer());
        assert!(format!("{gateway:?}").starts_with("Authentication::GatewayIdentity"));
        assert_eq!(gateway.checks(false).unwrap().mode, "gateway-identity");
        let custom =
            Authentication::custom(Arc::new(GatewayIdentity::new()), Arc::new(RoleAuthorizer));
        assert_eq!(format!("{custom:?}"), "Authentication::Custom");
        assert!(custom.gateway().is_none());
        assert!(!custom.needs_peer());
        assert_eq!(custom.checks(true).unwrap().mode, "custom");
    }

    #[test]
    fn trust_conditions_are_logged_only_for_gateway_identity() {
        // Exercised for both shapes; the content is asserted in tests/auth_logs.rs.
        log_trust_conditions(&crate::ServerConfig::default());
        let peers = GatewayIdentity::new().with_trusted_peers(vec![
            "10.0.0.5".parse().unwrap(),
            "fd00::/8".parse().unwrap(),
        ]);
        log_trust_conditions(
            &crate::ServerConfig::default()
                .with_authentication(Authentication::gateway_identity(peers)),
        );
        assert!(
            "10.0.0.0/300".parse::<PeerRange>().is_err(),
            "prefix beyond u8 is refused"
        );
    }

    #[test]
    fn every_route_has_an_action() {
        for route in Route::ALL {
            let Some((action, resource)) = route_action(route) else {
                // Graph resource routes authorize in their handlers.
                assert!(matches!(
                    route,
                    Route::Graphs
                        | Route::Graph
                        | Route::Backups
                        | Route::Backup
                        | Route::BackupRestore
                ));
                continue;
            };
            let expected = match route {
                Route::Health | Route::Ready | Route::ClusterReady => Action::Probe,
                Route::Metrics => Action::Metrics,
                Route::FeederGap => Action::FeederControl,
                _ => action,
            };
            assert_eq!(action, expected);
            assert_eq!(
                resource == Resource::Server,
                matches!(
                    route,
                    Route::Health | Route::Ready | Route::ClusterReady | Route::Metrics
                )
            );
        }
    }

    #[test]
    fn rate_limits_and_audit_levels_parse_and_describe_themselves() {
        assert_eq!(RatePeriod::Second.as_str(), "second");
        assert_eq!(RatePeriod::Minute.as_str(), "minute");
        assert_eq!(
            RatePeriod::Second.duration(),
            std::time::Duration::from_secs(1)
        );
        assert_eq!(
            RatePeriod::Minute.duration(),
            std::time::Duration::from_secs(60)
        );
        let limit: RateLimit = "5/s".parse().unwrap();
        assert_eq!((limit.requests(), limit.period()), (5, RatePeriod::Second));
        for bad in [
            "5",
            "5/h",
            "/s",
            "+5/s",
            "0/s",
            "1000001/min",
            "99999999999/s",
        ] {
            assert!(bad.parse::<RateLimit>().is_err(), "{bad}");
        }
        assert!(RateLimit::per_second(1).unwrap().with_burst(0).is_err());
        assert!(RateLimit::per_minute(0).is_err());

        for (text, level) in [
            ("off", AuditLevel::Off),
            ("changes", AuditLevel::Changes),
            ("all", AuditLevel::All),
        ] {
            assert_eq!(text.parse::<AuditLevel>().unwrap(), level);
            assert_eq!(level.as_str(), text);
        }
        assert!("ALL".parse::<AuditLevel>().is_err());

        // Both controls need a verified identity.
        assert!(Authentication::none().with_audit(AuditLevel::Off).is_ok());
        assert!(Authentication::none().with_audit(AuditLevel::All).is_err());
        assert!(Authentication::none().with_rate_limit(limit).is_err());
        let gateway = Authentication::gateway_identity(GatewayIdentity::new())
            .with_rate_limit(limit.with_burst(9).unwrap())
            .unwrap()
            .with_audit(AuditLevel::Changes)
            .unwrap();
        let text = format!("{gateway:?}");
        assert!(
            text.ends_with(" rate_limit=5/second burst=9 audit=changes"),
            "{text}"
        );
        let plain = format!(
            "{:?}",
            Authentication::gateway_identity(GatewayIdentity::new())
        );
        assert!(
            !plain.contains("rate_limit") && !plain.contains("audit"),
            "{plain}"
        );
    }
}
