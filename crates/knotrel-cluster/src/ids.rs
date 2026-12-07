//! Identifiers and counters of the control plane.

use std::fmt;
use std::num::NonZeroU64;
use std::sync::Arc;

use crate::error::ControlPlaneError;

fn invalid(detail: impl Into<String>) -> ControlPlaneError {
    ControlPlaneError::Invalid(detail.into())
}

/// The identifier of a cluster node (`KNOTREL_CLUSTER_NODE_ID`).
///
/// 1 to [`Self::MAX_LEN`] bytes of ASCII letters, digits, `.`, `_` and `-`.
/// The identifier names the node in hints, in control-plane keys and in the
/// control plane's access rules, so it is restricted to characters that need
/// no escaping in any of them. It is not a graph vertex: graph vertices are
/// `knotrel_core::NodeId`.
///
/// ```
/// use knotrel_cluster::ClusterNodeId;
///
/// let node = ClusterNodeId::new("n1")?;
/// assert_eq!(node.as_str(), "n1");
/// assert!(ClusterNodeId::new("n/1").is_err());
/// assert!(ClusterNodeId::new("").is_err());
/// # Ok::<(), knotrel_cluster::ControlPlaneError>(())
/// ```
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClusterNodeId(Arc<str>);

impl ClusterNodeId {
    /// Maximum length of a node identifier, in bytes.
    pub const MAX_LEN: usize = 64;

    /// Validates a node identifier.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] if `id` is empty, longer than
    /// [`Self::MAX_LEN`] bytes, or contains a character other than ASCII
    /// letters, digits, `.`, `_` and `-`.
    pub fn new(id: impl Into<String>) -> Result<Self, ControlPlaneError> {
        let id = id.into();
        if id.is_empty() || id.len() > Self::MAX_LEN {
            return Err(invalid("node id must be 1 to 64 bytes"));
        }
        if !id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        {
            return Err(invalid(
                "node id may contain only ASCII letters, digits, '.', '_' and '-'",
            ));
        }
        Ok(Self(id.into()))
    }

    /// The identifier as text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ClusterNodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ClusterNodeId").field(&&*self.0).finish()
    }
}

impl fmt::Display for ClusterNodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The identifier of a created graph, as the runtime's `GraphId` writes it.
///
/// The control plane treats it as opaque text: 1 to [`Self::MAX_LEN`] bytes
/// without control characters. The default graph (`default`) is never in the
/// cluster catalog ([ADR 0024](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0024-whole-graph-distribution.md)
/// decision 2), so that identifier is refused.
///
/// ```
/// use knotrel_cluster::GraphId;
///
/// let graph = GraphId::new("g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90")?;
/// assert_eq!(graph.to_string(), "g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90");
/// assert!(GraphId::new("default").is_err());
/// # Ok::<(), knotrel_cluster::ControlPlaneError>(())
/// ```
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GraphId(Arc<str>);

impl GraphId {
    /// Maximum length of a graph identifier, in bytes.
    pub const MAX_LEN: usize = 256;

    /// Validates a graph identifier.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] if `id` is empty, longer than
    /// [`Self::MAX_LEN`] bytes, contains a control character, or is the
    /// default graph's `default`.
    pub fn new(id: impl Into<String>) -> Result<Self, ControlPlaneError> {
        let id = id.into();
        if id.is_empty() || id.len() > Self::MAX_LEN {
            return Err(invalid("graph id must be 1 to 256 bytes"));
        }
        if id.chars().any(char::is_control) {
            return Err(invalid("graph id must not contain control characters"));
        }
        if id == "default" {
            return Err(invalid("the default graph is not in the cluster catalog"));
        }
        Ok(Self(id.into()))
    }

    /// The identifier as text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for GraphId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("GraphId").field(&&*self.0).finish()
    }
}

impl fmt::Display for GraphId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The tenant that owns a graph, with the runtime's two kinds of tenant.
///
/// [`TenantId::local_default`] is the tenant of a server without
/// authentication. It is a distinct value, not a name, so a named tenant
/// called `default` is a different tenant.
///
/// ```
/// use knotrel_cluster::TenantId;
///
/// let acme = TenantId::named("acme")?;
/// assert_eq!(acme.name(), Some("acme"));
/// assert_ne!(acme, TenantId::local_default());
/// assert!(TenantId::named("").is_err());
/// # Ok::<(), knotrel_cluster::ControlPlaneError>(())
/// ```
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TenantId(Option<Arc<str>>);

impl TenantId {
    /// Maximum length of a tenant name, in bytes (the runtime's bound).
    pub const MAX_LEN: usize = 256;

    /// The tenant of a server without authentication.
    #[must_use]
    pub fn local_default() -> Self {
        Self(None)
    }

    /// A named tenant.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] if `name` is empty, longer than
    /// [`Self::MAX_LEN`] bytes or contains a control character.
    pub fn named(name: impl Into<String>) -> Result<Self, ControlPlaneError> {
        let name = name.into();
        if name.is_empty() || name.len() > Self::MAX_LEN {
            return Err(invalid("tenant name must be 1 to 256 bytes"));
        }
        if name.chars().any(char::is_control) {
            return Err(invalid("tenant name must not contain control characters"));
        }
        Ok(Self(Some(name.into())))
    }

    /// The tenant's name, or `None` for [`Self::local_default`].
    #[must_use]
    pub fn name(&self) -> Option<&str> {
        self.0.as_deref()
    }

    /// Whether this is [`Self::local_default`].
    #[must_use]
    pub fn is_local_default(&self) -> bool {
        self.0.is_none()
    }
}

impl fmt::Debug for TenantId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            None => f.write_str("TenantId(<local default>)"),
            Some(name) => f.debug_tuple("TenantId").field(&&**name).finish(),
        }
    }
}

/// An ownership epoch ([ADR 0026](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md)).
///
/// A 64-bit counter that only grows: every claim of a graph, a re-claim by
/// the same node included, sets the catalog epoch to the next value. A graph
/// that was never claimed has epoch 0, and its owner's first claim is
/// epoch 1 ([ADR 0030](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md)).
///
/// ```
/// use knotrel_cluster::Epoch;
///
/// assert_eq!(Epoch::ZERO.next(), Some(Epoch::new(1)));
/// assert_eq!(Epoch::new(u64::MAX).next(), None);
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Epoch(u64);

impl Epoch {
    /// The epoch of a graph that was never claimed.
    pub const ZERO: Self = Self(0);

    /// The epoch with this value.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// The counter's value.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// The epoch of the next claim, or `None` once the counter is exhausted.
    #[must_use]
    pub const fn next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }
}

impl fmt::Display for Epoch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// A revision of the control plane's store.
///
/// The store has one counter that grows with every successful write
/// transaction. Each value read from the store carries the revision of the
/// transaction that last changed it ([`Versioned`](crate::Versioned)), and
/// guarded transactions compare that revision, so a change made meanwhile by
/// another node makes them fail. For etcd this is a key's `mod_revision`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Revision(u64);

impl Revision {
    /// The revision before any write.
    pub const ZERO: Self = Self(0);

    /// The revision with this value.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// The counter's value.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for Revision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// The identifier of the etcd cluster behind the control plane (etcd's
/// `cluster_id`, in every response header; new in 1.5.0, Experimental).
/// A node records it in its data directory at its first join and refuses
/// to join another cluster afterwards, since the catalog's ownership stamps
/// only mean something against the cluster that granted them. Shown as 16
/// hexadecimal digits, as etcd logs it.
///
/// ```
/// use knotrel_cluster::EtcdClusterId;
///
/// let id = EtcdClusterId::new(0xcdf8_1819_4e3a_8c32).unwrap();
/// assert_eq!(id.to_string(), "cdf818194e3a8c32");
/// assert_eq!(id.get(), 0xcdf8_1819_4e3a_8c32);
/// assert!(EtcdClusterId::new(0).is_none());
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct EtcdClusterId(NonZeroU64);

impl EtcdClusterId {
    /// The identifier with this value; none for 0, which no cluster has.
    #[must_use]
    pub const fn new(value: u64) -> Option<Self> {
        match NonZeroU64::new(value) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    /// The identifier's value.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }
}

impl fmt::Display for EtcdClusterId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

/// The identifier of a node lease in the control plane.
///
/// A node holds one lease. Its registration and its ownership claims are
/// bound to it, and disappear with it when it expires or is revoked
/// ([ADR 0026](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md)
/// decision 2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LeaseId(u64);

impl LeaseId {
    /// The lease with this identifier.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// The identifier's value.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for LeaseId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:x}", self.0)
    }
}

/// The time-to-live of a lease, in whole seconds (etcd's unit).
///
/// ```
/// use knotrel_cluster::LeaseTtl;
///
/// let ttl = LeaseTtl::from_secs(10)?;
/// assert_eq!(ttl.as_secs(), 10);
/// assert!(LeaseTtl::from_secs(0).is_err());
/// # Ok::<(), knotrel_cluster::ControlPlaneError>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LeaseTtl(u64);

impl LeaseTtl {
    /// Longest accepted time-to-live: one day.
    pub const MAX_SECS: u64 = 86_400;

    /// A time-to-live of `secs` seconds.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] unless `1 <= secs <= MAX_SECS`.
    pub fn from_secs(secs: u64) -> Result<Self, ControlPlaneError> {
        if secs == 0 || secs > Self::MAX_SECS {
            return Err(invalid("lease time-to-live must be 1 to 86400 seconds"));
        }
        Ok(Self(secs))
    }

    /// The time-to-live in seconds.
    #[must_use]
    pub const fn as_secs(self) -> u64 {
        self.0
    }

    /// The time-to-live as a [`Duration`](std::time::Duration).
    #[must_use]
    pub const fn as_duration(self) -> std::time::Duration {
        std::time::Duration::from_secs(self.0)
    }
}

/// A creation idempotency key (`Idempotency-Key` of `POST /v1/graphs`).
///
/// 1 to [`MAX_CREATION_KEY_BYTES`](crate::MAX_CREATION_KEY_BYTES) bytes, as
/// in 1.4 ([ADR 0022](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0022-persistent-catalog-and-idempotent-creation.md)).
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CreationKey(Arc<str>);

impl CreationKey {
    /// Validates a key.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] if `key` is empty or longer than
    /// [`MAX_CREATION_KEY_BYTES`](crate::MAX_CREATION_KEY_BYTES).
    pub fn new(key: impl Into<String>) -> Result<Self, ControlPlaneError> {
        let key = key.into();
        if key.is_empty() || key.len() > crate::MAX_CREATION_KEY_BYTES {
            return Err(invalid("creation key must be 1 to 256 bytes"));
        }
        Ok(Self(key.into()))
    }

    /// The key as text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for CreationKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("CreationKey").field(&&*self.0).finish()
    }
}

/// The digest of a creation request, compared on a retry with the same key.
///
/// 1 to [`Self::MAX_LEN`] bytes; the server uses SHA-256, as in 1.4.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RequestDigest(Arc<[u8]>);

impl RequestDigest {
    /// Maximum length of a digest, in bytes (the 1.4 bound).
    pub const MAX_LEN: usize = 64;

    /// Validates a digest.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] if `digest` is empty or longer than
    /// [`Self::MAX_LEN`] bytes.
    pub fn new(digest: impl Into<Vec<u8>>) -> Result<Self, ControlPlaneError> {
        let digest = digest.into();
        if digest.is_empty() || digest.len() > Self::MAX_LEN {
            return Err(invalid("request digest must be 1 to 64 bytes"));
        }
        Ok(Self(digest.into()))
    }

    /// The digest's bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}
