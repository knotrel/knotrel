//! The etcd v3 implementation of [`ControlPlane`].

mod auth;
pub(crate) mod codec;
#[cfg(test)]
mod fake;
#[allow(dead_code, reason = "wired to the server in W3 (#409)")]
pub(crate) mod layout2;
mod observer;
mod transport;
mod watch;

#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value as Json, json};

use crate::auth::{AuthProbe, EtcdAuth};
use crate::error::{Conflict, ControlPlaneError};
use crate::ids::{
    ClusterNodeId, Epoch, EtcdClusterId, GraphId, LeaseId, LeaseTtl, Revision, TenantId,
};
use crate::model::{
    CatalogEntry, Claim, ClaimRequest, CreateOutcome, CutoverPosition, Drain, GraphPage,
    LeaseGrant, MigrationRecord, MoveRequest, NewGraph, NewMigration, NewMoveRequest,
    NodeRegistration, PromotionRequest, ReplicaSetChange, Reservation, TransferRequest, Versioned,
    WatchScope,
};
use crate::plane::{BoxFuture, ControlPlane, ControlPlaneResult, Watcher};
use crate::rules::{self, Plan, TenantState, View, Write};
use crate::token::TransferToken;

pub use observer::{EtcdAuthOutcome, EtcdAuthReason, EtcdObserver, EtcdOutcome, EtcdRpc};

use codec::{Key, Layout, prefix_end};
pub(crate) use codec::{base64_decode, base64_encode};
use transport::{Failure, Lane, Transport};

/// How often a transaction is retried when a value it read changed before
/// it was applied. Each retry re-reads and re-checks every precondition.
const MAX_ATTEMPTS: usize = 32;

/// Settings of [`EtcdControlPlane`].
///
/// ```
/// use knotrel_cluster::EtcdConfig;
///
/// let config = EtcdConfig::new(
///     vec!["https://etcd-0.internal:2379".into(), "https://etcd-1.internal:2379".into()],
///     "/etc/knotrel/etcd-ca.pem",
///     "/etc/knotrel/n1.pem",
///     "/etc/knotrel/n1-key.pem",
/// );
/// assert_eq!(config.prefix, EtcdConfig::DEFAULT_PREFIX);
/// assert_eq!(config.request_timeout, EtcdConfig::DEFAULT_REQUEST_TIMEOUT);
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EtcdConfig {
    /// etcd client URLs, each `https://host:port`. Requests go to the last
    /// endpoint that answered, and to the next one when it cannot be reached.
    pub endpoints: Vec<String>,
    /// PEM file of the certificate authorities that sign etcd's server
    /// certificates.
    pub ca_file: PathBuf,
    /// PEM file of this node's client certificate chain.
    pub cert_file: PathBuf,
    /// PEM file of this node's private key (PKCS #8, PKCS #1 or SEC 1).
    pub key_file: PathBuf,
    /// Prefix of every key, ending with `/`. Several clusters can share one
    /// etcd with different prefixes.
    pub prefix: String,
    /// Bound of one request, from sending it to its complete answer. A write
    /// that reaches it fails with [`ControlPlaneError::OutcomeUnknown`].
    pub request_timeout: Duration,
}

impl EtcdConfig {
    /// The default key prefix.
    pub const DEFAULT_PREFIX: &'static str = "/knotrel/";
    /// The default request timeout: 5 seconds.
    pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

    /// Settings with the default prefix and request timeout.
    #[must_use]
    pub fn new(
        endpoints: Vec<String>,
        ca_file: impl Into<PathBuf>,
        cert_file: impl Into<PathBuf>,
        key_file: impl Into<PathBuf>,
    ) -> Self {
        Self {
            endpoints,
            ca_file: ca_file.into(),
            cert_file: cert_file.into(),
            key_file: key_file.into(),
            prefix: Self::DEFAULT_PREFIX.to_owned(),
            request_timeout: Self::DEFAULT_REQUEST_TIMEOUT,
        }
    }
}

/// A [`ControlPlane`] backed by an etcd v3 cluster
/// ([ADR 0025](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0025-etcd-control-plane.md)).
///
/// It talks to etcd's JSON gateway (the `/v3/...` HTTP API that every etcd
/// v3 server serves on its client port) over HTTP/1.1 with TLS and a client
/// certificate, so etcd's access rules can identify each node. Operations
/// need a Tokio runtime.
///
/// When etcd requires client certificates (`--client-cert-auth`), its gateway
/// calls etcd's gRPC service with etcd's own server certificate, so that
/// certificate must also allow client authentication (extended key usage
/// `clientAuth` as well as `serverAuth`). Otherwise every request fails with
/// "tls: bad certificate".
///
/// # Transactions
///
/// Each write reads the values its preconditions depend on at one revision,
/// checks the preconditions, and applies its changes in one etcd transaction
/// that compares the modification revision of every value it read. If one
/// changed meanwhile, nothing is applied and the operation starts again
/// (at most 32 times, then it fails with
/// [`ControlPlaneError::Unavailable`]). So the preconditions hold at the
/// revision of the change, as the [`ControlPlane`] contract requires. The
/// preconditions are the same code as [`MemoryControlPlane`](crate::MemoryControlPlane)'s.
///
/// Claims and registrations are etcd keys attached to the node's lease, so
/// etcd removes them when the lease expires. The key layout is described on
/// the [repository](https://github.com/knotrel/knotrel/blob/main/crates/knotrel-cluster/src/etcd/codec.rs).
///
/// # Errors
///
/// A request that may have reached etcd without a complete answer (a
/// timeout, a broken connection, or an etcd error such as "request timed
/// out") fails with [`ControlPlaneError::OutcomeUnknown`] for a write; any
/// other failure is [`ControlPlaneError::Unavailable`].
#[derive(Debug)]
pub struct EtcdControlPlane {
    /// Shared with the watches, which open their stream again on their
    /// own ([`watch::EtcdWatcher`]).
    transport: Arc<Transport>,
    layout: Layout,
    auth: Arc<auth::Authenticator>,
}

impl EtcdControlPlane {
    /// Prepares a client: checks the settings and loads the TLS files. It
    /// opens no connection; the first operation does.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] if there is no endpoint, an endpoint is
    /// not `https://host:port`, the prefix does not start and end with `/`,
    /// the timeout is zero, or a TLS file cannot be read or parsed.
    pub fn connect(config: EtcdConfig) -> Result<Self, ControlPlaneError> {
        Self::connect_with_auth(config, EtcdAuth::none())
    }

    /// Prepares a client that authenticates to etcd as `auth` says
    /// ([ADR 0035](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md)):
    /// with [`EtcdAuthMode::Password`](crate::EtcdAuthMode::Password) or
    /// [`EtcdAuthMode::Transition`](crate::EtcdAuthMode::Transition) it
    /// authenticates as the etcd user on first use and sends the token with
    /// every request. Like [`Self::connect`], it opens no connection.
    ///
    /// With authentication on, etcd's gateway refuses a client certificate
    /// that has a common name, so the node's certificate must have none.
    /// Every request refused with code 16, or with code 3 "revision of auth
    /// store is old" or "user name is empty", applied nothing: the client
    /// authenticates again and retries it once.
    ///
    /// [`ControlPlane::probe_auth`] runs the authentication probe; after a
    /// probe finds authentication turned off without a rollback record,
    /// every other request fails with [`ControlPlaneError::Unavailable`]
    /// before anything is sent, keep-alives included, until a probe finds
    /// it on again.
    ///
    /// ```no_run
    /// use knotrel_cluster::{EtcdAuth, EtcdConfig, EtcdControlPlane};
    ///
    /// let config = EtcdConfig::new(
    ///     vec!["https://etcd-0.internal:2379".into()],
    ///     "/etc/knotrel/etcd-ca.pem",
    ///     "/etc/knotrel/n1.pem",
    ///     "/etc/knotrel/n1-key.pem",
    /// );
    /// let auth = EtcdAuth::password("n1", "/etc/knotrel/etcd-password");
    /// let cp = EtcdControlPlane::connect_with_auth(config, auth)?;
    /// # let _ = cp;
    /// # Ok::<(), knotrel_cluster::ControlPlaneError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Those of [`Self::connect`], and [`ControlPlaneError::Invalid`] when
    /// a mode other than `none` has no user name, or its password file
    /// cannot be read or is empty.
    pub fn connect_with_auth(
        config: EtcdConfig,
        auth: EtcdAuth,
    ) -> Result<Self, ControlPlaneError> {
        if !config.prefix.starts_with('/') || !config.prefix.ends_with('/') {
            return Err(ControlPlaneError::Invalid(
                "the etcd key prefix must start and end with '/'".to_owned(),
            ));
        }
        if config.request_timeout.is_zero() {
            return Err(ControlPlaneError::Invalid(
                "the etcd request timeout must not be zero".to_owned(),
            ));
        }
        let transport = Transport::new(
            &config.endpoints,
            &config.ca_file,
            &config.cert_file,
            &config.key_file,
            config.request_timeout,
        )?;
        let auth = Arc::new(auth::Authenticator::new(auth, &config.prefix)?);
        Ok(Self {
            transport: Arc::new(transport),
            layout: Layout::new(&config.prefix),
            auth,
        })
    }

    /// Tells `observer` of every request this client sends to etcd: which
    /// gateway call, how it ended and how long it took. A server uses it for
    /// its etcd metrics.
    #[must_use]
    pub fn with_observer(self, observer: std::sync::Arc<dyn EtcdObserver>) -> Self {
        self.transport.set_observer(observer);
        self
    }

    // ----- Gateway calls ------------------------------------------------------

    async fn call(&self, path: &str, body: &Json) -> Result<Json, Failure> {
        let body = serde_json::to_vec(body).expect("a JSON value always encodes");
        self.auth
            .post(&self.transport, Lane::Catalog, path, body)
            .await
    }

    /// A read, on the catalog connections, which the transport tries again
    /// on another member when one cannot serve it
    /// ([`Transport::post_read`]). The caller says that the request is a
    /// read; it is never guessed from the path. As a guard, only a range
    /// and a transaction made only of ranges (no comparison, no `failure`
    /// branch) are accepted: anything else is refused without being sent,
    /// so a write cannot be sent twice by mistake. A lease's time to live
    /// changes nothing either, but is not a linearizable read and does not
    /// take this route ([`Self::lease_alive`]).
    async fn read_call(&self, path: &str, body: &Json) -> Result<Json, Failure> {
        if !is_read(path, body) {
            return Err(Failure::NotSent(format!(
                "a request to {path} that may write was offered as a read"
            )));
        }
        let body = serde_json::to_vec(body).expect("a JSON value always encodes");
        self.auth
            .post_read(&self.transport, Lane::Catalog, path, body)
            .await
    }

    /// A lease call, on the connections reserved for them
    /// ([`Lane::Lease`]): catalog traffic cannot hold up a keep-alive.
    async fn lease_call(&self, path: &str, body: &Json) -> Result<Json, Failure> {
        let body = serde_json::to_vec(body).expect("a JSON value always encodes");
        self.auth
            .post(&self.transport, Lane::Lease, path, body)
            .await
    }

    async fn range(&self, body: Json) -> ControlPlaneResult<(u64, Vec<Kv>)> {
        let answer = self
            .read_call("/v3/kv/range", &body)
            .await
            .map_err(Failure::for_read)?;
        Ok((header_revision(&answer)?, kvs(&answer)?))
    }

    /// Reads `keys` at one revision into a [`Snapshot`].
    async fn snapshot(
        &self,
        keys: &[Key],
        alive: &HashMap<LeaseId, bool>,
    ) -> ControlPlaneResult<Snapshot> {
        let success: Vec<Json> = keys
            .iter()
            .map(|key| json!({"request_range": {"key": b64_key(&self.layout, key)}}))
            .collect();
        let answer = self
            .read_call("/v3/kv/txn", &json!({ "success": success }))
            .await
            .map_err(Failure::for_read)?;
        Snapshot::from_answer(&self.layout, keys, &answer, alive.clone())
    }

    /// Whether `lease` exists, for the rules that check this node's own
    /// lease before it registers or claims a graph
    /// ([`crate::rules::View::lease_alive`]): "not alive" refuses the registration or
    /// claim with [`Conflict::LeaseNotFound`]; "alive" lets the write go,
    /// and etcd refuses it if the lease is gone after all.
    ///
    /// Sent once ([`Self::call`]), never tried again on another member:
    /// etcd answers a lease's time to live from the lease table of the
    /// member that believes it leads, not through a linearizable read. A
    /// leader cut off from its peers keeps believing so until it steps
    /// down (about one election timeout), and in that time it answers "not
    /// found" for a lease granted through the new leader. A read that moved
    /// there after another member failed could then refuse a registration
    /// that would only have failed.
    async fn lease_alive(&self, lease: LeaseId) -> ControlPlaneResult<bool> {
        let answer = self
            .call(
                "/v3/lease/timetolive",
                &json!({"ID": lease.get().to_string()}),
            )
            .await
            .map_err(Failure::for_read)?;
        Ok(int(answer.get("TTL")).is_some_and(|ttl| ttl >= 0))
    }

    // ----- Transactions ------------------------------------------------------

    /// Reads `keys` (and whatever `more` asks for after reading them) into a
    /// [`Snapshot`], runs `rule`, and applies its plan guarded on every
    /// value read. See [`EtcdControlPlane`].
    ///
    /// Each attempt costs one read and at most one write round trip, plus one
    /// more read when `more` adds keys; there are at most [`MAX_ATTEMPTS`]
    /// attempts.
    async fn transact<T>(
        &self,
        keys: Vec<Key>,
        leases: &[LeaseId],
        more: impl Fn(&Snapshot) -> Vec<Key>,
        rule: impl Fn(&Snapshot) -> ControlPlaneResult<Plan<T>>,
    ) -> ControlPlaneResult<T> {
        let mut alive = HashMap::new();
        for lease in leases {
            alive.insert(*lease, self.lease_alive(*lease).await?);
        }
        let mut keys = keys;
        for _ in 0..MAX_ATTEMPTS {
            let snapshot = self.snapshot(&keys, &alive).await?;
            let extra: Vec<Key> = more(&snapshot)
                .into_iter()
                .filter(|key| !keys.contains(key))
                .collect();
            if !extra.is_empty() {
                keys.extend(extra);
                continue;
            }
            let plan = rule(&snapshot)?;
            if plan.writes.is_empty() {
                return Ok(plan.finish(Revision::new(snapshot.revision)));
            }
            let request = json!({
                "compare": compares(&self.layout, &snapshot),
                "success": operations(&self.layout, &snapshot, &plan.writes),
            });
            let answer = self
                .call("/v3/kv/txn", &request)
                .await
                .map_err(|failure| write_failure(failure, &plan.writes))?;
            if let Some(revision) = committed(&answer)? {
                return Ok(plan.finish(revision));
            }
        }
        Err(ControlPlaneError::Unavailable(format!(
            "the values kept changing; giving up after {MAX_ATTEMPTS} attempts"
        )))
    }
}

fn b64_key(layout: &Layout, key: &Key) -> String {
    base64_encode(layout.key(key).as_bytes())
}

/// The compares of a guarded write: every key read still has the
/// modification revision it was read at (0 for a key that was absent).
fn compares(layout: &Layout, snapshot: &Snapshot) -> Vec<Json> {
    snapshot
        .read
        .iter()
        .map(|(key, mod_revision)| {
            json!({
                "key": b64_key(layout, key),
                "target": "MOD",
                "result": "EQUAL",
                "mod_revision": mod_revision.to_string(),
            })
        })
        .collect()
}

/// The etcd operations of a plan's writes. Besides the values the rules
/// name, they keep the tenant index (one key per catalog entry) and the
/// transfer token (stored apart from its record, so that watches and
/// listings never carry it) in step.
fn operations(layout: &Layout, snapshot: &Snapshot, writes: &[Write]) -> Vec<Json> {
    let put = |key: &Key, value: &[u8], lease: Option<LeaseId>| {
        let mut request = json!({"key": b64_key(layout, key), "value": base64_encode(value)});
        if let Some(lease) = lease {
            request["lease"] = json!(lease.get().to_string());
        }
        json!({ "request_put": request })
    };
    let delete = |key: &Key| json!({"request_delete_range": {"key": b64_key(layout, key)}});
    let mut operations = Vec::new();
    for write in writes {
        match write {
            Write::PutEntry(entry) => {
                let key = Key::Entry(entry.graph.clone());
                operations.push(put(&key, &codec::encode_entry(entry), None));
                if snapshot.entry(&entry.graph).is_none() {
                    let index = Key::Index(entry.tenant.clone(), entry.graph.clone());
                    operations.push(put(&index, b"", None));
                }
            }
            Write::DeleteEntry(graph) => {
                operations.push(delete(&Key::Entry(graph.clone())));
                if let Some(entry) = snapshot.entry(graph) {
                    let index = Key::Index(entry.value.tenant.clone(), graph.clone());
                    operations.push(delete(&index));
                }
            }
            Write::PutClaim(claim) => {
                let key = Key::Claim(claim.graph.clone());
                operations.push(put(&key, &codec::encode_claim(claim), Some(claim.lease)));
            }
            Write::DeleteClaim(graph) => operations.push(delete(&Key::Claim(graph.clone()))),
            Write::PutMigration(record, token) => {
                let key = Key::Migration(record.graph.clone());
                operations.push(put(&key, &codec::encode_migration(record), None));
                if let Some(token) = token {
                    let key = Key::Token(record.graph.clone());
                    operations.push(put(&key, token.expose_hex().as_bytes(), None));
                }
            }
            Write::DeleteMigration(graph) => {
                operations.push(delete(&Key::Migration(graph.clone())));
                operations.push(delete(&Key::Token(graph.clone())));
            }
            Write::PutTenant(tenant, state) => {
                let key = Key::Tenant(tenant.clone());
                operations.push(put(&key, &codec::encode_tenant(state), None));
            }
            Write::PutNode(registration) => {
                let key = Key::Node(registration.node.clone());
                let value = codec::encode_node(registration);
                operations.push(put(&key, &value, Some(registration.lease)));
            }
            Write::PutReservations(node, reservations) => {
                let key = Key::Reservations(node.clone());
                if reservations.is_empty() {
                    operations.push(delete(&key));
                } else {
                    let value = codec::encode_reservations(reservations);
                    operations.push(put(&key, &value, None));
                }
            }
            Write::PutMove(request) => {
                let key = Key::Move(request.graph.clone());
                operations.push(put(&key, &codec::encode_move(request), None));
            }
            Write::DeleteMove(graph) => operations.push(delete(&Key::Move(graph.clone()))),
            Write::PutDrain(drain) => {
                let key = Key::Drain(drain.node.clone());
                operations.push(put(&key, &codec::encode_drain(drain), None));
            }
            Write::DeleteDrain(node) => operations.push(delete(&Key::Drain(node.clone()))),
        }
    }
    operations
}

/// The error of a guarded write that etcd did not answer with a result.
/// etcd refuses a put attached to a lease that no longer exists; the plan
/// attaches at most one lease.
fn write_failure(failure: Failure, writes: &[Write]) -> ControlPlaneError {
    if !failure.is_lease_not_found() {
        return failure.for_write();
    }
    let lease = writes
        .iter()
        .find_map(|write| match write {
            Write::PutClaim(claim) => Some(claim.lease),
            Write::PutNode(registration) => Some(registration.lease),
            _ => None,
        })
        .unwrap_or(LeaseId::new(0));
    ControlPlaneError::Conflict(Conflict::LeaseNotFound { lease })
}

/// The revision of a guarded write, or `None` when a compare failed.
fn committed(answer: &Json) -> ControlPlaneResult<Option<Revision>> {
    let succeeded = answer.get("succeeded").and_then(Json::as_bool) == Some(true);
    Ok(succeeded.then_some(Revision::new(header_revision(answer)?)))
}

/// A key-value pair as the gateway returns it.
#[derive(Debug, Default)]
struct Kv {
    key: Vec<u8>,
    value: Vec<u8>,
    mod_revision: u64,
    /// The revision that created the key; read for registrations only.
    create_revision: u64,
    lease: u64,
}

fn gateway_error(detail: &str) -> ControlPlaneError {
    ControlPlaneError::Unavailable(format!("unexpected answer from etcd: {detail}"))
}

/// An int64 field, which the gateway writes as a decimal string.
fn int(value: Option<&Json>) -> Option<i64> {
    match value? {
        Json::String(text) => text.parse().ok(),
        other => other.as_i64(),
    }
}

/// A non-negative int64 field; absent means 0, as in proto3 JSON.
fn uint(value: Option<&Json>) -> ControlPlaneResult<u64> {
    value.map_or(Ok(0), |value| {
        int(Some(value))
            .and_then(|value| u64::try_from(value).ok())
            .ok_or_else(|| gateway_error("invalid integer"))
    })
}

/// Whether a request to `path` with `body` is a linearizable read, which
/// changes nothing in etcd and answers the same on every member: a range, or
/// a transaction with no comparison, no `failure` branch and only ranges in
/// its `success` branch. The guard of [`EtcdControlPlane::read_call`].
fn is_read(path: &str, body: &Json) -> bool {
    match path {
        "/v3/kv/range" => true,
        "/v3/kv/txn" => {
            let empty = |field: &str| {
                body.get(field)
                    .is_none_or(|value| value.as_array().is_some_and(Vec::is_empty))
            };
            let ranges_only = body.get("success").is_none_or(|success| {
                success.as_array().is_some_and(|ops| {
                    ops.iter().all(|op| {
                        op.as_object()
                            .is_some_and(|op| op.len() == 1 && op.contains_key("request_range"))
                    })
                })
            });
            empty("compare") && empty("failure") && ranges_only
        }
        _ => false,
    }
}

fn header_revision(answer: &Json) -> ControlPlaneResult<u64> {
    uint(
        answer
            .get("header")
            .and_then(|header| header.get("revision")),
    )
}

/// The header's `cluster_id`, a uint64 (a JSON string, as proto3 JSON
/// encodes 64-bit integers).
fn header_cluster_id(answer: &Json) -> ControlPlaneResult<EtcdClusterId> {
    answer
        .get("header")
        .and_then(|header| header.get("cluster_id"))
        .and_then(|value| match value {
            Json::String(text) => text.parse().ok(),
            other => other.as_u64(),
        })
        .and_then(EtcdClusterId::new)
        .ok_or_else(|| gateway_error("missing or invalid cluster ID"))
}

/// A bytes field (base64); absent means empty.
fn bytes_field(value: Option<&Json>) -> ControlPlaneResult<Vec<u8>> {
    value.map_or(Ok(Vec::new()), |value| {
        value
            .as_str()
            .and_then(base64_decode)
            .ok_or_else(|| gateway_error("invalid bytes field"))
    })
}

fn kv(value: &Json) -> ControlPlaneResult<Kv> {
    Ok(Kv {
        key: bytes_field(value.get("key"))?,
        value: bytes_field(value.get("value"))?,
        mod_revision: uint(value.get("mod_revision"))?,
        create_revision: uint(value.get("create_revision"))?,
        lease: uint(value.get("lease"))?,
    })
}

fn kvs(answer: &Json) -> ControlPlaneResult<Vec<Kv>> {
    answer
        .get("kvs")
        .and_then(Json::as_array)
        .map_or(&[][..], Vec::as_slice)
        .iter()
        .map(kv)
        .collect()
}

/// The lease and time-to-live of a lease grant answer.
fn granted(answer: &Json, asked: LeaseTtl) -> ControlPlaneResult<LeaseGrant> {
    let lease = uint(answer.get("ID"))?;
    if lease == 0 {
        return Err(gateway_error("lease grant without an ID"));
    }
    let ttl = uint(answer.get("TTL"))?;
    Ok(LeaseGrant {
        lease: LeaseId::new(lease),
        ttl: LeaseTtl::from_secs(ttl).unwrap_or(asked),
    })
}

/// The remaining time-to-live of a keep-alive answer. etcd answers a lease
/// that no longer exists with a time-to-live of 0 (or none at all).
fn kept_alive(answer: &Json, lease: LeaseId) -> ControlPlaneResult<LeaseTtl> {
    let result = answer.get("result").unwrap_or(answer);
    let ttl = int(result.get("TTL")).unwrap_or(0);
    let ttl = u64::try_from(ttl).unwrap_or(0);
    if ttl == 0 {
        return Err(ControlPlaneError::Conflict(Conflict::LeaseNotFound {
            lease,
        }));
    }
    LeaseTtl::from_secs(ttl.min(LeaseTtl::MAX_SECS))
}

/// The values a transaction read, all at `revision`, decoded by kind.
#[derive(Debug, Default)]
struct Snapshot {
    revision: u64,
    /// Every key read with its modification revision, 0 when absent.
    read: Vec<(Key, u64)>,
    entries: HashMap<GraphId, Versioned<CatalogEntry>>,
    claims: HashMap<GraphId, Versioned<Claim>>,
    migrations: HashMap<GraphId, Versioned<MigrationRecord>>,
    tokens: HashMap<GraphId, TransferToken>,
    nodes: HashMap<ClusterNodeId, Versioned<NodeRegistration>>,
    tenants: HashMap<TenantId, TenantState>,
    reservations: HashMap<ClusterNodeId, Vec<Reservation>>,
    moves: HashMap<GraphId, Versioned<MoveRequest>>,
    drains: HashMap<ClusterNodeId, Versioned<Drain>>,
    /// Lease liveness checked before the read.
    alive: HashMap<LeaseId, bool>,
}

impl Snapshot {
    /// Decodes the answer of a read transaction of one range per key.
    fn from_answer(
        layout: &Layout,
        keys: &[Key],
        answer: &Json,
        alive: HashMap<LeaseId, bool>,
    ) -> ControlPlaneResult<Self> {
        let responses = answer
            .get("responses")
            .and_then(Json::as_array)
            .map_or(&[][..], Vec::as_slice);
        if responses.len() != keys.len() {
            return Err(gateway_error("a read answered the wrong number of ranges"));
        }
        let mut snapshot = Self {
            revision: header_revision(answer)?,
            alive,
            ..Self::default()
        };
        for (key, response) in keys.iter().zip(responses) {
            let range = response.get("response_range").unwrap_or(&Json::Null);
            let found = kvs(range)?.into_iter().next();
            let mod_revision = found.as_ref().map_or(0, |kv| kv.mod_revision);
            snapshot.read.push((key.clone(), mod_revision));
            if let Some(kv) = found {
                snapshot.insert(layout, key, &kv)?;
            }
        }
        Ok(snapshot)
    }

    fn insert(&mut self, layout: &Layout, key: &Key, kv: &Kv) -> ControlPlaneResult<()> {
        let name = layout.key(key);
        let revision = Revision::new(kv.mod_revision);
        let lease = LeaseId::new(kv.lease);
        let versioned = |value| Versioned { value, revision };
        match key {
            Key::Entry(graph) => {
                let value = codec::decode_entry(&name, &kv.value)?;
                self.entries.insert(graph.clone(), versioned(value));
            }
            Key::Claim(graph) => {
                let value = codec::decode_claim(&name, &kv.value, lease)?;
                self.claims
                    .insert(graph.clone(), Versioned { value, revision });
            }
            Key::Migration(graph) => {
                let value = codec::decode_migration(&name, &kv.value)?;
                self.migrations
                    .insert(graph.clone(), Versioned { value, revision });
            }
            Key::Token(graph) => {
                self.tokens
                    .insert(graph.clone(), codec::decode_token(&name, &kv.value)?);
            }
            Key::Node(node) => {
                let value = codec::decode_node(&name, &kv.value, lease)?;
                self.nodes
                    .insert(node.clone(), Versioned { value, revision });
            }
            Key::Tenant(tenant) => {
                let state = codec::decode_tenant(&name, &kv.value, tenant)?;
                self.tenants.insert(tenant.clone(), state);
            }
            Key::Reservations(node) => {
                let reservations = codec::decode_reservations(&name, &kv.value)?;
                self.reservations.insert(node.clone(), reservations);
            }
            Key::Move(graph) => {
                let value = codec::decode_move(&name, &kv.value)?;
                self.moves
                    .insert(graph.clone(), Versioned { value, revision });
            }
            Key::Drain(node) => {
                let value = codec::decode_drain(&name, &kv.value)?;
                self.drains
                    .insert(node.clone(), Versioned { value, revision });
            }
            // Index keys hold no value; only their existence matters.
            Key::Index(..) => {}
        }
        Ok(())
    }
}

impl View for Snapshot {
    fn entry(&self, graph: &GraphId) -> Option<&Versioned<CatalogEntry>> {
        self.entries.get(graph)
    }

    fn claim(&self, graph: &GraphId) -> Option<&Versioned<Claim>> {
        self.claims.get(graph)
    }

    fn migration(&self, graph: &GraphId) -> Option<&Versioned<MigrationRecord>> {
        self.migrations.get(graph)
    }

    fn token(&self, graph: &GraphId) -> Option<&TransferToken> {
        self.tokens.get(graph)
    }

    fn node(&self, node: &ClusterNodeId) -> Option<&Versioned<NodeRegistration>> {
        self.nodes.get(node)
    }

    fn tenant(&self, tenant: &TenantId) -> Option<&TenantState> {
        self.tenants.get(tenant)
    }

    fn reservations(&self, node: &ClusterNodeId) -> &[Reservation] {
        self.reservations.get(node).map_or(&[], Vec::as_slice)
    }

    fn move_request(&self, graph: &GraphId) -> Option<&Versioned<MoveRequest>> {
        self.moves.get(graph)
    }

    fn drain(&self, node: &ClusterNodeId) -> Option<&Versioned<Drain>> {
        self.drains.get(node)
    }

    /// A lease checked before the read answers as checked. Any other lease
    /// is taken as alive: a write attached to a lease that does not exist is
    /// refused by etcd, and that refusal becomes
    /// [`Conflict::LeaseNotFound`].
    fn lease_alive(&self, lease: LeaseId) -> bool {
        self.alive.get(&lease).copied().unwrap_or(true)
    }
}

fn graph_keys(graph: &GraphId) -> Vec<Key> {
    vec![
        Key::Entry(graph.clone()),
        Key::Claim(graph.clone()),
        Key::Migration(graph.clone()),
    ]
}

fn none(_: &Snapshot) -> Vec<Key> {
    Vec::new()
}

fn move_keys(graph: &GraphId) -> Vec<Key> {
    vec![Key::Move(graph.clone())]
}

/// The reservations of a move request's destination, which its end
/// releases.
fn move_more(snapshot: &Snapshot) -> Vec<Key> {
    snapshot
        .moves
        .values()
        .map(|request| Key::Reservations(request.value.destination.clone()))
        .collect()
}

/// Every value of a range answer, decoded with `decode` (given the key).
fn decode_all<T>(
    kvs: &[Kv],
    decode: impl Fn(&str, &Kv) -> ControlPlaneResult<T>,
) -> ControlPlaneResult<Vec<T>> {
    kvs.iter()
        .map(|kv| decode(&String::from_utf8_lossy(&kv.key), kv))
        .collect()
}

/// The graphs named by index keys under `prefix`, and whether more follow.
fn index_page(layout: &Layout, prefix: &str, kvs: &[Kv], limit: usize) -> (Vec<GraphId>, bool) {
    let mut graphs: Vec<GraphId> = kvs
        .iter()
        .filter_map(|kv| layout.index_graph(prefix, &String::from_utf8_lossy(&kv.key)))
        .collect();
    let more = graphs.len() > limit;
    graphs.truncate(limit);
    (graphs, more)
}

/// A page of at most `limit` entries out of `entries`, read with one more
/// than `limit` to learn whether more follow.
fn entry_page(mut entries: Vec<Versioned<CatalogEntry>>, limit: usize) -> GraphPage {
    let more = entries.len() > limit;
    entries.truncate(limit);
    let next_after = more
        .then(|| entries.last().map(|entry| entry.value.graph.clone()))
        .flatten();
    GraphPage {
        entries,
        next_after,
    }
}

impl ControlPlane for EtcdControlPlane {
    fn current_revision(&self) -> BoxFuture<'_, ControlPlaneResult<Revision>> {
        Box::pin(async move {
            let key = base64_encode(self.layout.prefix().as_bytes());
            let (revision, _) = self
                .range(json!({"key": key, "limit": "1", "keys_only": true}))
                .await?;
            Ok(Revision::new(revision))
        })
    }

    fn cluster_id(&self) -> BoxFuture<'_, ControlPlaneResult<EtcdClusterId>> {
        Box::pin(async move {
            let key = base64_encode(self.layout.prefix().as_bytes());
            let request = json!({"key": key, "limit": "1", "keys_only": true});
            let answer = self
                .read_call("/v3/kv/range", &request)
                .await
                .map_err(Failure::for_read)?;
            header_cluster_id(&answer)
        })
    }

    fn grant_lease(&self, ttl: LeaseTtl) -> BoxFuture<'_, ControlPlaneResult<LeaseGrant>> {
        Box::pin(async move {
            let request = json!({"TTL": ttl.as_secs().to_string(), "ID": "0"});
            let answer = self
                .lease_call("/v3/lease/grant", &request)
                .await
                .map_err(Failure::for_write)?;
            granted(&answer, ttl)
        })
    }

    fn keep_alive(&self, lease: LeaseId) -> BoxFuture<'_, ControlPlaneResult<LeaseTtl>> {
        Box::pin(async move {
            let request = json!({"ID": lease.get().to_string()});
            let answer = self
                .lease_call(transport::KEEP_ALIVE, &request)
                .await
                .map_err(Failure::for_read)?;
            kept_alive(&answer, lease)
        })
    }

    fn revoke_lease(&self, lease: LeaseId) -> BoxFuture<'_, ControlPlaneResult<()>> {
        Box::pin(async move {
            let request = json!({"ID": lease.get().to_string()});
            match self.lease_call("/v3/lease/revoke", &request).await {
                Err(failure) if !failure.is_lease_not_found() => Err(failure.for_write()),
                _ => Ok(()),
            }
        })
    }

    fn register_node(
        &self,
        registration: NodeRegistration,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<NodeRegistration>>> {
        Box::pin(async move {
            registration.validate()?;
            let keys = vec![Key::Node(registration.node.clone())];
            self.transact(keys, &[], none, |view| {
                rules::register_node(view, registration.clone())
            })
            .await
        })
    }

    fn node(
        &self,
        node: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<NodeRegistration>>>> {
        Box::pin(async move {
            let keys = [Key::Node(node.clone())];
            let mut snapshot = self.snapshot(&keys, &HashMap::new()).await?;
            Ok(snapshot.nodes.remove(&node))
        })
    }

    fn nodes(&self) -> BoxFuture<'_, ControlPlaneResult<Vec<Versioned<NodeRegistration>>>> {
        Box::pin(async move {
            let nodes = self.nodes_with_creation().await?;
            Ok(nodes
                .into_iter()
                .map(|(registration, _)| registration)
                .collect())
        })
    }

    fn nodes_with_creation(
        &self,
    ) -> BoxFuture<'_, ControlPlaneResult<Vec<crate::plane::CreatedRegistration>>> {
        Box::pin(async move {
            let prefix = self.layout.kind_prefix("nodes");
            let (_, kvs) = self
                .range(json!({
                    "key": base64_encode(prefix.as_bytes()),
                    "range_end": base64_encode(&prefix_end(&prefix)),
                }))
                .await?;
            decode_all(&kvs, |name, kv| {
                let registration = Versioned {
                    value: codec::decode_node(name, &kv.value, LeaseId::new(kv.lease))?,
                    revision: Revision::new(kv.mod_revision),
                };
                // etcd always reports it; 0 would be a gateway that does not.
                let created = (kv.create_revision > 0).then(|| Revision::new(kv.create_revision));
                Ok((registration, created))
            })
        })
    }

    fn create_graph(&self, request: NewGraph) -> BoxFuture<'_, ControlPlaneResult<CreateOutcome>> {
        Box::pin(async move {
            rules::check_record(&request.record)?;
            if request.replica_set.is_some() {
                return Err(ControlPlaneError::Conflict(
                    Conflict::ReplicationUnsupported,
                ));
            }
            let keys = vec![
                Key::Entry(request.graph.clone()),
                Key::Tenant(request.tenant.clone()),
                Key::Node(request.owner.clone()),
                Key::Reservations(request.owner.clone()),
                Key::Drain(request.owner.clone()),
            ];
            // A live creation entry of the key names a graph whose entry
            // decides between a replay and a deletion: read it too.
            let more = |snapshot: &Snapshot| {
                rules::replayed_graph(snapshot.tenant(&request.tenant), &request)
                    .map(Key::Entry)
                    .into_iter()
                    .collect()
            };
            self.transact(keys, &[], more, |view| {
                rules::create_graph(view, request.clone())
            })
            .await
        })
    }

    fn activate_graph(
        &self,
        graph: GraphId,
        owner: ClusterNodeId,
        epoch: Epoch,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>> {
        Box::pin(async move {
            let mut keys = graph_keys(&graph);
            keys.push(Key::Reservations(owner.clone()));
            self.transact(keys, &[], none, |view| {
                rules::activate_graph(view, &graph, &owner, epoch)
            })
            .await
        })
    }

    fn update_record(
        &self,
        graph: GraphId,
        expected: Revision,
        record: String,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>> {
        Box::pin(async move {
            rules::check_record(&record)?;
            self.transact(graph_keys(&graph), &[], none, |view| {
                rules::update_record(view, &graph, expected, record.clone())
            })
            .await
        })
    }

    fn mark_deleting(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>> {
        Box::pin(async move {
            self.transact(graph_keys(&graph), &[], none, |view| {
                rules::mark_deleting(view, &graph, expected)
            })
            .await
        })
    }

    fn remove_graph(
        &self,
        graph: GraphId,
        expected: Revision,
        by: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        Box::pin(async move {
            // The tenant's count goes down with the entry, and the owner's
            // reservation for it ends, as does a move request's.
            let more = |snapshot: &Snapshot| {
                let mut keys: Vec<Key> = snapshot
                    .entry(&graph)
                    .map(|entry| {
                        vec![
                            Key::Tenant(entry.value.tenant.clone()),
                            Key::Reservations(entry.value.owner.clone()),
                        ]
                    })
                    .unwrap_or_default();
                keys.extend(
                    snapshot
                        .move_request(&graph)
                        .map(|request| Key::Reservations(request.value.destination.clone())),
                );
                keys
            };
            let mut keys = graph_keys(&graph);
            keys.push(Key::Move(graph.clone()));
            self.transact(keys, &[], more, |view| {
                rules::remove_graph(view, &graph, expected, &by)
            })
            .await
        })
    }

    fn graph(
        &self,
        graph: GraphId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<CatalogEntry>>>> {
        Box::pin(async move {
            let keys = [Key::Entry(graph.clone())];
            let mut snapshot = self.snapshot(&keys, &HashMap::new()).await?;
            Ok(snapshot.entries.remove(&graph))
        })
    }

    fn list_graphs(
        &self,
        tenant: TenantId,
        after: Option<GraphId>,
        limit: usize,
    ) -> BoxFuture<'_, ControlPlaneResult<GraphPage>> {
        Box::pin(async move {
            let limit = limit.clamp(1, 1000);
            let prefix = self.layout.index_prefix(&tenant);
            // The first key after `after`'s index key, or the prefix itself.
            let start = after.as_ref().map_or_else(
                || prefix.clone().into_bytes(),
                |after| {
                    let mut start = self
                        .layout
                        .key(&Key::Index(tenant.clone(), after.clone()))
                        .into_bytes();
                    start.push(0);
                    start
                },
            );
            let (_, kvs) = self
                .range(json!({
                    "key": base64_encode(&start),
                    "range_end": base64_encode(&prefix_end(&prefix)),
                    "limit": (limit + 1).to_string(),
                    "keys_only": true,
                }))
                .await?;
            let (graphs, more) = index_page(&self.layout, &prefix, &kvs, limit);
            let keys: Vec<Key> = graphs.iter().cloned().map(Key::Entry).collect();
            let mut snapshot = self.snapshot(&keys, &HashMap::new()).await?;
            // An entry removed between the two reads is left out.
            let entries = graphs
                .iter()
                .filter_map(|graph| snapshot.entries.remove(graph))
                .collect();
            Ok(GraphPage {
                entries,
                next_after: more.then(|| graphs.last().cloned()).flatten(),
            })
        })
    }

    fn all_graphs(
        &self,
        after: Option<GraphId>,
        limit: usize,
    ) -> BoxFuture<'_, ControlPlaneResult<GraphPage>> {
        Box::pin(async move {
            let limit = limit.clamp(1, 1000);
            let prefix = self.layout.kind_prefix("graphs");
            // The first key after `after`'s entry key, or the prefix itself.
            let start = after.as_ref().map_or_else(
                || prefix.clone().into_bytes(),
                |after| {
                    let mut start = self.layout.key(&Key::Entry(after.clone())).into_bytes();
                    start.push(0);
                    start
                },
            );
            let (_, kvs) = self
                .range(json!({
                    "key": base64_encode(&start),
                    "range_end": base64_encode(&prefix_end(&prefix)),
                    "limit": (limit + 1).to_string(),
                }))
                .await?;
            Ok(entry_page(
                decode_all(&kvs, |key, kv| {
                    Ok(Versioned {
                        value: codec::decode_entry(key, &kv.value)?,
                        revision: Revision::new(kv.mod_revision),
                    })
                })?,
                limit,
            ))
        })
    }

    fn reservations(
        &self,
        node: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Vec<Reservation>>> {
        Box::pin(async move {
            let keys = [Key::Reservations(node.clone())];
            let mut snapshot = self.snapshot(&keys, &HashMap::new()).await?;
            Ok(snapshot.reservations.remove(&node).unwrap_or_default())
        })
    }

    fn mark_drain(&self, drain: Drain) -> BoxFuture<'_, ControlPlaneResult<Versioned<Drain>>> {
        Box::pin(async move {
            let keys = vec![
                Key::Node(drain.node.clone()),
                Key::Drain(drain.node.clone()),
            ];
            self.transact(keys, &[], none, |view| {
                rules::mark_drain(view, drain.clone())
            })
            .await
        })
    }

    fn drain(
        &self,
        node: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<Drain>>>> {
        Box::pin(async move {
            let keys = [Key::Drain(node.clone())];
            let mut snapshot = self.snapshot(&keys, &HashMap::new()).await?;
            Ok(snapshot.drains.remove(&node))
        })
    }

    fn drains(&self) -> BoxFuture<'_, ControlPlaneResult<Vec<Versioned<Drain>>>> {
        Box::pin(async move {
            let prefix = self.layout.kind_prefix("drains");
            let (_, kvs) = self
                .range(json!({
                    "key": base64_encode(prefix.as_bytes()),
                    "range_end": base64_encode(&prefix_end(&prefix)),
                }))
                .await?;
            decode_all(&kvs, |key, kv| {
                Ok(Versioned {
                    value: codec::decode_drain(key, &kv.value)?,
                    revision: Revision::new(kv.mod_revision),
                })
            })
        })
    }

    fn clear_drain(&self, node: ClusterNodeId) -> BoxFuture<'_, ControlPlaneResult<()>> {
        Box::pin(async move {
            let keys = vec![Key::Drain(node.clone())];
            self.transact(keys, &[], none, |view| rules::clear_drain(view, &node))
                .await
        })
    }

    fn request_move(
        &self,
        request: NewMoveRequest,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MoveRequest>>> {
        Box::pin(async move {
            let mut keys = graph_keys(&request.graph);
            keys.extend([
                Key::Move(request.graph.clone()),
                Key::Node(request.destination.clone()),
                Key::Reservations(request.destination.clone()),
                Key::Drain(request.destination.clone()),
            ]);
            self.transact(keys, &[], none, |view| {
                rules::request_move(view, request.clone())
            })
            .await
        })
    }

    fn move_request(
        &self,
        graph: GraphId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<MoveRequest>>>> {
        Box::pin(async move {
            let keys = [Key::Move(graph.clone())];
            let mut snapshot = self.snapshot(&keys, &HashMap::new()).await?;
            Ok(snapshot.moves.remove(&graph))
        })
    }

    fn move_requests(
        &self,
        destination: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Vec<Versioned<MoveRequest>>>> {
        Box::pin(async move {
            let prefix = self.layout.kind_prefix("moves");
            let (_, kvs) = self
                .range(json!({
                    "key": base64_encode(prefix.as_bytes()),
                    "range_end": base64_encode(&prefix_end(&prefix)),
                }))
                .await?;
            let requests = decode_all(&kvs, |key, kv| {
                Ok(Versioned {
                    value: codec::decode_move(key, &kv.value)?,
                    revision: Revision::new(kv.mod_revision),
                })
            })?;
            Ok(requests
                .into_iter()
                .filter(|request| request.value.destination == destination)
                .collect())
        })
    }

    fn fail_move(
        &self,
        graph: GraphId,
        expected: Revision,
        reason: String,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MoveRequest>>> {
        Box::pin(async move {
            self.transact(move_keys(&graph), &[], move_more, |view| {
                rules::fail_move(view, &graph, expected, reason.clone())
            })
            .await
        })
    }

    fn remove_move(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        Box::pin(async move {
            self.transact(move_keys(&graph), &[], move_more, |view| {
                rules::remove_move(view, &graph, expected)
            })
            .await
        })
    }

    fn claim(&self, request: ClaimRequest) -> BoxFuture<'_, ControlPlaneResult<Versioned<Claim>>> {
        Box::pin(async move {
            let mut keys = graph_keys(&request.graph);
            keys.push(Key::Node(request.node.clone()));
            self.transact(keys, &[request.lease], none, |view| {
                rules::claim(view, request.clone(), None)
            })
            .await
        })
    }

    fn adopt(
        &self,
        request: ClaimRequest,
        previous_owner: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<Claim>>> {
        Box::pin(async move {
            let mut keys = graph_keys(&request.graph);
            keys.push(Key::Node(request.node.clone()));
            keys.push(Key::Reservations(previous_owner.clone()));
            if previous_owner != request.node {
                keys.push(Key::Reservations(request.node.clone()));
            }
            self.transact(keys, &[request.lease], none, |view| {
                rules::claim(view, request.clone(), Some(&previous_owner))
            })
            .await
        })
    }

    fn set_replicas(
        &self,
        _change: ReplicaSetChange,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>> {
        Box::pin(std::future::ready(Err(ControlPlaneError::Conflict(
            Conflict::ReplicationUnsupported,
        ))))
    }

    fn promote(
        &self,
        _request: PromotionRequest,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<Claim>>> {
        Box::pin(std::future::ready(Err(ControlPlaneError::Conflict(
            Conflict::ReplicationUnsupported,
        ))))
    }

    fn release(
        &self,
        graph: GraphId,
        owner: ClusterNodeId,
        epoch: Epoch,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        Box::pin(async move {
            self.transact(vec![Key::Claim(graph.clone())], &[], none, |view| {
                rules::release(view, &graph, &owner, epoch)
            })
            .await
        })
    }

    fn claim_of(
        &self,
        graph: GraphId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<Claim>>>> {
        Box::pin(async move {
            let keys = [Key::Claim(graph.clone())];
            let mut snapshot = self.snapshot(&keys, &HashMap::new()).await?;
            Ok(snapshot.claims.remove(&graph))
        })
    }

    fn begin_migration(
        &self,
        request: NewMigration,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        Box::pin(async move {
            self.transact(graph_keys(&request.graph), &[], none, |view| {
                rules::begin_migration(view, request.clone())
            })
            .await
        })
    }

    fn enter_cutover(
        &self,
        graph: GraphId,
        expected: Revision,
        position: CutoverPosition,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        Box::pin(async move {
            self.transact(graph_keys(&graph), &[], none, |view| {
                rules::enter_cutover(view, &graph, expected, position)
            })
            .await
        })
    }

    fn commit_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        Box::pin(async move {
            self.transact(graph_keys(&graph), &[], none, |view| {
                rules::commit_migration(view, &graph, expected)
            })
            .await
        })
    }

    fn abort_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        Box::pin(async move {
            self.transact(graph_keys(&graph), &[], none, |view| {
                rules::abort_migration(view, &graph, expected)
            })
            .await
        })
    }

    fn clear_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        Box::pin(async move {
            self.transact(graph_keys(&graph), &[], none, |view| {
                rules::clear_migration(view, &graph, expected)
            })
            .await
        })
    }

    fn migration(
        &self,
        graph: GraphId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<MigrationRecord>>>> {
        Box::pin(async move {
            let keys = [Key::Migration(graph.clone())];
            let mut snapshot = self.snapshot(&keys, &HashMap::new()).await?;
            Ok(snapshot.migrations.remove(&graph))
        })
    }

    fn verify_transfer(
        &self,
        request: TransferRequest,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        Box::pin(async move {
            let keys = [
                Key::Migration(request.graph.clone()),
                Key::Token(request.graph.clone()),
            ];
            let snapshot = self.snapshot(&keys, &HashMap::new()).await?;
            rules::verify_transfer(&snapshot, &request)
        })
    }

    fn watch(
        &self,
        scope: WatchScope,
        after: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Box<dyn Watcher>>> {
        Box::pin(async move {
            let range = watch::WatchRange {
                prefix: watch::prefix(&self.layout, &scope),
                start: after.get() + 1,
            };
            let stream = watch::open(&self.transport, &self.auth, &range, range.start, None)
                .await
                .map_err(Failure::for_read)?;
            let watcher: Box<dyn Watcher> = Box::new(watch::EtcdWatcher::new(
                stream,
                self.layout.clone(),
                scope,
                Arc::clone(&self.auth),
                Arc::clone(&self.transport),
                range,
            ));
            Ok(watcher)
        })
    }

    fn probe_auth(&self) -> BoxFuture<'_, ControlPlaneResult<AuthProbe>> {
        Box::pin(self.auth.probe(&self.transport))
    }
}
