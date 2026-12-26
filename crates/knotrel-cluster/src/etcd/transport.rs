//! HTTP/1.1 over TLS, with a client certificate, to etcd's JSON gateway.

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::client::conn::http1::{self, SendRequest};
use hyper_util::rt::TokioIo;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tokio_rustls::TlsConnector;

use super::observer::{EtcdObserver, EtcdOutcome, EtcdRpc};
use crate::error::ControlPlaneError;

/// Connections open at once for catalog calls: one request each at a time
/// (HTTP/1.1), kept open for reuse. More concurrent calls wait for one of
/// them instead of opening new connections, so a burst of requests cannot
/// turn into a storm of TLS handshakes that etcd, or a proxy in front of
/// it, refuses.
pub(crate) const CATALOG_CONNECTIONS: usize = 32;

/// Connections reserved for the lease calls (grant, keep-alive, revoke),
/// which catalog calls never use: a node keeps its lease however busy its
/// catalog traffic is.
pub(crate) const LEASE_CONNECTIONS: usize = 2;

/// Which connections a call uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Lane {
    /// Catalog reads and writes.
    Catalog,
    /// Lease grants, keep-alives and revocations.
    Lease,
}

/// Why a request failed, by whether it may have reached etcd.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Failure {
    /// No byte of the request was sent: nothing changed.
    NotSent(String),
    /// The request may have been delivered; no complete answer arrived.
    Sent(String),
    /// etcd answered with an error.
    Status {
        /// The gRPC status code etcd reported (0 if none).
        code: u32,
        /// etcd's message.
        message: String,
    },
}

impl Failure {
    /// The error of a write that failed this way.
    pub(crate) fn for_write(self) -> ControlPlaneError {
        match self {
            Self::NotSent(detail) => ControlPlaneError::Unavailable(detail),
            Self::Sent(detail) => ControlPlaneError::OutcomeUnknown(detail),
            // Canceled, Unknown, DeadlineExceeded, Aborted, Unavailable:
            // etcd may have applied the request (for example "request timed
            // out" after the proposal). Any other code is a refusal.
            Self::Status {
                code: 1 | 2 | 4 | 10 | 14,
                message,
            } => ControlPlaneError::OutcomeUnknown(message),
            Self::Status { message, .. } => ControlPlaneError::Unavailable(message),
        }
    }

    /// The error of a read that failed this way: a read changes nothing.
    pub(crate) fn for_read(self) -> ControlPlaneError {
        match self {
            Self::NotSent(detail)
            | Self::Sent(detail)
            | Self::Status {
                message: detail, ..
            } => ControlPlaneError::Unavailable(detail),
        }
    }

    /// Whether etcd refused the request because a lease does not exist.
    pub(crate) fn is_lease_not_found(&self) -> bool {
        matches!(self, Self::Status { message, .. } if message.contains("requested lease not found"))
    }
}

#[derive(Clone, Debug)]
struct Endpoint {
    host: String,
    port: u16,
    server_name: ServerName<'static>,
}

/// Parses `https://host:port`, with an IPv6 host in brackets.
fn parse_endpoint(text: &str) -> Result<Endpoint, ControlPlaneError> {
    let invalid =
        || ControlPlaneError::Invalid(format!("etcd endpoint {text:?} must be https://host:port"));
    let rest = text.strip_prefix("https://").ok_or_else(invalid)?;
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    let (host, port) = if let Some(bracketed) = rest.strip_prefix('[') {
        let (host, port) = bracketed.split_once("]:").ok_or_else(invalid)?;
        (host, port)
    } else {
        rest.rsplit_once(':').ok_or_else(invalid)?
    };
    if host.is_empty() || host.contains(['/', '@', '?', '#']) {
        return Err(invalid());
    }
    let port = port.parse::<u16>().map_err(|_| invalid())?;
    let server_name = ServerName::try_from(host.to_owned()).map_err(|_| invalid())?;
    Ok(Endpoint {
        host: host.to_owned(),
        port,
        server_name,
    })
}

fn read_file(what: &str, path: &Path) -> Result<Vec<u8>, ControlPlaneError> {
    std::fs::read(path).map_err(|error| {
        ControlPlaneError::Invalid(format!(
            "cannot read the etcd {what} {}: {error}",
            path.display()
        ))
    })
}

/// Builds the TLS configuration: the CA bundle that signs etcd's server
/// certificates, and this node's client certificate chain and key, all PEM.
fn tls_config(
    ca_file: &Path,
    cert_file: &Path,
    key_file: &Path,
) -> Result<rustls::ClientConfig, ControlPlaneError> {
    let invalid = |what: &str, path: &Path, detail: String| {
        ControlPlaneError::Invalid(format!("invalid etcd {what} {}: {detail}", path.display()))
    };
    let mut roots = rustls::RootCertStore::empty();
    let ca = read_file("CA file", ca_file)?;
    for cert in CertificateDer::pem_slice_iter(&ca) {
        let cert = cert.map_err(|error| invalid("CA file", ca_file, error.to_string()))?;
        roots
            .add(cert)
            .map_err(|error| invalid("CA file", ca_file, error.to_string()))?;
    }
    if roots.is_empty() {
        return Err(invalid("CA file", ca_file, "no certificate".to_owned()));
    }
    let chain_pem = read_file("certificate file", cert_file)?;
    let chain = CertificateDer::pem_slice_iter(&chain_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| invalid("certificate file", cert_file, error.to_string()))?;
    if chain.is_empty() {
        return Err(invalid(
            "certificate file",
            cert_file,
            "no certificate".to_owned(),
        ));
    }
    let key_pem = read_file("key file", key_file)?;
    let key = PrivateKeyDer::from_pem_slice(&key_pem)
        .map_err(|error| invalid("key file", key_file, error.to_string()))?;
    // ring rather than aws-lc-rs: aws-lc-rs needs CMake and a C toolchain
    // (and NASM on Windows) in every build of the server. ring has no
    // post-quantum key exchange, which is why rustls marks it deprecated;
    // the link is a private one between nodes and etcd.
    #[expect(deprecated, reason = "ring keeps the build free of CMake; see above")]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|error| ControlPlaneError::Invalid(error.to_string()))?
        .with_root_certificates(roots)
        .with_client_auth_cert(chain, key)
        .map_err(|error| invalid("key file", key_file, error.to_string()))
}

/// An open connection and the index of the endpoint it was opened to.
type Connection = (SendRequest<Full<Bytes>>, usize);

/// No endpoint chosen yet, in the cell a request records its endpoint in.
const NONE: usize = usize::MAX;

/// The gateway path of a lease keep-alive, which has a shorter time limit
/// ([`Transport::limit`]).
pub(crate) const KEEP_ALIVE: &str = "/v3/lease/keepalive";

/// The connections of one [`Lane`]: at most `permits` in use at once, each
/// given back to `idle` after a complete answer. A call holds a permit
/// while it takes an idle connection or opens one, sends and reads, so at
/// most as many connections are open as there are permits.
struct Pool {
    permits: Semaphore,
    idle: Mutex<Vec<Connection>>,
    /// Connections opened, for tests.
    opened: AtomicUsize,
}

impl Pool {
    fn new(connections: usize) -> Self {
        Self {
            permits: Semaphore::new(connections),
            idle: Mutex::new(Vec::with_capacity(connections)),
            opened: AtomicUsize::new(0),
        }
    }
}

/// Connection pools over the configured endpoints, one per [`Lane`].
///
/// # A member that stops answering
///
/// A member can accept connections and then never answer: behind a
/// network partition that drops packets, a TCP connection attempt waits
/// for the kernel's own limit (75 s or more), and a proxy in front of a
/// cut-off member accepts and then hangs. A member that the node still
/// reaches but that lost its peers answers late, or at once that it cannot
/// serve. Three rules keep such a member from holding up the node while
/// other members answer:
///
/// - Connecting to one endpoint is limited to the call's time limit
///   divided by the number of endpoints, but at least [`CONNECT_FLOOR`],
///   so a call does not spend its time on the first endpoint alone.
/// - An endpoint that fails to connect, or does not connect in time, on
///   whose connection a request gets no answer in time or breaks after it
///   was sent, or that answers it cannot serve ([`unavailable`]), is
///   *avoided*:
///   if it was the preferred endpoint, the next one becomes preferred, and
///   every idle connection to it, in both lanes, is closed. Nothing else
///   remembers it: the next successful connection sets the preferred
///   endpoint again, so a member that answered slowly once is used again
///   as soon as it is the first to accept a connection.
/// - A keep-alive has a third of the request timeout
///   ([`Transport::limit`]), so a keep-alive lost on a silent member leaves
///   time to renew through another member before the lease deadline.
///
/// Whether a request may have been delivered is unchanged: a request that
/// timed out or broke on an open connection is [`Failure::Sent`], an
/// answer is returned as it came, and the transport never sends a request
/// again; only a call that sent nothing moves on to another endpoint.
/// Watch streams that stay silent are opened again elsewhere by the
/// watchers ([`Transport::stream`]).
pub(crate) struct Transport {
    endpoints: Vec<Endpoint>,
    connector: TlsConnector,
    timeout: Duration,
    /// Index of the endpoint to try first: the last one that accepted a
    /// connection, or the one after an endpoint that was avoided.
    preferred: AtomicUsize,
    catalog: Pool,
    lease: Pool,
    /// Told of every request's outcome and duration, for metrics.
    observer: RwLock<Option<Arc<dyn EtcdObserver>>>,
}

impl std::fmt::Debug for Transport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Transport")
            .field("endpoints", &self.endpoints)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl Transport {
    pub(crate) fn new(
        endpoints: &[String],
        ca_file: &Path,
        cert_file: &Path,
        key_file: &Path,
        timeout: Duration,
    ) -> Result<Self, ControlPlaneError> {
        if endpoints.is_empty() {
            return Err(ControlPlaneError::Invalid("no etcd endpoint".to_owned()));
        }
        let endpoints = endpoints
            .iter()
            .map(|endpoint| parse_endpoint(endpoint))
            .collect::<Result<_, _>>()?;
        let config = tls_config(ca_file, cert_file, key_file)?;
        Ok(Self {
            endpoints,
            connector: TlsConnector::from(Arc::new(config)),
            timeout,
            preferred: AtomicUsize::new(0),
            catalog: Pool::new(CATALOG_CONNECTIONS),
            lease: Pool::new(LEASE_CONNECTIONS),
            observer: RwLock::new(None),
        })
    }

    /// Tells `observer` of every request from now on.
    pub(crate) fn set_observer(&self, observer: Arc<dyn EtcdObserver>) {
        *self
            .observer
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(observer);
    }

    /// The observer told of every request, if any.
    pub(crate) fn observer(&self) -> Option<Arc<dyn EtcdObserver>> {
        self.observer
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The request timeout.
    pub(crate) fn timeout(&self) -> Duration {
        self.timeout
    }

    /// How many endpoints are configured.
    pub(crate) fn endpoint_count(&self) -> usize {
        self.endpoints.len()
    }

    /// The time limit of a call to `path`: a third of the request timeout
    /// for a keep-alive, the whole timeout for any other call.
    ///
    /// A server renews its lease every 3 s, tries again 1 s after a failed
    /// renewal, and stops serving 9 s after sending the last renewal that
    /// succeeded (10 s lease, 1 s drift margin). With the default 5 s
    /// timeout a keep-alive lasts at most 5/3 s. Say the member goes silent
    /// right after a renewal sent at 0 s that took the whole 5/3 s: the
    /// next renewal starts at 4.67 s and fails at 6.33 s, and the one after
    /// it goes to another member at 7.33 s, 1.67 s before the deadline.
    /// With the whole timeout, the failed renewal would end at 8 s and the
    /// next one would start after the deadline. A server always uses the
    /// default timeout.
    ///
    /// Authentication keeps the whole timeout although it uses the lease
    /// lane: etcd checks the password with bcrypt, which a loaded member
    /// can take seconds over, and a node authenticates again only after a
    /// member answered that its token expired.
    fn limit(&self, path: &str) -> Duration {
        if path == KEEP_ALIVE {
            self.timeout / 3
        } else {
            self.timeout
        }
    }

    /// Avoids endpoint `index`, which failed to connect, left a request
    /// unanswered, broke a connection after a request was sent, or answered
    /// that it cannot serve ([`unavailable`]): if it is the preferred
    /// endpoint, the next one becomes preferred, and its idle connections
    /// in both lanes are closed. The next connection that opens sets the
    /// preferred endpoint again, so a member that answered slowly once is
    /// used again as soon as it is the first to connect.
    ///
    /// Each call closes only idle connections, and each failed request
    /// causes at most one call, so connections are opened again at most
    /// once per failed request: when no member can serve (a cluster without
    /// a leader), requests move round the members, with no more new
    /// connections than requests.
    fn avoid(&self, index: usize) {
        let next = (index + 1) % self.endpoints.len();
        let _ = self
            .preferred
            .compare_exchange(index, next, Ordering::Relaxed, Ordering::Relaxed);
        for pool in [&self.catalog, &self.lease] {
            pool.idle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .retain(|(_, endpoint)| *endpoint != index);
        }
    }

    /// Reports a request to `path`, started at `started`, to the observer.
    fn observe<T>(&self, path: &str, started: tokio::time::Instant, result: &Result<T, Failure>) {
        if let Some(observer) = self.observer() {
            let outcome = match result {
                Ok(_) => EtcdOutcome::Success,
                Err(Failure::Status { .. }) => EtcdOutcome::Error,
                Err(Failure::NotSent(_)) => EtcdOutcome::NotSent,
                Err(Failure::Sent(_)) => EtcdOutcome::NoAnswer,
            };
            observer.request(EtcdRpc::of_path(path), outcome, started.elapsed());
        }
    }

    fn pool(&self, lane: Lane) -> &Pool {
        match lane {
            Lane::Catalog => &self.catalog,
            Lane::Lease => &self.lease,
        }
    }

    /// Connections opened so far on `lane`.
    #[cfg(test)]
    pub(crate) fn opened(&self, lane: Lane) -> usize {
        self.pool(lane).opened.load(Ordering::Relaxed)
    }

    /// Opens a connection to the first endpoint that accepts one, starting
    /// with the preferred endpoint, within `limit` in all: each endpoint
    /// but the last one tried has `limit` divided by the number of
    /// endpoints, but at least [`CONNECT_FLOOR`] (or `limit` if shorter),
    /// so that a member that hangs does not hold up the others. An endpoint
    /// that fails or runs out of time is avoided ([`Self::avoid`]), so the
    /// next call starts after it, with the endpoints this one had no time
    /// for. The last one has no limit of its own: the caller's `limit` ends
    /// it, and `trying` holds the index of the endpoint being tried for
    /// that caller. With a single endpoint a call therefore behaves as
    /// before the per-endpoint limit: running out of time while connecting
    /// is reported as [`Failure::Sent`], the cautious reading.
    ///
    /// With the default 5 s timeout, a keep-alive (5/3 s) gives each
    /// endpoint 833 ms with 2 endpoints, 556 ms with 3, and 500 ms from 4
    /// to 16; any other call gives 2.5 s, 1.67 s, then 500 ms from 10.
    async fn connect(
        &self,
        limit: Duration,
        trying: &AtomicUsize,
        skip: &[usize],
    ) -> Result<Connection, Failure> {
        self.connect_from(self.preferred.load(Ordering::Relaxed), limit, trying, skip)
            .await
    }

    /// [`Self::connect`], starting with endpoint `first`. The endpoints in
    /// `skip` (those a read already tried, [`Self::post_read`]) are left
    /// out, unless that leaves none.
    async fn connect_from(
        &self,
        first: usize,
        limit: Duration,
        trying: &AtomicUsize,
        skip: &[usize],
    ) -> Result<Connection, Failure> {
        let mut order: Vec<usize> = (0..self.endpoints.len())
            .map(|offset| (first + offset) % self.endpoints.len())
            .filter(|index| !skip.contains(index))
            .collect();
        if order.is_empty() {
            order = (0..self.endpoints.len())
                .map(|offset| (first + offset) % self.endpoints.len())
                .collect();
        }
        let each =
            (limit / u32::try_from(order.len()).unwrap_or(u32::MAX)).max(CONNECT_FLOOR.min(limit));
        let mut errors = Vec::new();
        for (position, &index) in order.iter().enumerate() {
            let endpoint = &self.endpoints[index];
            trying.store(index, Ordering::Relaxed);
            let attempt = self.connect_to(endpoint);
            let connected = if position + 1 < order.len() {
                tokio::time::timeout(each, attempt).await
            } else {
                Ok(attempt.await)
            };
            let error = match connected {
                Ok(Ok(sender)) => {
                    self.preferred.store(index, Ordering::Relaxed);
                    return Ok((sender, index));
                }
                Ok(Err(error)) => error,
                Err(_) => format!("no connection within {} ms", each.as_millis()),
            };
            self.avoid(index);
            errors.push(format!("{}:{}: {error}", endpoint.host, endpoint.port));
        }
        Err(Failure::NotSent(format!(
            "cannot connect to etcd: {}",
            errors.join("; ")
        )))
    }

    async fn connect_to(&self, endpoint: &Endpoint) -> Result<SendRequest<Full<Bytes>>, String> {
        let tcp = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
            .await
            .map_err(|error| error.to_string())?;
        // Small requests and answers; Nagle's delay only adds latency.
        let _ = tcp.set_nodelay(true);
        let tls = self
            .connector
            .connect(endpoint.server_name.clone(), tcp)
            .await
            .map_err(|error| error.to_string())?;
        let (sender, connection) = http1::handshake(TokioIo::new(tls))
            .await
            .map_err(|error| error.to_string())?;
        tokio::spawn(async move {
            // The connection ends when the sender is dropped or etcd closes it.
            let _ = connection.await;
        });
        Ok(sender)
    }

    /// An idle connection of `pool` that is still open, or a new one
    /// opened within `limit`. The caller holds one of the pool's permits;
    /// `trying` receives the index of the connection's endpoint. Idle
    /// connections to the endpoints in `skip` are left in the pool, and a
    /// new connection avoids them ([`Self::connect_from`]).
    async fn sender(
        &self,
        pool: &Pool,
        limit: Duration,
        trying: &AtomicUsize,
        skip: &[usize],
    ) -> Result<Connection, Failure> {
        loop {
            let idle = {
                let mut idle = pool.idle.lock().unwrap_or_else(PoisonError::into_inner);
                idle.iter()
                    .rposition(|(_, index)| !skip.contains(index))
                    .map(|position| idle.remove(position))
            };
            let Some((mut sender, index)) = idle else {
                break;
            };
            if sender.ready().await.is_ok() {
                trying.store(index, Ordering::Relaxed);
                return Ok((sender, index));
            }
        }
        pool.opened.fetch_add(1, Ordering::Relaxed);
        self.connect(limit, trying, skip).await
    }

    /// Keeps a connection that answered completely for the next call. The
    /// permits bound the pool: no more connections are open than permits.
    fn give_back(pool: &Pool, connection: Connection) {
        let mut idle = pool.idle.lock().unwrap_or_else(PoisonError::into_inner);
        idle.push(connection);
    }

    /// A gateway request. `token` is the etcd authentication token, sent
    /// in the `Authorization` header as etcd's gateway expects it (the bare
    /// token, no scheme).
    fn request(
        path: &str,
        host: &str,
        body: Vec<u8>,
        token: Option<&str>,
    ) -> Result<hyper::Request<Full<Bytes>>, Failure> {
        // etcd's gateway passes a request on to etcd over a connection
        // that presents etcd's own server certificate. etcd ignores that
        // certificate's common name only when the request carries an
        // `Accept` header, which the gateway forwards; without one, a
        // request with no token would run as the user the server
        // certificate names, and be refused while authentication is on.
        let mut request = hyper::Request::post(path)
            .header(hyper::header::HOST, host)
            .header(hyper::header::ACCEPT, "application/json")
            .header(hyper::header::CONTENT_TYPE, "application/json");
        if let Some(token) = token {
            let value = hyper::header::HeaderValue::from_str(token).map_err(|_| {
                Failure::NotSent("etcd issued a token that is not a valid header value".into())
            })?;
            request = request.header(hyper::header::AUTHORIZATION, value);
        }
        Ok(request
            .body(Full::new(Bytes::from(body)))
            .expect("a gateway request is always well formed"))
    }

    /// Posts a JSON body to `path` on a connection of `lane`, with the
    /// authentication `token` if any, and returns the JSON answer. Waits for
    /// a free connection at most the call's time limit ([`Self::limit`]),
    /// and nothing is sent if none frees up; the request itself, connecting
    /// included, then has that limit too. An endpoint is avoided
    /// ([`Self::avoid`]) when its connection leaves the request unanswered
    /// in time or breaks after the request was sent, or when it answers
    /// that it cannot serve ([`unavailable`]). The failure is returned as
    /// it is in every case: avoiding a member never resends a request.
    pub(crate) async fn post(
        &self,
        lane: Lane,
        path: &str,
        body: Vec<u8>,
        token: Option<&str>,
    ) -> Result<serde_json::Value, Failure> {
        let started = tokio::time::Instant::now();
        let result = self.post_timed(lane, path, body, token).await;
        self.observe(path, started, &result);
        result
    }

    async fn post_timed(
        &self,
        lane: Lane,
        path: &str,
        body: Vec<u8>,
        token: Option<&str>,
    ) -> Result<serde_json::Value, Failure> {
        let pool = self.pool(lane);
        let limit = self.limit(path);
        let Ok(Ok(_permit)) = tokio::time::timeout(limit, pool.permits.acquire()).await else {
            return Err(Failure::NotSent(format!(
                "every etcd connection stayed busy for {} ms",
                limit.as_millis()
            )));
        };
        let trying = AtomicUsize::new(NONE);
        let call = self.post_inner(pool, limit, &trying, &[], path, body, token);
        match tokio::time::timeout(limit, call).await {
            Ok(result) => result,
            Err(_) => {
                self.avoid_tried(&trying);
                Err(Failure::Sent(format!(
                    "no answer from etcd within {} ms",
                    limit.as_millis()
                )))
            }
        }
    }

    /// Posts a read to `path` on a connection of `lane`, like [`Self::post`],
    /// but tries it again on another member when an attempt cannot be
    /// served there. Only the caller knows that a request is a read: it
    /// must change nothing in etcd, so that sending it again is harmless,
    /// and be linearizable, so that any member answers it the same (a
    /// range, a transaction made only of ranges). Writes, lease calls (a
    /// lease's time to live included: the member that believes it leads
    /// answers it from its own lease table), keep-alives and
    /// authentication never take this route.
    ///
    /// # Attempts
    ///
    /// The whole read, waiting for a connection included, ends within the
    /// request timeout `T`, as a [`Self::post`] does. It makes at most
    /// [`READ_ATTEMPTS`] attempts, and no more than there are endpoints,
    /// each on an endpoint this read has not tried yet while one is left.
    /// An attempt is tried again after it:
    ///
    /// - got no answer within its time (a silent member, or one that lost
    ///   its leader and holds the read);
    /// - lost its connection, or could not connect anywhere;
    /// - was answered that the member cannot serve now ([`unavailable`]:
    ///   "no leader", "leader changed", "request timed out").
    ///
    /// Any other answer, a refusal included, is returned at once. An
    /// attempt has `T / 3`, except the last one, which has whatever is left
    /// of `T`; and once an attempt ran out of time, the next one is the
    /// last. The read holds one connection permit throughout, so it never
    /// has two requests in flight.
    ///
    /// # Bounds
    ///
    /// With the default `T` = 5 s:
    ///
    /// - a read that meets one silent or leaderless member answers within
    ///   5/3 s plus the time another member takes;
    /// - a read every member holds (a cluster without quorum) fails at
    ///   `T`, as before; one every member refuses at once fails after at
    ///   most three refusals, at once too;
    /// - a healthy read that takes `d`: at most `T / 3`, sent once, as
    ///   before; up to `2T / 3`, sent twice and answered by `T`; longer
    ///   (a member that takes more than 3.3 s to answer a read), sent twice
    ///   and failed at `T`, where it was answered before. [`READ_ATTEMPTS`]
    ///   says why Knotrel's reads stay far below `T / 3`.
    ///
    /// # Consistency
    ///
    /// Every read on this route is a key read, linearizable (etcd's
    /// default; the client never asks for a serializable read): whichever
    /// member answers, it answers only once it has confirmed with a quorum
    /// what is committed and has applied it (etcd's ReadIndex). A read at a fixed revision that moves to another member is
    /// therefore answered from that same revision, or refused as compacted,
    /// as it would be on the first member; a read at the current revision
    /// never sees less than an earlier read of the same node saw.
    pub(crate) async fn post_read(
        &self,
        lane: Lane,
        path: &str,
        body: Vec<u8>,
        token: Option<&str>,
    ) -> Result<serde_json::Value, Failure> {
        let started = tokio::time::Instant::now();
        let deadline = started + self.timeout;
        let pool = self.pool(lane);
        let Ok(Ok(_permit)) = tokio::time::timeout(self.timeout, pool.permits.acquire()).await
        else {
            let result = Err(Failure::NotSent(format!(
                "every etcd connection stayed busy for {} ms",
                self.timeout.as_millis()
            )));
            self.observe(path, started, &result);
            return result;
        };
        let attempts = READ_ATTEMPTS.min(self.endpoints.len()).max(1);
        let mut tried = Vec::with_capacity(attempts);
        let mut timed_out = false;
        let mut attempt = 0;
        loop {
            attempt += 1;
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            let last = attempt == attempts || timed_out;
            let limit = if last {
                left
            } else {
                (self.timeout / 3).min(left)
            };
            // The first attempt is timed from the call, the wait for a
            // connection permit included, as [`Self::post`] is.
            let begun = if attempt == 1 {
                started
            } else {
                tokio::time::Instant::now()
            };
            let trying = AtomicUsize::new(NONE);
            let call = self.post_inner(pool, limit, &trying, &tried, path, body.clone(), token);
            let result = match tokio::time::timeout(limit, call).await {
                Ok(result) => result,
                Err(_) => {
                    self.avoid_tried(&trying);
                    timed_out = true;
                    Err(Failure::Sent(format!(
                        "no answer from etcd within {} ms",
                        limit.as_millis()
                    )))
                }
            };
            self.observe(path, begun, &result);
            match result {
                Err(failure) if !last && read_again(&failure) => {
                    let index = trying.load(Ordering::Relaxed);
                    if index != NONE && !tried.contains(&index) {
                        tried.push(index);
                    }
                    if tokio::time::Instant::now() >= deadline {
                        return Err(failure);
                    }
                }
                other => return other,
            }
        }
    }

    /// Avoids the endpoint `trying` names, if any: a call ran out of time
    /// on it.
    fn avoid_tried(&self, trying: &AtomicUsize) {
        let index = trying.load(Ordering::Relaxed);
        if index != NONE {
            self.avoid(index);
        }
    }

    #[expect(clippy::too_many_arguments, reason = "one request's parts")]
    async fn post_inner(
        &self,
        pool: &Pool,
        limit: Duration,
        trying: &AtomicUsize,
        skip: &[usize],
        path: &str,
        body: Vec<u8>,
        token: Option<&str>,
    ) -> Result<serde_json::Value, Failure> {
        let (mut sender, index) = self.sender(pool, limit, trying, skip).await?;
        let request = Self::request(path, &self.endpoints[index].host, body, token)?;
        // A connection that breaks once the request was sent is dropped,
        // and its member avoided.
        let broken = |error: hyper::Error| {
            self.avoid(index);
            Failure::Sent(error.to_string())
        };
        let response = sender.send_request(request).await.map_err(broken)?;
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .map_err(broken)?
            .to_bytes();
        Self::give_back(pool, (sender, index));
        let value: serde_json::Value = serde_json::from_slice(&bytes)
            .map_err(|error| Failure::Sent(format!("invalid answer from etcd: {error}")))?;
        if status.is_success() && value.get("error").is_none() {
            Ok(value)
        } else {
            let failure = status_failure(&value, status.as_u16());
            if unavailable(&failure) {
                // Closes the connection just given back too.
                self.avoid(index);
            }
            Err(failure)
        }
    }

    /// Posts a JSON body to `path` on a connection of its own, with the
    /// authentication `token` if any, and returns the streamed answer and
    /// the index of the endpoint it comes from, for watches. Only
    /// connecting and the response head are bounded by the timeout; an
    /// endpoint that leaves the head unanswered, or answers that it cannot
    /// serve, is avoided.
    ///
    /// `after` names the endpoint of a stream that went silent: the new
    /// stream then starts with the endpoint after it, if it is still the
    /// preferred one, so that it lands elsewhere without closing any pooled
    /// connection (a quiet store also leaves a stream silent).
    pub(crate) async fn stream(
        &self,
        path: &str,
        body: Vec<u8>,
        token: Option<&str>,
        after: Option<usize>,
    ) -> Result<(Incoming, usize), Failure> {
        let trying = AtomicUsize::new(NONE);
        let open = async {
            let preferred = self.preferred.load(Ordering::Relaxed);
            let first = match after {
                Some(silent) if silent == preferred => (silent + 1) % self.endpoints.len(),
                _ => preferred,
            };
            let (mut sender, index) = self.connect_from(first, self.timeout, &trying, &[]).await?;
            let request = Self::request(path, &self.endpoints[index].host, body, token)?;
            let response = sender
                .send_request(request)
                .await
                .map_err(|error| Failure::Sent(error.to_string()))?;
            let status = response.status();
            if !status.is_success() {
                let bytes = response
                    .into_body()
                    .collect()
                    .await
                    .map(http_body_util::Collected::to_bytes)
                    .unwrap_or_default();
                let value = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
                let failure = status_failure(&value, status.as_u16());
                if unavailable(&failure) {
                    self.avoid(index);
                }
                return Err(failure);
            }
            Ok((response.into_body(), index))
        };
        let started = tokio::time::Instant::now();
        let result = match tokio::time::timeout(self.timeout, open).await {
            Ok(result) => result,
            Err(_) => {
                self.avoid_tried(&trying);
                Err(Failure::Sent("no answer from etcd".to_owned()))
            }
        };
        self.observe(path, started, &result);
        result
    }
}

/// The least time an endpoint has to connect when a call tries several
/// ([`Transport::connect`]). Connecting takes a TCP handshake, a TLS 1.3
/// handshake with a client certificate and no HTTP/1.1 handshake: two
/// round trips and a few milliseconds of signing and checking. 500 ms
/// leaves room for round trips of 200 ms, more than etcd's own tuning
/// guidance assumes between a client and its members in one region.
const CONNECT_FLOOR: Duration = Duration::from_millis(500);

/// The most attempts of one read ([`Transport::post_read`]), and no more
/// than there are endpoints.
///
/// Three attempts reach a member that can serve past one bad member in a
/// three-member cluster, and past two in a five-member one, when each goes
/// to a different member. Every attempt but the last has a third of the
/// request timeout (5/3 s by default), like a keep-alive, and an attempt
/// that runs out of time is followed by one last attempt with the rest
/// (at least 10/3 s). Knotrel's largest reads (a page of 1,000 keys, a
/// transaction of `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` ranges) take
/// milliseconds on a member that has a leader, so a healthy cluster is far
/// from either limit. A read is sent again only after an attempt failed,
/// so a cluster that answers in time gets no more requests than before:
/// a read is sent at most twice when attempts run out of time, and three
/// times only when members answer at once that they cannot serve.
pub(crate) const READ_ATTEMPTS: usize = 3;

/// Whether a read that failed this way is tried again on another member
/// ([`Transport::post_read`]): it got no answer or lost its connection
/// (a read changes nothing, so sending it again is harmless), could not
/// connect, or was answered that the member cannot serve now.
fn read_again(failure: &Failure) -> bool {
    match failure {
        Failure::NotSent(_) | Failure::Sent(_) => true,
        Failure::Status { .. } => unavailable(failure),
    }
}

/// Whether an error answer says that the member cannot serve now, rather
/// than refusing the request: gRPC `UNAVAILABLE` (14), which etcd answers
/// with "no leader", "request timed out" or "leader changed", and
/// `DEADLINE_EXCEEDED` (4). Another member may serve the next request.
pub(crate) fn unavailable(failure: &Failure) -> bool {
    matches!(failure, Failure::Status { code: 4 | 14, .. })
}

/// The failure an error answer describes. The gateway writes either
/// `{"code": .., "message": ..}` or, in a stream,
/// `{"error": {"grpc_code": .., "message": ..}}`.
pub(crate) fn status_failure(value: &serde_json::Value, http_status: u16) -> Failure {
    let error = value
        .get("error")
        .filter(|error| error.is_object())
        .unwrap_or(value);
    let code = error
        .get("code")
        .or_else(|| error.get("grpc_code"))
        .and_then(serde_json::Value::as_u64)
        .and_then(|code| u32::try_from(code).ok())
        .unwrap_or(0);
    let message = error
        .get("message")
        .and_then(serde_json::Value::as_str)
        .map_or_else(
            || format!("etcd answered HTTP {http_status}"),
            str::to_owned,
        );
    Failure::Status { code, message }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoints_need_https_a_host_and_a_port() {
        let endpoint = parse_endpoint("https://etcd-0.example:2379").unwrap();
        assert_eq!(
            (endpoint.host.as_str(), endpoint.port),
            ("etcd-0.example", 2379)
        );
        let endpoint = parse_endpoint("https://[::1]:2379/").unwrap();
        assert_eq!((endpoint.host.as_str(), endpoint.port), ("::1", 2379));
        assert_eq!(
            parse_endpoint("https://10.0.0.1:1").unwrap().host,
            "10.0.0.1"
        );
        for bad in [
            "http://etcd:2379",
            "https://etcd",
            "https://:2379",
            "https://etcd:port",
            "https://etcd:2379/v3",
            "https://user@etcd:2379",
            "etcd:2379",
        ] {
            assert!(parse_endpoint(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn failures_map_by_whether_the_request_may_have_applied() {
        let unknown = Failure::Status {
            code: 4,
            message: "request timed out".into(),
        };
        assert!(unknown.for_write().may_have_applied());
        let refused = Failure::Status {
            code: 7,
            message: "permission denied".into(),
        };
        assert!(!refused.for_write().may_have_applied());
        assert!(Failure::Sent("reset".into()).for_write().may_have_applied());
        assert!(
            !Failure::NotSent("refused".into())
                .for_write()
                .may_have_applied()
        );
        assert!(!Failure::Sent("reset".into()).for_read().may_have_applied());
    }

    #[test]
    fn error_answers_are_parsed_in_both_gateway_forms() {
        let plain =
            serde_json::json!({"code": 5, "message": "etcdserver: requested lease not found"});
        let failure = status_failure(&plain, 404);
        assert!(failure.is_lease_not_found());
        let streamed = serde_json::json!({"error": {"grpc_code": 14, "message": "no leader"}});
        assert_eq!(
            status_failure(&streamed, 200),
            Failure::Status {
                code: 14,
                message: "no leader".into()
            }
        );
    }

    #[test]
    fn missing_tls_files_are_reported() {
        let missing = Path::new("/nonexistent/knotrel-test.pem");
        let error = Transport::new(
            &["https://etcd:2379".to_owned()],
            missing,
            missing,
            missing,
            Duration::from_secs(1),
        )
        .unwrap_err();
        assert!(matches!(error, ControlPlaneError::Invalid(detail) if detail.contains("CA file")));
        assert!(Transport::new(&[], missing, missing, missing, Duration::from_secs(1)).is_err());
    }

    use super::super::fake::{Reply, fixture, serve, serve_gauged};
    use std::io::Write as _;

    fn transport(endpoints: Vec<String>, timeout: Duration) -> Transport {
        Transport::new(
            &endpoints,
            &fixture("ca.pem"),
            &fixture("client.pem"),
            &fixture("client-key.pem"),
            timeout,
        )
        .unwrap()
    }

    /// A temporary file holding `text`.
    fn temp_file(name: &str, text: &str) -> std::path::PathBuf {
        let path =
            std::env::temp_dir().join(format!("knotrel-cluster-{}-{name}", std::process::id()));
        std::fs::File::create(&path)
            .unwrap()
            .write_all(text.as_bytes())
            .unwrap();
        path
    }

    fn invalid(error: ControlPlaneError, what: &str) {
        assert!(
            matches!(&error, ControlPlaneError::Invalid(detail) if detail.contains(what)),
            "{error}"
        );
    }

    #[test]
    fn tls_files_are_checked() {
        let (ca, cert, key) = (
            fixture("ca.pem"),
            fixture("client.pem"),
            fixture("client-key.pem"),
        );
        let none = temp_file("none.pem", "no PEM here\n");
        let garbage = temp_file(
            "garbage.pem",
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        );
        let broken = temp_file(
            "broken.pem",
            "-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n",
        );
        let second = Duration::from_secs(1);
        let endpoints = ["https://127.0.0.1:1".to_owned()];
        let new = |ca: &Path, cert: &Path, key: &Path| {
            Transport::new(&endpoints, ca, cert, key, second).unwrap_err()
        };
        invalid(new(&none, &cert, &key), "CA file");
        invalid(new(&garbage, &cert, &key), "CA file");
        invalid(new(&broken, &cert, &key), "CA file");
        invalid(new(&ca, &none, &key), "certificate file");
        invalid(new(&ca, &broken, &key), "certificate file");
        invalid(new(&ca, &cert, &none), "key file");
        // The server's key does not match the client certificate.
        invalid(new(&ca, &cert, &fixture("server-key.pem")), "key file");
        let bad_endpoint = ["http://127.0.0.1:1".to_owned()];
        assert!(Transport::new(&bad_endpoint, &ca, &cert, &key, second).is_err());

        let debug = format!("{:?}", transport(endpoints.to_vec(), second));
        assert!(
            debug.contains("Transport") && debug.contains("127.0.0.1"),
            "{debug}"
        );
        for path in [none, garbage, broken] {
            let _ = std::fs::remove_file(path);
        }
    }

    #[tokio::test]
    async fn answers_and_failures_are_told_apart() {
        let endpoint = serve(|path, body| match path {
            "/ok" => Reply::Json(200, format!("{{\"echo\":{body}}}")),
            "/refused" => Reply::Json(400, r#"{"code":9,"message":"no"}"#.into()),
            "/bare" => Reply::Json(500, "{}".into()),
            "/error" => Reply::Json(200, r#"{"error":{"grpc_code":14,"message":"lost"}}"#.into()),
            "/garbled" => Reply::Json(200, "not json".into()),
            "/truncated" => Reply::Truncated,
            "/hang" => Reply::Hang,
            _ => Reply::Close,
        })
        .await;
        let client = transport(vec![endpoint], Duration::from_secs(5));
        let value = client
            .post(Lane::Catalog, "/ok", b"[1]".to_vec(), None)
            .await
            .unwrap();
        assert_eq!(value["echo"], serde_json::json!([1]));
        // The connection went back to the pool and is reused.
        assert_eq!(
            client
                .post(Lane::Catalog, "/ok", b"2".to_vec(), None)
                .await
                .unwrap()["echo"],
            2
        );

        let status = |code, message: &str| Failure::Status {
            code,
            message: message.into(),
        };
        let refused = client
            .post(Lane::Catalog, "/refused", b"{}".to_vec(), None)
            .await
            .unwrap_err();
        assert_eq!(refused, status(9, "no"));
        let bare = client
            .post(Lane::Catalog, "/bare", b"{}".to_vec(), None)
            .await
            .unwrap_err();
        assert_eq!(bare, status(0, "etcd answered HTTP 500"));
        let error = client
            .post(Lane::Catalog, "/error", b"{}".to_vec(), None)
            .await
            .unwrap_err();
        assert_eq!(error, status(14, "lost"));
        for path in ["/garbled", "/truncated", "/closed"] {
            let failure = client
                .post(Lane::Catalog, path, b"{}".to_vec(), None)
                .await
                .unwrap_err();
            assert!(matches!(failure, Failure::Sent(_)), "{path}: {failure:?}");
        }

        let impatient = transport(client_endpoints(&client), Duration::from_millis(200));
        let failure = impatient
            .post(Lane::Catalog, "/hang", b"{}".to_vec(), None)
            .await
            .unwrap_err();
        assert!(matches!(failure, Failure::Sent(detail) if detail.contains("within")));
    }

    /// Records every observed request.
    #[derive(Debug, Default)]
    struct Recorder(Mutex<Vec<(EtcdRpc, EtcdOutcome, Duration)>>);

    impl EtcdObserver for Recorder {
        fn request(&self, rpc: EtcdRpc, outcome: EtcdOutcome, elapsed: Duration) {
            self.0.lock().unwrap().push((rpc, outcome, elapsed));
        }
    }

    #[tokio::test]
    async fn every_request_is_observed_with_its_outcome() {
        let endpoint = serve(|path, _| match path {
            "/v3/kv/range" => Reply::Json(200, "{}".into()),
            "/v3/kv/txn" => Reply::Json(400, r#"{"code":9,"message":"no"}"#.into()),
            "/v3/lease/keepalive" => Reply::Truncated,
            "/v3/watch" => Reply::Json(503, r#"{"code":14,"message":"down"}"#.into()),
            _ => Reply::Hang,
        })
        .await;
        let recorder = Arc::new(Recorder::default());
        let client = transport(vec![endpoint], Duration::from_millis(300));
        client.set_observer(Arc::clone(&recorder) as Arc<dyn EtcdObserver>);
        client
            .post(Lane::Catalog, "/v3/kv/range", b"{}".to_vec(), None)
            .await
            .unwrap();
        let _ = client
            .post(Lane::Catalog, "/v3/kv/txn", b"{}".to_vec(), None)
            .await;
        let _ = client
            .post(Lane::Lease, "/v3/lease/keepalive", b"{}".to_vec(), None)
            .await;
        let _ = client
            .post(Lane::Lease, "/v3/auth/authenticate", b"{}".to_vec(), None)
            .await;
        let _ = client.stream("/v3/watch", b"{}".to_vec(), None, None).await;
        let unreachable = transport(
            vec!["https://127.0.0.1:1".to_owned()],
            // Long enough for a refused connection on every platform:
            // Windows retries a refused connection for about 2 seconds.
            Duration::from_secs(10),
        );
        unreachable.set_observer(Arc::clone(&recorder) as Arc<dyn EtcdObserver>);
        let _ = unreachable
            .post(Lane::Lease, "/v3/lease/grant", b"{}".to_vec(), None)
            .await;

        let seen: Vec<_> = recorder
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|(rpc, outcome, _)| (*rpc, *outcome))
            .collect();
        assert_eq!(
            seen,
            [
                (EtcdRpc::Range, EtcdOutcome::Success),
                (EtcdRpc::Txn, EtcdOutcome::Error),
                (EtcdRpc::LeaseKeepAlive, EtcdOutcome::NoAnswer),
                (EtcdRpc::Authenticate, EtcdOutcome::NoAnswer),
                (EtcdRpc::Watch, EtcdOutcome::Error),
                (EtcdRpc::LeaseGrant, EtcdOutcome::NotSent),
            ]
        );
        // The hanging call is timed up to the request timeout.
        let hung = recorder.0.lock().unwrap()[3].2;
        assert!(hung >= Duration::from_millis(300), "{hung:?}");
    }

    fn client_endpoints(client: &Transport) -> Vec<String> {
        client
            .endpoints
            .iter()
            .map(|endpoint| format!("https://{}:{}", endpoint.host, endpoint.port))
            .collect()
    }

    #[tokio::test]
    async fn concurrent_calls_beyond_the_pool_reuse_its_connections() {
        let (endpoint, gauge) =
            serve_gauged(|_, _| Reply::After(Duration::from_millis(20), "{}".into())).await;
        let client = Arc::new(transport(vec![endpoint], Duration::from_secs(10)));
        // Ten times as many calls at once as the pool has connections, twice.
        for _ in 0..2 {
            let calls: Vec<_> = (0..CATALOG_CONNECTIONS * 10)
                .map(|_| {
                    let client = Arc::clone(&client);
                    tokio::spawn(async move {
                        client.post(Lane::Catalog, "/a", b"{}".to_vec(), None).await
                    })
                })
                .collect();
            for call in calls {
                call.await.unwrap().unwrap();
            }
        }
        // The excess calls waited for a connection instead of opening one.
        assert!(client.opened(Lane::Catalog) <= CATALOG_CONNECTIONS);
        assert!(gauge.peak() <= CATALOG_CONNECTIONS);
        let idle = client.catalog.idle.lock().unwrap().len();
        assert!(idle <= CATALOG_CONNECTIONS);
        assert_eq!(client.opened(Lane::Lease), 0);
    }

    #[tokio::test]
    async fn lease_calls_go_through_while_the_catalog_connections_are_busy() {
        let (endpoint, gauge) = serve_gauged(|path, _| match path {
            "/v3/kv/range" => Reply::Hang,
            _ => Reply::Json(200, "{}".into()),
        })
        .await;
        // A keep-alive has a third of the timeout: 3 s leaves it 1 s, a wide
        // margin on a slow runner (500 ms left it 166 ms, which a run under
        // coverage instrumentation missed).
        let client = Arc::new(transport(vec![endpoint], Duration::from_secs(3)));
        // Every catalog connection waits for an answer, and more calls
        // wait for a connection.
        let busy: Vec<_> = (0..CATALOG_CONNECTIONS + 8)
            .map(|_| {
                let client = Arc::clone(&client);
                tokio::spawn(async move {
                    client
                        .post(Lane::Catalog, "/v3/kv/range", b"{}".to_vec(), None)
                        .await
                })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(100)).await;
        // The keep-alive has connections of its own.
        client
            .post(Lane::Lease, "/v3/lease/keepalive", b"{}".to_vec(), None)
            .await
            .unwrap();
        // The catalog calls end without an answer; a call that never got a
        // connection sent nothing.
        for call in busy {
            match call.await.unwrap().unwrap_err() {
                Failure::NotSent(detail) => assert!(detail.contains("busy"), "{detail}"),
                Failure::Sent(_) => {}
                failure => panic!("{failure:?}"),
            }
        }
        // A call that timed out closed its connection, and a waiting call
        // then opened another: never more than the pool and the lease
        // lane at once.
        assert!(gauge.peak() <= CATALOG_CONNECTIONS + LEASE_CONNECTIONS);
    }

    #[tokio::test]
    async fn a_call_that_finds_every_connection_busy_sends_nothing() {
        let endpoint = serve(|_, _| Reply::Json(200, "{}".into())).await;
        let client = transport(vec![endpoint], Duration::from_millis(200));
        // Every catalog connection is in use.
        let busy = client
            .catalog
            .permits
            .acquire_many(u32::try_from(CATALOG_CONNECTIONS).unwrap())
            .await
            .unwrap();
        let failure = client
            .post(Lane::Catalog, "/a", b"{}".to_vec(), None)
            .await
            .unwrap_err();
        assert!(
            matches!(&failure, Failure::NotSent(detail) if detail.contains("busy")),
            "{failure:?}"
        );
        assert_eq!(client.opened(Lane::Catalog), 0);
        // The lease lane is not affected, and a freed connection is used.
        client
            .post(Lane::Lease, "/a", b"{}".to_vec(), None)
            .await
            .unwrap();
        drop(busy);
        client
            .post(Lane::Catalog, "/a", b"{}".to_vec(), None)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn closed_idle_connections_are_replaced() {
        let endpoint = serve(|_, _| Reply::JsonThenClose(200, "{}".into())).await;
        let client = transport(vec![endpoint], Duration::from_secs(5));
        client
            .post(Lane::Catalog, "/a", b"{}".to_vec(), None)
            .await
            .unwrap();
        // Let the client see the server close the pooled connection.
        tokio::time::sleep(Duration::from_millis(200)).await;
        client
            .post(Lane::Catalog, "/b", b"{}".to_vec(), None)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_server_without_tls_is_skipped() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let plain = format!(
            "https://127.0.0.1:{}",
            listener.local_addr().unwrap().port()
        );
        tokio::spawn(async move {
            loop {
                let (mut tcp, _) = listener.accept().await.unwrap();
                use tokio::io::AsyncWriteExt as _;
                let _ = tcp.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n").await;
            }
        });
        let endpoint = serve(|_, _| Reply::Json(200, "{}".into())).await;
        let client = transport(vec![plain.clone(), endpoint], Duration::from_secs(5));
        client
            .post(Lane::Catalog, "/a", b"{}".to_vec(), None)
            .await
            .unwrap();
        // Port 1 refuses connections.
        let alone = transport(
            vec!["https://127.0.0.1:1".into(), plain],
            Duration::from_secs(5),
        );
        let failure = alone
            .post(Lane::Catalog, "/a", b"{}".to_vec(), None)
            .await
            .unwrap_err();
        assert!(matches!(failure, Failure::NotSent(_)), "{failure:?}");
    }

    #[tokio::test]
    async fn streams_report_refusals() {
        let endpoint = serve(|path, _| match path {
            "/refused" => Reply::Json(400, r#"{"code":3,"message":"bad watch"}"#.into()),
            "/hang" => Reply::Hang,
            _ => Reply::Close,
        })
        .await;
        let client = transport(vec![endpoint], Duration::from_millis(300));
        let refused = client
            .stream("/refused", b"{}".to_vec(), None, None)
            .await
            .unwrap_err();
        assert!(
            matches!(refused, Failure::Status { code: 3, .. }),
            "{refused:?}"
        );
        let closed = client
            .stream("/closed", b"{}".to_vec(), None, None)
            .await
            .unwrap_err();
        assert!(matches!(closed, Failure::Sent(_)), "{closed:?}");
        let hung = client
            .stream("/hang", b"{}".to_vec(), None, None)
            .await
            .unwrap_err();
        assert!(matches!(hung, Failure::Sent(_)), "{hung:?}");
    }

    // ----- A member that stops answering ----------------------------------
    //
    // A cut-off member can accept connections and never answer. The first
    // three tests fail on the transport of knotrel 1.5.0 to 1.7.0, which
    // waited on such a member for the whole request timeout and tried it
    // first again on the next call.

    use super::super::fake::serve_silent;
    use std::sync::atomic::AtomicBool;

    const KEEP_ALIVE_PATH: &str = "/v3/lease/keepalive";

    /// A server that answers `{}` until `silent` is set, then never again,
    /// on new connections as on pooled ones; `seen` counts its requests.
    async fn falls_silent(silent: Arc<AtomicBool>, seen: Arc<AtomicUsize>) -> String {
        serve(move |_, _| {
            seen.fetch_add(1, Ordering::SeqCst);
            if silent.load(Ordering::SeqCst) {
                Reply::Hang
            } else {
                Reply::Json(200, "{}".into())
            }
        })
        .await
    }

    async fn healthy() -> String {
        serve(|_, _| Reply::Json(200, "{}".into())).await
    }

    #[tokio::test]
    async fn a_member_that_never_finishes_tls_does_not_hold_up_a_call() {
        let timeout = Duration::from_secs(2);
        let client = transport(vec![serve_silent().await, healthy().await], timeout);
        let started = tokio::time::Instant::now();
        client
            .post(Lane::Catalog, "/v3/kv/range", b"{}".to_vec(), None)
            .await
            .unwrap();
        // Connecting to the silent member had half the timeout.
        assert!(started.elapsed() < timeout, "{:?}", started.elapsed());
        // The next call starts on the member that answered.
        let started = tokio::time::Instant::now();
        client
            .post(Lane::Lease, KEEP_ALIVE_PATH, b"{}".to_vec(), None)
            .await
            .unwrap();
        assert!(started.elapsed() < timeout / 4, "{:?}", started.elapsed());
    }

    #[tokio::test]
    async fn a_request_unanswered_after_tls_sends_the_next_call_elsewhere() {
        let seen = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&seen);
        let hanging = serve(move |_, _| {
            counted.fetch_add(1, Ordering::SeqCst);
            Reply::Hang
        })
        .await;
        let client = transport(vec![hanging, healthy().await], Duration::from_millis(600));
        // A write that got no answer may have applied: it is reported so,
        // and the transport does not send it again.
        let failure = client
            .post(Lane::Catalog, "/v3/kv/txn", b"{}".to_vec(), None)
            .await
            .unwrap_err();
        assert!(matches!(&failure, Failure::Sent(_)), "{failure:?}");
        assert!(failure.for_write().may_have_applied());
        assert_eq!(seen.load(Ordering::SeqCst), 1);
        // The next calls go to the other member.
        for _ in 0..3 {
            client
                .post(Lane::Catalog, "/v3/kv/range", b"{}".to_vec(), None)
                .await
                .unwrap();
        }
        assert_eq!(seen.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn pooled_connections_to_a_member_that_falls_silent_are_closed_in_both_lanes() {
        let silent = Arc::new(AtomicBool::new(false));
        let seen = Arc::new(AtomicUsize::new(0));
        let first = falls_silent(Arc::clone(&silent), Arc::clone(&seen)).await;
        let timeout = Duration::from_millis(900);
        let client = transport(vec![first, healthy().await], timeout);
        // Both lanes keep an idle connection to the first member.
        client
            .post(Lane::Catalog, "/v3/kv/range", b"{}".to_vec(), None)
            .await
            .unwrap();
        client
            .post(Lane::Lease, KEEP_ALIVE_PATH, b"{}".to_vec(), None)
            .await
            .unwrap();
        silent.store(true, Ordering::SeqCst);
        // The keep-alive on the pooled connection gets no answer and gives
        // up within a third of the timeout.
        let started = tokio::time::Instant::now();
        let failure = client
            .post(Lane::Lease, KEEP_ALIVE_PATH, b"{}".to_vec(), None)
            .await
            .unwrap_err();
        assert!(matches!(failure, Failure::Sent(_)), "{failure:?}");
        assert!(started.elapsed() < timeout / 2, "{:?}", started.elapsed());
        // The next keep-alive and catalog call both go to the other member:
        // the idle catalog connection to the silent one was closed too.
        let started = tokio::time::Instant::now();
        client
            .post(Lane::Lease, KEEP_ALIVE_PATH, b"{}".to_vec(), None)
            .await
            .unwrap();
        client
            .post(Lane::Catalog, "/v3/kv/range", b"{}".to_vec(), None)
            .await
            .unwrap();
        assert!(started.elapsed() < timeout / 2, "{:?}", started.elapsed());
        assert_eq!(seen.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_member_avoided_after_one_slow_answer_is_used_again() {
        let answers = AtomicUsize::new(0);
        // The first answer of the first member comes too late.
        let slow_once = serve(move |_, _| {
            if answers.fetch_add(1, Ordering::SeqCst) == 0 {
                Reply::After(Duration::from_millis(600), "{}".into())
            } else {
                Reply::Json(200, "{}".into())
            }
        })
        .await;
        let silent = Arc::new(AtomicBool::new(false));
        let second = falls_silent(Arc::clone(&silent), Arc::new(AtomicUsize::new(0))).await;
        let client = transport(vec![slow_once, second], Duration::from_millis(300));
        let range = || client.post(Lane::Catalog, "/v3/kv/range", b"{}".to_vec(), None);
        assert!(range().await.is_err());
        // The second member answers instead, until it falls silent.
        range().await.unwrap();
        silent.store(true, Ordering::SeqCst);
        assert!(range().await.is_err());
        // The first member is preferred again, and answers.
        range().await.unwrap();
    }

    // A member cut off from its peers while its clients still reach it
    // answers at once that it cannot serve, or breaks a connection. The
    // next two tests fail on the first version of this fix, which avoided
    // only members that did not connect or answer in time.

    /// A server that answers `{}` until `failing` is set, then answers with
    /// `failure`; `seen` counts its requests.
    async fn starts_failing(
        failing: Arc<AtomicBool>,
        seen: Arc<AtomicUsize>,
        failure: Reply,
    ) -> String {
        serve(move |_, _| {
            seen.fetch_add(1, Ordering::SeqCst);
            if failing.load(Ordering::SeqCst) {
                failure.clone()
            } else {
                Reply::Json(200, "{}".into())
            }
        })
        .await
    }

    #[tokio::test]
    async fn a_member_that_cannot_serve_sends_the_next_calls_elsewhere_in_both_lanes() {
        for (code, message) in [
            (14, "etcdserver: no leader"),
            (4, "context deadline exceeded"),
        ] {
            let failing = Arc::new(AtomicBool::new(false));
            let seen = Arc::new(AtomicUsize::new(0));
            let answer = Reply::Json(503, format!(r#"{{"code":{code},"message":"{message}"}}"#));
            let first = starts_failing(Arc::clone(&failing), Arc::clone(&seen), answer).await;
            let client = transport(vec![first, healthy().await], Duration::from_secs(2));
            // Both lanes keep an idle connection to the first member.
            client
                .post(Lane::Catalog, "/v3/kv/range", b"{}".to_vec(), None)
                .await
                .unwrap();
            client
                .post(Lane::Lease, KEEP_ALIVE_PATH, b"{}".to_vec(), None)
                .await
                .unwrap();
            failing.store(true, Ordering::SeqCst);
            // The answer is returned as it is: a write the member refused
            // is not sent again, and nothing is retried.
            let failure = client
                .post(Lane::Lease, KEEP_ALIVE_PATH, b"{}".to_vec(), None)
                .await
                .unwrap_err();
            assert!(
                matches!(&failure, Failure::Status { code: c, .. } if *c == code),
                "{failure:?}"
            );
            assert_eq!(seen.load(Ordering::SeqCst), 3);
            // The next calls of both lanes go to the other member.
            for _ in 0..3 {
                client
                    .post(Lane::Lease, KEEP_ALIVE_PATH, b"{}".to_vec(), None)
                    .await
                    .unwrap();
                client
                    .post(Lane::Catalog, "/v3/kv/range", b"{}".to_vec(), None)
                    .await
                    .unwrap();
            }
            assert_eq!(seen.load(Ordering::SeqCst), 3, "code {code}");
        }
    }

    #[tokio::test]
    async fn a_connection_that_breaks_after_the_request_sends_the_next_call_elsewhere() {
        let failing = Arc::new(AtomicBool::new(false));
        let seen = Arc::new(AtomicUsize::new(0));
        let first = starts_failing(Arc::clone(&failing), Arc::clone(&seen), Reply::Close).await;
        let client = transport(vec![first, healthy().await], Duration::from_secs(2));
        client
            .post(Lane::Catalog, "/v3/kv/range", b"{}".to_vec(), None)
            .await
            .unwrap();
        failing.store(true, Ordering::SeqCst);
        // A write whose connection broke after it was sent may have
        // applied: it is reported so, and not sent again.
        let failure = client
            .post(Lane::Catalog, "/v3/kv/txn", b"{}".to_vec(), None)
            .await
            .unwrap_err();
        assert!(matches!(&failure, Failure::Sent(_)), "{failure:?}");
        assert!(failure.for_write().may_have_applied());
        assert_eq!(seen.load(Ordering::SeqCst), 2);
        for _ in 0..3 {
            client
                .post(Lane::Catalog, "/v3/kv/range", b"{}".to_vec(), None)
                .await
                .unwrap();
        }
        assert_eq!(seen.load(Ordering::SeqCst), 2);
    }

    /// When no member can serve (a cluster without a leader), requests move
    /// round the members and open at most one connection per failed
    /// request: avoiding closes idle connections only, never more.
    #[tokio::test]
    async fn no_member_serving_opens_no_more_connections_than_requests() {
        let seen: Vec<_> = (0..3).map(|_| Arc::new(AtomicUsize::new(0))).collect();
        let mut endpoints = Vec::new();
        for counter in &seen {
            let counter = Arc::clone(counter);
            endpoints.push(
                serve(move |_, _| {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Reply::Json(
                        503,
                        r#"{"code":14,"message":"etcdserver: no leader"}"#.into(),
                    )
                })
                .await,
            );
        }
        let client = Arc::new(transport(endpoints, Duration::from_secs(2)));
        // 4 rounds of 32 concurrent catalog calls, every pooled connection
        // busy at once.
        let mut calls = 0;
        for _ in 0..4 {
            let mut tasks = Vec::new();
            for _ in 0..32 {
                let client = Arc::clone(&client);
                tasks.push(tokio::spawn(async move {
                    client
                        .post(Lane::Catalog, "/v3/kv/range", b"{}".to_vec(), None)
                        .await
                }));
            }
            for task in tasks {
                let failure = task.await.unwrap().unwrap_err();
                assert!(unavailable(&failure), "{failure:?}");
                calls += 1;
            }
        }
        let opened = client.opened(Lane::Catalog);
        assert!(opened <= calls, "{opened} connections for {calls} calls");
        // Every member was asked: the calls moved round them.
        assert!(
            seen.iter()
                .all(|counter| counter.load(Ordering::SeqCst) > 0)
        );
        eprintln!("{opened} connections opened for {calls} failed calls");
    }
}
