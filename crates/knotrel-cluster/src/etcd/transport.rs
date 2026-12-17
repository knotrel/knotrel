//! HTTP/1.1 over TLS, with a client certificate, to etcd's JSON gateway.

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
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

/// An open connection and the host it was opened to.
type Connection = (SendRequest<Full<Bytes>>, String);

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
pub(crate) struct Transport {
    endpoints: Vec<Endpoint>,
    connector: TlsConnector,
    timeout: Duration,
    /// Index of the endpoint to try first: the last one that answered.
    preferred: AtomicUsize,
    catalog: Pool,
    lease: Pool,
    /// Told of every request's outcome and duration, for metrics.
    observer: Option<Arc<dyn EtcdObserver>>,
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
            observer: None,
        })
    }

    /// Tells `observer` of every request from now on.
    pub(crate) fn set_observer(&mut self, observer: Arc<dyn EtcdObserver>) {
        self.observer = Some(observer);
    }

    /// The observer told of every request, if any.
    pub(crate) fn observer(&self) -> Option<&Arc<dyn EtcdObserver>> {
        self.observer.as_ref()
    }

    /// Reports a request to `path`, started at `started`, to the observer.
    fn observe<T>(&self, path: &str, started: tokio::time::Instant, result: &Result<T, Failure>) {
        if let Some(observer) = &self.observer {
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
    /// with the preferred endpoint.
    async fn connect(&self) -> Result<(SendRequest<Full<Bytes>>, String), Failure> {
        let first = self.preferred.load(Ordering::Relaxed);
        let mut errors = Vec::new();
        for offset in 0..self.endpoints.len() {
            let index = (first + offset) % self.endpoints.len();
            let endpoint = &self.endpoints[index];
            match self.connect_to(endpoint).await {
                Ok(sender) => {
                    self.preferred.store(index, Ordering::Relaxed);
                    return Ok((sender, endpoint.host.clone()));
                }
                Err(error) => errors.push(format!("{}:{}: {error}", endpoint.host, endpoint.port)),
            }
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

    /// An idle connection of `pool` that is still open, or a new one.
    /// The caller holds one of the pool's permits.
    async fn sender(&self, pool: &Pool) -> Result<Connection, Failure> {
        loop {
            let idle = pool
                .idle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop();
            let Some((mut sender, host)) = idle else {
                break;
            };
            if sender.ready().await.is_ok() {
                return Ok((sender, host));
            }
        }
        pool.opened.fetch_add(1, Ordering::Relaxed);
        self.connect().await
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
    /// a free connection at most the request timeout, and nothing is sent
    /// if none frees up; the request itself then has the request timeout
    /// too.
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
        let Ok(Ok(_permit)) = tokio::time::timeout(self.timeout, pool.permits.acquire()).await
        else {
            return Err(Failure::NotSent(format!(
                "every etcd connection stayed busy for {} ms",
                self.timeout.as_millis()
            )));
        };
        match tokio::time::timeout(self.timeout, self.post_inner(pool, path, body, token)).await {
            Ok(result) => result,
            Err(_) => Err(Failure::Sent(format!(
                "no answer from etcd within {} ms",
                self.timeout.as_millis()
            ))),
        }
    }

    async fn post_inner(
        &self,
        pool: &Pool,
        path: &str,
        body: Vec<u8>,
        token: Option<&str>,
    ) -> Result<serde_json::Value, Failure> {
        let (mut sender, host) = self.sender(pool).await?;
        let request = Self::request(path, &host, body, token)?;
        let response = sender
            .send_request(request)
            .await
            .map_err(|error| Failure::Sent(error.to_string()))?;
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .map_err(|error| Failure::Sent(error.to_string()))?
            .to_bytes();
        Self::give_back(pool, (sender, host));
        let value: serde_json::Value = serde_json::from_slice(&bytes)
            .map_err(|error| Failure::Sent(format!("invalid answer from etcd: {error}")))?;
        if status.is_success() && value.get("error").is_none() {
            Ok(value)
        } else {
            Err(status_failure(&value, status.as_u16()))
        }
    }

    /// Posts a JSON body to `path` on a connection of its own, with the
    /// authentication `token` if any, and returns the streamed answer, for
    /// watches. Only connecting and the response head are bounded by the
    /// timeout.
    pub(crate) async fn stream(
        &self,
        path: &str,
        body: Vec<u8>,
        token: Option<&str>,
    ) -> Result<Incoming, Failure> {
        let open = async {
            let (mut sender, host) = self.connect().await?;
            let request = Self::request(path, &host, body, token)?;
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
                return Err(status_failure(&value, status.as_u16()));
            }
            Ok(response.into_body())
        };
        let started = tokio::time::Instant::now();
        let result = tokio::time::timeout(self.timeout, open)
            .await
            .unwrap_or_else(|_| Err(Failure::Sent("no answer from etcd".to_owned())));
        self.observe(path, started, &result);
        result
    }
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
        let mut client = transport(vec![endpoint], Duration::from_millis(300));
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
        let _ = client.stream("/v3/watch", b"{}".to_vec(), None).await;
        let mut unreachable = transport(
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
        let client = Arc::new(transport(vec![endpoint], Duration::from_millis(500)));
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
            .stream("/refused", b"{}".to_vec(), None)
            .await
            .unwrap_err();
        assert!(
            matches!(refused, Failure::Status { code: 3, .. }),
            "{refused:?}"
        );
        let closed = client
            .stream("/closed", b"{}".to_vec(), None)
            .await
            .unwrap_err();
        assert!(matches!(closed, Failure::Sent(_)), "{closed:?}");
        let hung = client
            .stream("/hang", b"{}".to_vec(), None)
            .await
            .unwrap_err();
        assert!(matches!(hung, Failure::Sent(_)), "{hung:?}");
    }
}
