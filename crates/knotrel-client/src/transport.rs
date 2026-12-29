//! HTTP/1.1 exchanges with one origin, over reusable connections.
//!
//! The transport never follows a redirect: a `3xx` answer is returned like
//! any other, so an origin outside the trusted set is never contacted by
//! the HTTP stack on its own. Every failure says whether the request may
//! have reached the server, which decides whether a write's outcome is
//! unknown.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::header::{
    ACCEPT, AUTHORIZATION, CONTENT_TYPE, HOST, HeaderName, HeaderValue, RETRY_AFTER, USER_AGENT,
};
use http::{Method, Request};
use http_body_util::{BodyExt, Full, Limited};
use hyper::client::conn::http1::{self, SendRequest};
use hyper_util::rt::TokioIo;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use tokio::net::TcpStream;
use tokio::time::timeout_at;
use tokio_rustls::TlsConnector;

use crate::config::{Origin, Scheme, Settings};
use crate::error::{Error, TransportError, TransportErrorKind};

/// The largest answer body read; Knotrel's answers to the routes this
/// client uses are far smaller.
const MAX_ANSWER_BYTES: usize = 4 << 20;

/// Idle connections kept per origin.
const MAX_IDLE_PER_ORIGIN: usize = 8;

/// The `User-Agent` of every request.
const AGENT: &str = concat!("knotrel-client/", env!("CARGO_PKG_VERSION"));

/// One request, ready to be sent to any origin as it is: method, path and
/// query, body and headers stay the same on every attempt.
#[derive(Clone, Debug)]
pub(crate) struct Prepared {
    pub(crate) method: Method,
    pub(crate) path: String,
    pub(crate) body: Option<Bytes>,
    pub(crate) idempotency_key: Option<HeaderValue>,
}

/// A complete answer.
#[derive(Debug)]
pub(crate) struct Answer {
    pub(crate) status: u16,
    pub(crate) retry_after: Option<Duration>,
    pub(crate) body: Bytes,
}

/// A failed exchange.
#[derive(Debug)]
pub(crate) struct Failure {
    /// Whether the request may have reached the server.
    pub(crate) sent: bool,
    pub(crate) error: TransportError,
}

impl Failure {
    fn new(sent: bool, kind: TransportErrorKind, origin: &Origin, detail: String) -> Self {
        Self {
            sent,
            error: TransportError {
                kind,
                origin: origin.to_string(),
                sent,
                detail,
            },
        }
    }
}

struct Idle {
    sender: SendRequest<Full<Bytes>>,
    since: Instant,
}

/// The connections of one client.
pub(crate) struct Transport {
    settings: Arc<Settings>,
    /// The `Authorization` header, if any, computed once.
    authorization: Option<HeaderValue>,
    /// The TLS configuration, made at the first `https://` connection.
    tls: OnceLock<TlsConnector>,
    /// The certificate presented to servers that ask for one.
    identity: Option<Arc<SingleCertAndKey>>,
    idle: Mutex<HashMap<Origin, Vec<Idle>>>,
}

impl Transport {
    pub(crate) fn new(settings: Arc<Settings>) -> Result<Self, Error> {
        let authorization = settings
            .credentials
            .as_ref()
            .map(crate::config::Credentials::header)
            .transpose()?;
        let identity = settings
            .client_certificate
            .as_ref()
            .map(|own| client_identity(&own.chain, &own.key).map_err(Error::InvalidArgument))
            .transpose()?;
        // Configured roots are checked now, so a bad bundle fails `build`;
        // the operating system's roots are loaded at the first `https://`
        // connection.
        let tls = OnceLock::new();
        if !settings.root_certificates.is_empty() {
            let roots = pem_roots(&settings.root_certificates).map_err(Error::InvalidArgument)?;
            let _ = tls.set(tls_connector(roots, identity.clone()));
        }
        Ok(Self {
            settings,
            authorization,
            tls,
            identity,
            idle: Mutex::new(HashMap::new()),
        })
    }

    fn connector(&self) -> &TlsConnector {
        self.tls
            .get_or_init(|| tls_connector(native_roots(), self.identity.clone()))
    }

    /// Sends `request` to `origin`, which the caller checked is trusted,
    /// and reads the answer, all before `deadline`.
    pub(crate) async fn exchange(
        &self,
        origin: &Origin,
        request: &Prepared,
        deadline: tokio::time::Instant,
    ) -> Result<Answer, Failure> {
        debug_assert!(self.settings.is_trusted(origin));
        // A pooled connection the server closed in the meantime fails
        // before the request is written; the request then goes on a new
        // connection.
        if let Some(sender) = self.pooled(origin) {
            match self.send(origin, sender, request, deadline).await {
                Err(failure) if !failure.sent => {}
                other => return other,
            }
        }
        let sender = self.connect(origin, deadline).await?;
        self.send(origin, sender, request, deadline).await
    }

    fn pooled(&self, origin: &Origin) -> Option<SendRequest<Full<Bytes>>> {
        let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        let list = idle.get_mut(origin)?;
        while let Some(entry) = list.pop() {
            if entry.since.elapsed() < self.settings.pool_idle_timeout && !entry.sender.is_closed()
            {
                return Some(entry.sender);
            }
        }
        None
    }

    fn give_back(&self, origin: &Origin, sender: SendRequest<Full<Bytes>>) {
        if self.settings.pool_idle_timeout.is_zero() || sender.is_closed() {
            return;
        }
        let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        let list = idle.entry(origin.clone()).or_default();
        if list.len() >= MAX_IDLE_PER_ORIGIN {
            list.remove(0);
        }
        list.push(Idle {
            sender,
            since: Instant::now(),
        });
    }

    async fn connect(
        &self,
        origin: &Origin,
        deadline: tokio::time::Instant,
    ) -> Result<SendRequest<Full<Bytes>>, Failure> {
        let bound = deadline.min(tokio::time::Instant::now() + self.settings.connect_timeout);
        match timeout_at(bound, self.open(origin)).await {
            Ok(result) => result,
            Err(_) => Err(Failure::new(
                false,
                if bound == deadline {
                    TransportErrorKind::Timeout
                } else {
                    TransportErrorKind::Connect
                },
                origin,
                "no connection within the bound".to_owned(),
            )),
        }
    }

    async fn open(&self, origin: &Origin) -> Result<SendRequest<Full<Bytes>>, Failure> {
        let not_sent = |kind, detail: String| Failure::new(false, kind, origin, detail);
        let tcp = TcpStream::connect((origin.host.as_str(), origin.port))
            .await
            .map_err(|error| not_sent(TransportErrorKind::Connect, error.to_string()))?;
        // Small requests and answers: Nagle's delay would only add latency.
        let _ = tcp.set_nodelay(true);
        let sender = match origin.scheme {
            Scheme::Http => handshake(TokioIo::new(tcp)).await,
            Scheme::Https => {
                let name = ServerName::try_from(origin.host.clone())
                    .expect("an https origin's host is checked when it is parsed");
                let tls = self.connector().connect(name, tcp).await;
                let tls =
                    tls.map_err(|error| not_sent(TransportErrorKind::Tls, error.to_string()))?;
                handshake(TokioIo::new(tls)).await
            }
        };
        sender.map_err(|error| not_sent(TransportErrorKind::Connect, error.to_string()))
    }

    fn request(&self, origin: &Origin, prepared: &Prepared) -> Request<Full<Bytes>> {
        let mut builder = Request::builder()
            .method(prepared.method.clone())
            .uri(prepared.path.as_str())
            .header(HOST, origin.authority())
            .header(USER_AGENT, AGENT)
            .header(ACCEPT, "application/json");
        if prepared.body.is_some() {
            builder = builder.header(CONTENT_TYPE, "application/json");
        }
        if let Some(key) = &prepared.idempotency_key {
            builder = builder.header(HeaderName::from_static("idempotency-key"), key);
        }
        if let Some(authorization) = &self.authorization {
            builder = builder.header(AUTHORIZATION, authorization);
        }
        for (name, value) in &self.settings.headers {
            builder = builder.header(name, value);
        }
        builder
            .body(Full::new(prepared.body.clone().unwrap_or_default()))
            .expect("paths and headers are checked when they are made")
    }

    async fn send(
        &self,
        origin: &Origin,
        mut sender: SendRequest<Full<Bytes>>,
        prepared: &Prepared,
        deadline: tokio::time::Instant,
    ) -> Result<Answer, Failure> {
        let request = self.request(origin, prepared);
        let exchange = async {
            let response = sender.send_request(request).await.map_err(|error| {
                // Canceled: the connection closed before the request was
                // dispatched, so no byte of it was written.
                let sent = !error.is_canceled();
                Failure::new(sent, TransportErrorKind::Io, origin, error.to_string())
            })?;
            let status = response.status().as_u16();
            let retry_after = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.trim().parse::<u64>().ok())
                .map(Duration::from_secs);
            let body = Limited::new(response.into_body(), MAX_ANSWER_BYTES)
                .collect()
                .await
                .map_err(|error| {
                    Failure::new(true, TransportErrorKind::Io, origin, error.to_string())
                })?
                .to_bytes();
            Ok(Answer {
                status,
                retry_after,
                body,
            })
        };
        match timeout_at(deadline, exchange).await {
            Ok(Ok(answer)) => {
                self.give_back(origin, sender);
                Ok(answer)
            }
            Ok(Err(failure)) => Err(failure),
            Err(_) => Err(Failure::new(
                true,
                TransportErrorKind::Timeout,
                origin,
                "no answer before the deadline".to_owned(),
            )),
        }
    }
}

async fn handshake<T>(io: TokioIo<T>) -> Result<SendRequest<Full<Bytes>>, hyper::Error>
where
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin + 'static,
{
    let (sender, connection) = http1::handshake(io).await?;
    tokio::spawn(async move {
        // Ends when the sender is dropped or the server closes the
        // connection.
        let _ = connection.await;
    });
    Ok(sender)
}

/// The certificate authorities of the operating system. A certificate the
/// platform keeps but rustls cannot use is skipped, as the platform's own
/// clients would.
fn native_roots() -> rustls::RootCertStore {
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_native_certs::load_native_certs().certs {
        let _ = roots.add(cert);
    }
    roots
}

/// The certificate authorities of the configured PEM bundles.
fn pem_roots(bundles: &[Vec<u8>]) -> Result<rustls::RootCertStore, String> {
    let mut roots = rustls::RootCertStore::empty();
    for bundle in bundles {
        for cert in CertificateDer::pem_slice_iter(bundle) {
            let cert = cert.map_err(|error| format!("invalid PEM bundle: {error}"))?;
            let added = roots.add(cert);
            added.map_err(|error| format!("invalid certificate: {error}"))?;
        }
    }
    if roots.is_empty() {
        return Err("the PEM bundles hold no certificate".to_owned());
    }
    Ok(roots)
}

/// The certificate a client presents, from PEM. The errors never quote the
/// key.
fn client_identity(chain: &[u8], key: &[u8]) -> Result<Arc<SingleCertAndKey>, String> {
    let chain = CertificateDer::pem_slice_iter(chain)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| format!("invalid client certificate: {error}"))?;
    if chain.is_empty() {
        return Err("the client certificate PEM holds no certificate".to_owned());
    }
    let key = PrivateKeyDer::from_pem_slice(key)
        .map_err(|_| "the client key is not a PEM private key".to_owned())?;
    // Also refuses a key that does not match the certificate.
    CertifiedKey::from_der(chain, key, &provider())
        .map(|certified| Arc::new(SingleCertAndKey::from(certified)))
        .map_err(|error| format!("unusable client certificate or key: {error}"))
}

fn provider() -> rustls::crypto::CryptoProvider {
    // ring rather than aws-lc-rs: no CMake or C toolchain in an
    // application's build. rustls marks it deprecated for its lack of
    // post-quantum key exchange.
    #[expect(deprecated, reason = "ring keeps the build free of CMake; see above")]
    rustls::crypto::ring::default_provider()
}

/// The TLS client configuration trusting `roots` and presenting `identity`.
fn tls_connector(
    roots: rustls::RootCertStore,
    identity: Option<Arc<SingleCertAndKey>>,
) -> TlsConnector {
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(provider()))
        .with_safe_default_protocol_versions()
        .expect("ring supports the default protocol versions")
        .with_root_certificates(roots);
    let config = match identity {
        Some(identity) => config.with_client_cert_resolver(identity),
        None => config.with_no_client_auth(),
    };
    TlsConnector::from(Arc::new(config))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bad_bundles_are_refused() {
        assert!(pem_roots(&[b"not pem".to_vec()]).is_err());
        let garbage = b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
        assert!(pem_roots(&[garbage.to_vec()]).is_err());
        let broken = b"-----BEGIN CERTIFICATE-----\n!!\n-----END CERTIFICATE-----\n";
        assert!(pem_roots(&[broken.to_vec()]).is_err());
    }
}
