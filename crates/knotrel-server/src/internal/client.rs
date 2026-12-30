//! The client of other nodes' internal listeners.
//!
//! # With `KNOTREL_CLUSTER_INTERNAL_TLS=off` (the default)
//!
//! As in 1.7: the internal network authenticates and encrypts the channel
//! (a service mesh, an encrypted overlay: conditions of a supported
//! deployment, [ADR 0029] decision 3), so the client speaks plain HTTP/1.1
//! to the node's registered `http://host:port` internal URL. It refuses an
//! `https://` URL: that node runs with `mutual`.
//!
//! # With `mutual` ([ADR 0034])
//!
//! The client connects only to an `https://` internal URL, never to an
//! `http://` one, whatever a registration says (no downgrade, decision 4).
//! It presents this node's certificate, verifies the listener's chain
//! against the internal CA and the URL's host, then checks that the
//! certificate identifies the node it meant to reach among the live
//! registrations ([ADR 0033] decision 3, [`super::identity::bind`]). The
//! registrations are read for every request, so a node whose registration
//! is gone (a revoked lease) is refused at once.
//!
//! In both modes each request of [`InternalClient::send`] uses a connection
//! of its own, closed after the answer. A replica sends its fetches over one
//! [`Channel`], which it opens again when the certificates are reloaded (ADR
//! 0038 decision 8). The caller bounds each exchange with its own timeout.
//!
//! [ADR 0029]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md
//! [ADR 0033]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0033-node-identity-and-certificate-binding.md
//! [ADR 0034]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0034-internal-listener-mutual-tls.md

use std::sync::Arc;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::StatusCode;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use knotrel_cluster::{ClusterNodeId, ControlPlane};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use super::identity::{self, Refusal};
use super::tls::{InternalTls, Material, server_name, url_host};
use crate::cluster::telemetry::{ClusterTelemetry, TlsSide};

/// The largest error answer read, whatever the caller's limit for a
/// successful one.
pub(crate) const MAX_ERROR_BODY: usize = 64 * 1024;

/// A failure to exchange a request with a node: no connection, a broken
/// connection, a refused peer ([`Refusal`]), an invalid answer or one over
/// its limit.
pub(crate) type TransportError = Box<dyn std::error::Error + Send + Sync>;

/// How the client reaches other nodes.
#[derive(Clone)]
enum Mode {
    /// Plain HTTP (`KNOTREL_CLUSTER_INTERNAL_TLS=off`).
    Plain,
    /// Mutual TLS with node identity (`mutual`).
    Mutual {
        tls: Arc<InternalTls>,
        plane: Arc<dyn ControlPlane>,
    },
}

/// The node's client of other nodes' internal listeners, shared by planned
/// moves and backup discovery. Cheap to clone.
#[derive(Clone)]
pub(crate) struct InternalClient {
    mode: Mode,
    telemetry: ClusterTelemetry,
    /// Connects every peer at `127.0.0.1` and the URL's port, whatever its
    /// host, so tests name nodes by DNS names that do not resolve.
    #[cfg(test)]
    loopback: bool,
}

impl std::fmt::Debug for InternalClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InternalClient")
            .field("mutual", &self.is_mutual())
            .finish_non_exhaustive()
    }
}

/// Another node's internal listener, as [`InternalClient::peer`] parsed it
/// from the node's registered internal URL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Peer {
    /// The node the client means to reach.
    node: ClusterNodeId,
    /// `host:port`, as the URL names it.
    authority: String,
    /// The host, without IPv6 brackets.
    host: String,
    /// The port; 443 for an `https://` URL that names none.
    port: u16,
}

impl Peer {
    /// `host:port` of the listener, for logs and errors.
    pub(crate) fn authority(&self) -> &str {
        &self.authority
    }
}

impl InternalClient {
    /// The client of a node whose internal traffic is plain HTTP (tests).
    #[cfg(test)]
    pub(crate) fn plain() -> Self {
        Self::new(None, None, ClusterTelemetry::new())
    }

    /// The client of a node with internal mutual TLS `tls` (`None`: off),
    /// reading the registrations from `plane`; refusals count in
    /// `telemetry`.
    ///
    /// # Panics
    ///
    /// If `tls` is set without `plane`.
    pub(crate) fn new(
        tls: Option<Arc<InternalTls>>,
        plane: Option<Arc<dyn ControlPlane>>,
        telemetry: ClusterTelemetry,
    ) -> Self {
        let mode = match tls {
            None => Mode::Plain,
            Some(tls) => Mode::Mutual {
                tls,
                plane: plane.expect("mutual TLS reads the registrations"),
            },
        };
        Self {
            mode,
            telemetry,
            #[cfg(test)]
            loopback: false,
        }
    }

    /// The same client, connecting every peer at `127.0.0.1` (tests only).
    #[cfg(test)]
    pub(crate) fn with_loopback(mut self) -> Self {
        self.loopback = true;
        self
    }

    /// Whether the client uses internal mutual TLS.
    pub(crate) fn is_mutual(&self) -> bool {
        matches!(self.mode, Mode::Mutual { .. })
    }

    /// The listener of `node` at `internal_url`, its registered internal
    /// URL: an `http://host:port` origin without internal TLS, an
    /// `https://` one with `mutual`.
    ///
    /// # Errors
    ///
    /// Why the URL cannot be used: it is not such an origin, or its scheme
    /// is the other setting's (counted as a `mixed_settings` refusal).
    pub(crate) fn peer(&self, node: &ClusterNodeId, internal_url: &str) -> Result<Peer, String> {
        let tls = internal_url.starts_with("https://");
        let parsed = url_host(internal_url).map(str::to_owned).and_then(|host| {
            let authority = internal_url.split_once("://")?.1.trim_end_matches('/');
            let port = match authority.rsplit_once(':') {
                Some((_, port)) if !port.ends_with(']') => port.parse().ok()?,
                _ if tls => 443,
                _ => return None,
            };
            Some(Peer {
                node: node.clone(),
                authority: authority.to_owned(),
                host,
                port,
            })
        });
        let Some(peer) = parsed else {
            return Err(format!(
                "the internal URL {internal_url} of node {node} is not an http:// or https:// origin"
            ));
        };
        match (self.is_mutual(), tls) {
            (false, false) | (true, true) => Ok(peer),
            (false, true) => {
                self.refused(Refusal::MixedSettings);
                Err(format!(
                    "node {node} serves its internal listener over TLS ({internal_url}) and this \
                     node runs with KNOTREL_CLUSTER_INTERNAL_TLS=off: both nodes need the same setting"
                ))
            }
            (true, false) => {
                self.refused(Refusal::MixedSettings);
                Err(format!(
                    "this node runs with KNOTREL_CLUSTER_INTERNAL_TLS=mutual and never uses the \
                     plain internal URL {internal_url} of node {node}: both nodes need the same setting"
                ))
            }
        }
    }

    fn refused(&self, reason: Refusal) {
        self.telemetry.internal_tls_refusal(TlsSide::Client, reason);
    }

    /// Sends `method` `path` (with its query) and `headers` to `peer` on a
    /// connection of its own, and returns the answer's status and body. A
    /// successful answer's body is read up to `limit` bytes, any other up
    /// to [`MAX_ERROR_BODY`].
    ///
    /// # Errors
    ///
    /// The [`TransportError`] of a connection that failed or broke, a peer
    /// refused by mutual TLS (a [`Refusal`]), an invalid answer, or a body
    /// over its limit.
    pub(crate) async fn send(
        &self,
        peer: &Peer,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        limit: usize,
    ) -> Result<(StatusCode, Bytes), TransportError> {
        self.open(peer)
            .await?
            .send(method, path, headers, Bytes::new(), limit)
            .await
    }

    /// Opens a connection to `peer`, for several requests. With mutual TLS
    /// the peer's certificate is checked now, against the registrations read
    /// now.
    ///
    /// # Errors
    ///
    /// The [`TransportError`] of a connection that failed, or a peer refused
    /// by mutual TLS (a [`Refusal`]).
    pub(crate) async fn open(&self, peer: &Peer) -> Result<Channel, TransportError> {
        let (sender, material) = match &self.mode {
            Mode::Plain => (handshake(self.connect(peer).await?).await?, None),
            Mode::Mutual { tls, plane } => {
                let registrations = plane.nodes_with_creation().await.map_err(|error| {
                    format!(
                        "cannot read the node registrations to reach {}: {error}",
                        peer.node
                    )
                })?;
                let registered = identity::registered(registrations);
                let name = server_name(&peer.host)
                    .ok_or_else(|| format!("{} is not a DNS name or IP address", peer.host))?;
                let tcp = self.connect(peer).await?;
                let _ = tcp.set_nodelay(true);
                let material = tls.current();
                let connector = TlsConnector::from(Arc::clone(&material.client));
                let stream = match connector.connect(name, tcp).await {
                    Ok(stream) => stream,
                    Err(error) => {
                        let reason = classify(&error, TlsSide::Client);
                        self.refused(reason);
                        tracing::warn!(node = %peer.node, %error, reason = reason.label(), "internal TLS handshake refused");
                        return Err(Box::new(error));
                    }
                };
                let chain = stream.get_ref().1.peer_certificates().unwrap_or_default();
                let bound = chain
                    .first()
                    .ok_or(Refusal::InvalidCertificate)
                    .and_then(|cert| identity::bind(cert, &peer.node, &registered));
                if let Err(reason) = bound {
                    self.refused(reason);
                    tracing::warn!(node = %peer.node, reason = reason.label(), "the internal listener's certificate does not identify the node");
                    return Err(Box::new(reason));
                }
                let secured = Some((Arc::clone(tls), material));
                (handshake(stream).await?, secured)
            }
        };
        Ok(Channel {
            sender,
            authority: peer.authority.clone(),
            material,
        })
    }

    /// Opens the TCP connection to `peer`.
    async fn connect(&self, peer: &Peer) -> std::io::Result<TcpStream> {
        #[cfg(test)]
        if self.loopback {
            return TcpStream::connect(("127.0.0.1", peer.port)).await;
        }
        match self.mode {
            Mode::Plain => TcpStream::connect(peer.authority.as_str()).await,
            Mode::Mutual { .. } => TcpStream::connect((peer.host.as_str(), peer.port)).await,
        }
    }
}

/// What a failed TLS handshake (`error`, from tokio-rustls) seen by `side`
/// means.
pub(crate) fn classify(error: &std::io::Error, side: TlsSide) -> Refusal {
    use rustls::{AlertDescription, CertificateError, Error};
    let Some(error) = error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<Error>())
    else {
        return Refusal::Handshake;
    };
    match error {
        Error::NoCertificatesPresented => Refusal::NoCertificate,
        Error::InvalidCertificate(
            CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
        ) if side == TlsSide::Client => Refusal::WrongHost,
        Error::InvalidCertificate(_) => Refusal::InvalidCertificate,
        Error::AlertReceived(AlertDescription::CertificateRequired) => Refusal::NoCertificate,
        Error::AlertReceived(
            AlertDescription::BadCertificate
            | AlertDescription::UnknownCA
            | AlertDescription::CertificateExpired
            | AlertDescription::CertificateUnknown
            | AlertDescription::UnsupportedCertificate,
        ) => Refusal::InvalidCertificate,
        _ => Refusal::Handshake,
    }
}

async fn handshake<IO>(io: IO) -> Result<http1::SendRequest<Full<Bytes>>, TransportError>
where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (sender, connection) = http1::handshake(TokioIo::new(io)).await?;
    tokio::spawn(async move {
        // The connection ends with the sender or when the node closes it.
        let _ = connection.await;
    });
    Ok(sender)
}

/// An open connection to another node's internal listener, for one request at
/// a time. Drop it after an error, or if a request is given up.
pub(crate) struct Channel {
    sender: http1::SendRequest<Full<Bytes>>,
    authority: String,
    /// The TLS settings, and the certificates the connection was opened with.
    material: Option<(Arc<InternalTls>, Arc<Material>)>,
}

impl std::fmt::Debug for Channel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Channel")
            .field("authority", &self.authority)
            .finish_non_exhaustive()
    }
}

impl Channel {
    /// Whether this node's certificates are still those the connection was
    /// opened with: TLS never checks them again on an open connection.
    pub(crate) fn is_current(&self) -> bool {
        self.material
            .as_ref()
            .is_none_or(|(tls, material)| Arc::ptr_eq(&tls.current(), material))
    }

    /// Sends one request with `body`; the rest as [`InternalClient::send`].
    ///
    /// # Errors
    ///
    /// The [`TransportError`] of a broken connection, an invalid answer, or a
    /// body over its limit.
    pub(crate) async fn send(
        &mut self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: Bytes,
        limit: usize,
    ) -> Result<(StatusCode, Bytes), TransportError> {
        self.sender.ready().await?;
        let mut request = hyper::Request::builder()
            .method(method)
            .uri(path)
            .header(hyper::header::HOST, &self.authority);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = self
            .sender
            .send_request(request.body(Full::new(body))?)
            .await?;
        let status = response.status();
        let limit = if status.is_success() {
            limit
        } else {
            MAX_ERROR_BODY
        };
        let body = Limited::new(response.into_body(), limit).collect().await?;
        Ok((status, body.to_bytes()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A mutual client of n2 whose control plane fails its next read of the
    /// registrations, and then answers n1's registration at
    /// `https://127.0.0.1:1` through the trait's default (no creation
    /// revisions).
    async fn failing_mutual_client() -> InternalClient {
        use crate::internal::tls::test_certs::files;
        let telemetry = ClusterTelemetry::new();
        let tls = InternalTls::load(files("ca", "n2"), "n2.knotrel.test", telemetry.clone());
        let plane = knotrel_cluster::MemoryControlPlane::new();
        let inner = plane.connect();
        let lease = inner
            .grant_lease(knotrel_cluster::LeaseTtl::from_secs(60).unwrap())
            .await
            .unwrap()
            .lease;
        inner
            .register_node(knotrel_cluster::NodeRegistration {
                node: node("n1"),
                lease,
                client_url: "https://n1.example:8080".into(),
                internal_url: "https://127.0.0.1:1".into(),
                advertised: String::new(),
            })
            .await
            .unwrap();
        let script = crate::scripted_plane::ScriptedPlane::new(inner);
        let down = knotrel_cluster::ControlPlaneError::Unavailable("down".into());
        script.fail("nodes", down, 1);
        let plane: Arc<dyn knotrel_cluster::ControlPlane> = Arc::new(script);
        InternalClient::new(Some(Arc::new(tls.unwrap())), Some(plane), telemetry)
    }

    #[tokio::test]
    async fn a_mutual_client_reports_what_stops_it_before_the_handshake() {
        let client = failing_mutual_client().await;
        assert!(format!("{client:?}").contains("mutual: true"), "{client:?}");
        let peer = client.peer(&node("n1"), "https://127.0.0.1:1").unwrap();
        // The registrations cannot be read.
        let error = client.send(&peer, "GET", "/", &[], 1024).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("cannot read the node registrations"),
            "{error}"
        );
        // Nothing listens at the address.
        assert!(client.send(&peer, "GET", "/", &[], 1024).await.is_err());
        // A host that is no name.
        let unnamed = Peer {
            node: node("n1"),
            authority: "not a host:1".into(),
            host: "not a host".into(),
            port: 1,
        };
        let error = client
            .send(&unnamed, "GET", "/", &[], 1024)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("is not a DNS name"), "{error}");
    }

    fn node(id: &str) -> ClusterNodeId {
        ClusterNodeId::new(id).unwrap()
    }

    #[test]
    fn a_plain_client_takes_only_http_origins() {
        let client = InternalClient::plain();
        let n1 = node("n1");
        let peer = client.peer(&n1, "http://10.0.0.1:7000/").unwrap();
        assert_eq!(peer.authority(), "10.0.0.1:7000");
        assert_eq!(peer.port, 7000);
        let peer = client.peer(&n1, "http://[fd00::1]:7000").unwrap();
        assert_eq!(
            (peer.authority(), peer.host.as_str()),
            ("[fd00::1]:7000", "fd00::1")
        );
        for url in [
            "http://",
            "http://n1.example:7000/path",
            "n1.example:7000",
            "http://n1",
        ] {
            let error = client.peer(&n1, url).unwrap_err();
            assert!(
                error.contains("not an http:// or https:// origin"),
                "{url}: {error}"
            );
        }
        let error = client.peer(&n1, "https://n1.example:7000").unwrap_err();
        assert!(
            error.contains("KNOTREL_CLUSTER_INTERNAL_TLS=off"),
            "{error}"
        );
        assert_eq!(
            client
                .telemetry
                .internal_tls_refusals(TlsSide::Client, Refusal::MixedSettings),
            1
        );
    }

    #[test]
    fn a_mutual_client_never_takes_a_plain_url() {
        let tls = InternalTls::load(
            crate::internal::tls::test_certs::files("ca", "n1"),
            "n1.knotrel.test",
            ClusterTelemetry::new(),
        )
        .unwrap();
        let plane: Arc<dyn ControlPlane> =
            Arc::new(knotrel_cluster::MemoryControlPlane::new().connect());
        let client = InternalClient::new(Some(Arc::new(tls)), Some(plane), ClusterTelemetry::new());
        assert!(client.is_mutual());
        let n2 = node("n2");
        let peer = client.peer(&n2, "https://n2.knotrel.test").unwrap();
        assert_eq!(peer.port, 443);
        let error = client.peer(&n2, "http://n2.knotrel.test:7000").unwrap_err();
        assert!(
            error.contains("never uses the plain internal URL"),
            "{error}"
        );
    }

    #[test]
    fn handshake_errors_are_classified() {
        use rustls::{AlertDescription, CertificateError, Error};
        let io = |error: Error| std::io::Error::new(std::io::ErrorKind::InvalidData, error);
        let cases = [
            (
                Error::NoCertificatesPresented,
                TlsSide::Listener,
                Refusal::NoCertificate,
            ),
            (
                Error::InvalidCertificate(CertificateError::NotValidForName),
                TlsSide::Client,
                Refusal::WrongHost,
            ),
            (
                Error::InvalidCertificate(CertificateError::Expired),
                TlsSide::Listener,
                Refusal::InvalidCertificate,
            ),
            (
                Error::AlertReceived(AlertDescription::CertificateRequired),
                TlsSide::Client,
                Refusal::NoCertificate,
            ),
            (
                Error::AlertReceived(AlertDescription::UnknownCA),
                TlsSide::Client,
                Refusal::InvalidCertificate,
            ),
            (
                Error::AlertReceived(AlertDescription::ProtocolVersion),
                TlsSide::Client,
                Refusal::Handshake,
            ),
        ];
        for (error, side, expected) in cases {
            assert_eq!(classify(&io(error), side), expected);
        }
        let reset = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        assert_eq!(classify(&reset, TlsSide::Listener), Refusal::Handshake);
    }
}
