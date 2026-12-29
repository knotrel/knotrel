//! TLS on the client listener (`KNOTREL_TLS=server`, experimental, new in
//! 1.9, [ADR 0036]).
//!
//! - TLS 1.2 and 1.3 with rustls's `ring` suites, all ECDHE with AES-GCM or
//!   ChaCha20-Poly1305; no early data; ALPN `http/1.1`.
//! - No plain listener beside it: a plain request fails the handshake.
//! - Clients are asked for a certificate only with
//!   `KNOTREL_AUTH=client-certificate` ([`crate::client_certificates`]).
//!   Otherwise the connection says nothing about who they are. Gateway
//!   identity headers are refused in both cases.
//! - The certificate chain and key are read again every
//!   [`RELOAD_EVERY`]. Files that changed and load apply to new connections;
//!   files that do not load keep the previous ones.
//!
//! [ADR 0036]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0036-client-listener-tls.md

use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::Duration;

use parking_lot::RwLock;
use prometheus_client::metrics::{counter::Counter, family::Family};
use prometheus_client::registry::Registry;
use rustls::ServerConfig;
use rustls::server::danger::ClientCertVerifier;
use rustls::sign::SingleCertAndKey;
use tokio::net::TcpStream;
use tokio_rustls::{TlsAcceptor, server::TlsStream};

use crate::internal::tls::{ALPN, RELOAD_EVERY, Reload, own_certificate, provider, read};

/// The PEM files' contents (certificate chain, key), compared between
/// reloads.
type Contents = [Vec<u8>; 2];

/// The client listener's TLS material, reloaded from its files, and the
/// counters of what happened to it.
pub(crate) struct ListenerTls {
    cert: PathBuf,
    key: PathBuf,
    /// Verifies client certificates, if clients need one.
    clients: Option<Arc<dyn ClientCertVerifier>>,
    current: RwLock<(Arc<ServerConfig>, Contents)>,
    reloads: Family<[(&'static str, &'static str); 1], Counter>,
    handshake_failures: Counter,
}

// `ServerConfig` holds this and is unwind safe in the stable API. The lock
// guards one value that is only ever replaced whole, and the rest is atomic
// counters, so a panic leaves nothing half changed.
impl std::panic::UnwindSafe for ListenerTls {}
impl std::panic::RefUnwindSafe for ListenerTls {}

impl std::fmt::Debug for ListenerTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ListenerTls")
            .field("cert", &self.cert)
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

fn contents(cert: &Path, key: &Path) -> Result<Contents, String> {
    Ok([
        read("TLS certificate file", cert)?,
        read("TLS key file", key)?,
    ])
}

/// Clients must present a certificate that `clients` accepts, if there is one.
fn build(
    cert: &Path,
    key: &Path,
    contents: &Contents,
    clients: Option<&Arc<dyn ClientCertVerifier>>,
) -> Result<Arc<ServerConfig>, String> {
    let provider = provider();
    let (_, certified) = own_certificate("TLS", (cert, &contents[0]), (key, &contents[1]))?;
    let server = ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
        .expect("the ring provider has TLS 1.2 and 1.3 suites");
    let mut server = match clients {
        Some(clients) => server.with_client_cert_verifier(Arc::clone(clients)),
        None => server.with_no_client_auth(),
    }
    .with_cert_resolver(Arc::new(SingleCertAndKey::from(certified)));
    server.alpn_protocols = vec![ALPN.to_vec()];
    Ok(Arc::new(server))
}

impl ListenerTls {
    /// Loads the certificate chain `cert` and its key `key`, both PEM. With
    /// `clients`, every client needs a certificate it accepts.
    ///
    /// # Errors
    ///
    /// Why they cannot be used: a file that cannot be read or parsed, or a
    /// key that does not match the certificate.
    pub(crate) fn load(
        cert: PathBuf,
        key: PathBuf,
        clients: Option<Arc<dyn ClientCertVerifier>>,
    ) -> Result<Self, String> {
        let contents = contents(&cert, &key)?;
        let config = build(&cert, &key, &contents, clients.as_ref())?;
        let reloads = Family::<[(&'static str, &'static str); 1], Counter>::default();
        for result in ["success", "failure"] {
            let _ = reloads.get_or_create(&[("result", result)]);
        }
        Ok(Self {
            cert,
            key,
            clients,
            current: RwLock::new((config, contents)),
            reloads,
            handshake_failures: Counter::default(),
        })
    }

    /// The same material for a listener whose clients `clients` verifies, or
    /// that asks for no certificate.
    pub(crate) fn for_clients(&self, clients: Option<Arc<dyn ClientCertVerifier>>) -> Self {
        let contents = self.current.read().1.clone();
        let config = build(&self.cert, &self.key, &contents, clients.as_ref())
            .expect("the same files loaded before");
        Self {
            cert: self.cert.clone(),
            key: self.key.clone(),
            clients,
            current: RwLock::new((config, contents)),
            reloads: self.reloads.clone(),
            handshake_failures: self.handshake_failures.clone(),
        }
    }

    /// Registers the counters in `registry`.
    pub(crate) fn register(&self, registry: &mut Registry) {
        registry.register(
            "knotrel_tls_reloads",
            "Reloads of the client listener's TLS files that found them changed, by result: success (the new files apply to new connections) or failure (the previous ones stay); only with KNOTREL_TLS=server",
            self.reloads.clone(),
        );
        registry.register(
            "knotrel_tls_handshake_failures",
            "Client connections closed because their TLS handshake failed or did not complete in time, plain HTTP included; only with KNOTREL_TLS=server",
            self.handshake_failures.clone(),
        );
    }

    /// Reads the files again and applies them if they changed and load.
    pub(crate) fn reload(&self) -> Reload {
        let loaded = match contents(&self.cert, &self.key) {
            Ok(contents) if contents == self.current.read().1 => return Reload::Unchanged,
            Ok(contents) => build(&self.cert, &self.key, &contents, self.clients.as_ref())
                .map(|config| (config, contents)),
            Err(error) => Err(error),
        };
        let (outcome, result) = match loaded {
            Ok(loaded) => {
                *self.current.write() = loaded;
                tracing::info!("the new TLS certificate applies to new client connections");
                (Reload::Applied, "success")
            }
            Err(error) => {
                tracing::warn!(%error, "the TLS certificate cannot be reloaded; the previous one stays");
                (Reload::Failed(error), "failure")
            }
        };
        self.reloads.get_or_create(&[("result", result)]).inc();
        outcome
    }

    /// Reloads every `period` while the material lives.
    pub(crate) async fn reload_every(tls: Weak<Self>, period: Duration) {
        loop {
            tokio::time::sleep(period).await;
            let Some(tls) = tls.upgrade() else { return };
            // Reading files blocks: off the runtime's threads.
            let _ = tokio::task::spawn_blocking(move || tls.reload()).await;
        }
    }

    /// Reloads every [`RELOAD_EVERY`] while the material lives.
    pub(crate) fn reload_regularly(tls: &Arc<Self>) -> impl Future<Output = ()> + Send + 'static {
        Self::reload_every(Arc::downgrade(tls), RELOAD_EVERY)
    }

    /// The TLS handshake with the client on `tcp`, within `limit`; `None`,
    /// counted and logged, if it fails.
    pub(crate) async fn accept(
        &self,
        tcp: TcpStream,
        limit: Duration,
    ) -> Option<TlsStream<TcpStream>> {
        // The handshake ends with small writes of the server, which Nagle's
        // algorithm would hold back until the client's delayed ACK.
        let _ = tcp.set_nodelay(true);
        let acceptor = TlsAcceptor::from(Arc::clone(&self.current.read().0));
        // Routine on an open port (scanners, plain HTTP): the metric counts
        // them, the detail stays at debug.
        match tokio::time::timeout(limit, acceptor.accept(tcp)).await {
            Ok(Ok(stream)) => return Some(stream),
            Ok(Err(error)) => tracing::debug!(%error, "client TLS handshake failed"),
            Err(_) => tracing::debug!("no client TLS handshake in time"),
        }
        self.handshake_failures.inc();
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::internal::tls::test_certs::pem;

    fn load(cert: &str, key: &str) -> Result<ListenerTls, String> {
        ListenerTls::load(pem(cert), pem(key), None)
    }

    #[test]
    fn a_certificate_loads_without_its_ca_or_name_being_known() {
        for name in ["n1", "wildcard", "n1-server-only", "n1-untrusted", "ip"] {
            let tls = load(name, &format!("{name}-key")).unwrap();
            let config = Arc::clone(&tls.current.read().0);
            assert_eq!(config.alpn_protocols, [b"http/1.1"], "{name}");
            assert_eq!(config.max_early_data_size, 0, "{name}");
        }
    }

    #[test]
    fn unusable_files_are_refused_by_name() {
        for (cert, key, what) in [
            ("absent", "n1-key", "cannot read the TLS certificate file"),
            ("n1", "absent", "cannot read the TLS key file"),
            ("n1-key", "n1-key", "invalid TLS certificate file"),
            ("n1", "n1", "invalid TLS key file"),
            ("n1", "n2-key", "invalid TLS key file"),
            ("n1-rsa1024", "n1-rsa1024-key", "invalid TLS key file"),
        ] {
            let error = load(cert, key).unwrap_err();
            assert!(error.contains(what), "{cert}/{key}: {error}");
        }
    }

    #[test]
    fn debug_output_shows_no_key() {
        let text = format!("{:?}", load("n1", "n1-key").unwrap());
        assert!(
            text.contains("n1-key.pem") && !text.contains("PRIVATE"),
            "{text}"
        );
    }

    #[tokio::test]
    async fn a_reload_applies_what_loads_and_keeps_the_rest() {
        let dir = std::env::temp_dir().join(format!("knotrel-listener-tls-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (cert, key) = (dir.join("cert.pem"), dir.join("key.pem"));
        let put = |name: &str| {
            std::fs::copy(pem(name), &cert).unwrap();
            std::fs::copy(pem(&format!("{name}-key")), &key).unwrap();
        };
        put("n1");
        let tls = Arc::new(ListenerTls::load(cert.clone(), key.clone(), None).unwrap());
        let count = |result| tls.reloads.get_or_create(&[("result", result)]).get();
        let first = Arc::clone(&tls.current.read().0);
        assert_eq!(tls.reload(), Reload::Unchanged);
        assert_eq!((count("success"), count("failure")), (0, 0));

        // Half a rotation: the certificate changed, the key did not yet.
        std::fs::copy(pem("n1-rotated"), &cert).unwrap();
        assert!(matches!(tls.reload(), Reload::Failed(_)));
        assert!(Arc::ptr_eq(&first, &tls.current.read().0));
        assert_eq!((count("success"), count("failure")), (0, 1));

        // The rest of it, found by the periodic reload.
        std::fs::copy(pem("n1-rotated-key"), &key).unwrap();
        let reloads = tokio::spawn(ListenerTls::reload_every(
            Arc::downgrade(&tls),
            Duration::from_millis(5),
        ));
        while Arc::ptr_eq(&first, &tls.current.read().0) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        drop(tls);
        reloads.await.unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
