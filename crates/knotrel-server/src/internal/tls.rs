//! The TLS material of internal mutual TLS ([ADR 0034]): the internal CA
//! bundle, this node's certificate chain and key, and the rustls
//! configurations built from them, reloaded from their files.
//!
//! # Policy (ADR 0034 decision 5)
//!
//! - TLS 1.3 only, on the listener and on the client;
//! - the cipher suites and key exchange groups of rustls's `ring` provider
//!   (AES-128-GCM, AES-256-GCM, ChaCha20-Poly1305; X25519, P-256, P-384);
//! - certificate keys ECDSA P-256 or P-384, Ed25519, or RSA of at least
//!   2048 bits (what `ring` signs with and `rustls-webpki` verifies);
//! - no early data, session resumption on (rustls's in-memory caches),
//!   ALPN `http/1.1`.
//!
//! # This node's certificate (ADR 0033 decision 2)
//!
//! A certificate that loads must chain to the internal CA, allow both
//! `serverAuth` and `clientAuth`, be valid for the host of this node's
//! internal advertise URL, carry no wildcard name, and match the key.
//! Otherwise startup fails, or a reload keeps the previous material.
//!
//! # Reload (ADR 0033 decision 4, Q9)
//!
//! The three files are read again every [`RELOAD_EVERY`]. Material that
//! changed and loads applies to new connections and to the per-request
//! identity checks; material that does not load keeps the previous one,
//! logs a warning and counts as a failed reload. Unchanged files change
//! nothing, so the session caches survive.
//!
//! [ADR 0034]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0034-internal-listener-mutual-tls.md

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::ServerCertVerifier;
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::WebPkiClientVerifier;
use rustls::server::danger::ClientCertVerifier;
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use rustls::{ClientConfig, RootCertStore, ServerConfig};

use crate::cluster::telemetry::ClusterTelemetry;

/// How often the files are read again (ADR 0033 decision 4, Q9).
pub(crate) const RELOAD_EVERY: Duration = Duration::from_secs(30);

/// The ALPN protocol both ends offer.
pub(crate) const ALPN: &[u8] = b"http/1.1";

/// The paths of the material (`KNOTREL_CLUSTER_INTERNAL_CA_FILE`,
/// `_CERT_FILE`, `_KEY_FILE`), all PEM.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TlsFiles {
    pub(crate) ca: PathBuf,
    pub(crate) cert: PathBuf,
    pub(crate) key: PathBuf,
}

/// One loaded generation of the material.
pub(crate) struct Material {
    /// The listener's configuration: TLS 1.3, a client certificate
    /// required and verified against the internal CA.
    pub(crate) server: Arc<ServerConfig>,
    /// The client's configuration: TLS 1.3, the server certificate
    /// verified against the internal CA and the peer's host, this node's
    /// certificate presented.
    pub(crate) client: Arc<ClientConfig>,
    /// Verifies a client chain again on every request, so a certificate
    /// that expired, or whose CA left the bundle, stops working without
    /// waiting for its connection to close.
    pub(crate) client_verifier: Arc<dyn ClientCertVerifier>,
}

impl std::fmt::Debug for Material {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Material").finish_non_exhaustive()
    }
}

/// The crypto provider: `ring`, like the etcd client, because `aws-lc-rs`
/// needs CMake and a C toolchain in every build. `ring` has no
/// post-quantum key exchange, which is why rustls marks it deprecated;
/// ADR 0034 decision 5 says so.
pub(crate) fn provider() -> Arc<CryptoProvider> {
    #[expect(deprecated, reason = "ring keeps the build free of CMake; see above")]
    let provider = rustls::crypto::ring::default_provider();
    Arc::new(provider)
}

/// The contents of the `what` at `path`.
pub(crate) fn read(what: &str, path: &Path) -> Result<Vec<u8>, String> {
    std::fs::read(path)
        .map_err(|error| format!("cannot read the {what} {}: {error}", path.display()))
}

/// The host of `url`, an `http://` or `https://` origin, without the
/// brackets of an IPv6 address; `None` if it is not such an origin.
pub(crate) fn url_host(url: &str) -> Option<&str> {
    let authority = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))?
        .trim_end_matches('/');
    if authority.is_empty() || authority.contains(['/', '@', '?', '#']) {
        return None;
    }
    let host = match authority.strip_prefix('[') {
        Some(bracketed) => bracketed.split_once(']')?.0,
        None => authority
            .rsplit_once(':')
            .map_or(authority, |(host, _)| host),
    };
    (!host.is_empty()).then_some(host)
}

/// The TLS server name of `host`: a DNS name or an IP address.
pub(crate) fn server_name(host: &str) -> Option<ServerName<'static>> {
    ServerName::try_from(host.to_owned()).ok()
}

/// The refusal of the `what` at `path`.
fn invalid(what: &str, path: &Path, detail: &dyn std::fmt::Display) -> String {
    format!("invalid {what} {}: {detail}", path.display())
}

/// The certificate chain and key of a listener from the PEM contents of
/// their files; `kind` names the files in errors.
///
/// # Errors
///
/// A file without a usable certificate or key, or a key that does not match
/// the certificate.
pub(crate) fn own_certificate(
    kind: &str,
    (cert, chain_pem): (&Path, &[u8]),
    (key, key_pem): (&Path, &[u8]),
) -> Result<(Vec<CertificateDer<'static>>, CertifiedKey), String> {
    let cert_file = format!("{kind} certificate file");
    let key_file = format!("{kind} key file");
    let chain = CertificateDer::pem_slice_iter(chain_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| invalid(&cert_file, cert, &error))?;
    if chain.is_empty() {
        return Err(invalid(&cert_file, cert, &"no certificate"));
    }
    let private =
        PrivateKeyDer::from_pem_slice(key_pem).map_err(|error| invalid(&key_file, key, &error))?;
    // `from_der` also refuses a key that does not match the certificate.
    let certified =
        CertifiedKey::from_der(chain.clone(), private, &provider()).map_err(|error| {
            invalid(
                &key_file,
                key,
                &format!(
                    "{error} (keys are ECDSA P-256 or P-384, Ed25519, or RSA of at least 2048 \
                     bits, and must match the certificate)"
                ),
            )
        })?;
    Ok((chain, certified))
}

/// The PEM files' contents, compared between reloads.
type Contents = [Vec<u8>; 3];

/// Reads the three files.
fn contents(files: &TlsFiles) -> Result<Contents, String> {
    Ok([
        read("internal CA file", &files.ca)?,
        read("internal certificate file", &files.cert)?,
        read("internal key file", &files.key)?,
    ])
}

/// Builds and checks the material from `contents` for a node whose internal
/// advertise URL has host `own_host`.
fn build(files: &TlsFiles, contents: &Contents, own_host: &str) -> Result<Material, String> {
    let [ca, chain_pem, key_pem] = contents;
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(ca) {
        let cert = cert.map_err(|error| invalid("internal CA file", &files.ca, &error))?;
        roots
            .add(cert)
            .map_err(|error| invalid("internal CA file", &files.ca, &error))?;
    }
    if roots.is_empty() {
        return Err(invalid("internal CA file", &files.ca, &"no certificate"));
    }
    let (chain, certified) =
        own_certificate("internal", (&files.cert, chain_pem), (&files.key, key_pem))?;
    let provider = provider();
    let roots = Arc::new(roots);
    // Building a verifier fails only without roots, refused above.
    let client_verifier =
        WebPkiClientVerifier::builder_with_provider(Arc::clone(&roots), Arc::clone(&provider))
            .build()
            .expect("the internal CA file has a certificate");
    let server_verifier =
        WebPkiServerVerifier::builder_with_provider(Arc::clone(&roots), Arc::clone(&provider))
            .build()
            .expect("the internal CA file has a certificate");
    check_own(
        &chain[0],
        &chain[1..],
        own_host,
        server_verifier.as_ref(),
        client_verifier.as_ref(),
    )
    .map_err(|detail| invalid("internal certificate file", &files.cert, &detail))?;
    // The same certificate and key serve the listener and the client.
    let own = Arc::new(SingleCertAndKey::from(certified));
    let versions = [&rustls::version::TLS13];
    let mut server = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&versions)
        .expect("the ring provider has TLS 1.3 suites")
        .with_client_cert_verifier(Arc::clone(&client_verifier))
        .with_cert_resolver(Arc::clone(&own) as Arc<dyn rustls::server::ResolvesServerCert>);
    server.alpn_protocols = vec![ALPN.to_vec()];
    let mut client = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&versions)
        .expect("the ring provider has TLS 1.3 suites")
        .with_webpki_verifier(server_verifier)
        .with_client_cert_resolver(own);
    client.alpn_protocols = vec![ALPN.to_vec()];
    Ok(Material {
        server: Arc::new(server),
        client: Arc::new(client),
        client_verifier,
    })
}

/// Checks this node's certificate (ADR 0033 decision 2): it chains to the
/// internal CA for both server and client use, is valid for `own_host`,
/// and has no wildcard name.
fn check_own(
    end_entity: &CertificateDer<'_>,
    intermediates: &[CertificateDer<'_>],
    own_host: &str,
    server_verifier: &dyn ServerCertVerifier,
    client_verifier: &dyn ClientCertVerifier,
) -> Result<(), String> {
    let name = server_name(own_host).ok_or_else(|| {
        format!("the internal advertise URL's host {own_host:?} is not a DNS name or IP address")
    })?;
    let now = UnixTime::now();
    server_verifier
        .verify_server_cert(end_entity, intermediates, &name, &[], now)
        .map_err(|error| {
            format!(
                "not usable as this node's server certificate for {own_host} \
                 (it must chain to the internal CA, allow serverAuth and name the host of \
                 the internal advertise URL): {error}"
            )
        })?;
    client_verifier
        .verify_client_cert(end_entity, intermediates, now)
        .map_err(|error| {
            format!(
                "not usable as this node's client certificate (it must allow clientAuth): {error}"
            )
        })?;
    let names = super::der::dns_names(end_entity).map_err(|_| "its names cannot be read")?;
    if let Some(wildcard) = names.iter().find(|name| name.contains('*')) {
        return Err(format!(
            "it has the wildcard name {wildcard}: a node certificate names only its own host"
        ));
    }
    Ok(())
}

/// What a reload did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Reload {
    /// The files did not change.
    Unchanged,
    /// New material applies to new connections.
    Applied,
    /// The new material does not load; the previous one stays.
    Failed(String),
}

/// The node's internal TLS material, reloaded from its files.
pub(crate) struct InternalTls {
    files: TlsFiles,
    own_host: String,
    current: RwLock<(Arc<Material>, Contents)>,
    telemetry: ClusterTelemetry,
}

impl std::fmt::Debug for InternalTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InternalTls")
            .field("files", &self.files)
            .field("own_host", &self.own_host)
            .finish_non_exhaustive()
    }
}

impl InternalTls {
    /// Loads the material of `files` for a node whose internal advertise
    /// URL has host `own_host`; reloads count in `telemetry`.
    ///
    /// # Errors
    ///
    /// Why the material cannot be used: a file that cannot be read or
    /// parsed, a key that does not match, or a certificate that fails ADR
    /// 0033 decision 2.
    pub(crate) fn load(
        files: TlsFiles,
        own_host: &str,
        telemetry: ClusterTelemetry,
    ) -> Result<Self, String> {
        let contents = contents(&files)?;
        let material = build(&files, &contents, own_host)?;
        Ok(Self {
            files,
            own_host: own_host.to_owned(),
            current: RwLock::new((Arc::new(material), contents)),
            telemetry,
        })
    }

    /// The material in use.
    pub(crate) fn current(&self) -> Arc<Material> {
        Arc::clone(&self.current.read().0)
    }

    /// The cluster metrics refusals count in.
    pub(crate) fn telemetry(&self) -> &ClusterTelemetry {
        &self.telemetry
    }

    /// Reads the files again and applies material that changed and loads.
    pub(crate) fn reload(&self) -> Reload {
        let outcome = match contents(&self.files) {
            Ok(contents) if contents == self.current.read().1 => return Reload::Unchanged,
            Ok(contents) => match build(&self.files, &contents, &self.own_host) {
                Ok(material) => {
                    *self.current.write() = (Arc::new(material), contents);
                    Reload::Applied
                }
                Err(error) => Reload::Failed(error),
            },
            Err(error) => Reload::Failed(error),
        };
        if let Reload::Failed(error) = &outcome {
            tracing::warn!(%error, "the internal TLS material cannot be reloaded; the previous one stays");
        } else {
            tracing::info!("new internal TLS material applies to new connections");
        }
        self.telemetry
            .internal_tls_reload(outcome == Reload::Applied);
        outcome
    }

    /// Reloads every [`RELOAD_EVERY`] on `handle` while `tls` lives.
    pub(crate) fn reload_every(tls: &Arc<Self>, handle: &tokio::runtime::Handle) {
        Self::reload_each(tls, handle, RELOAD_EVERY);
    }

    /// Reloads every `period` on `handle` while `tls` lives.
    fn reload_each(tls: &Arc<Self>, handle: &tokio::runtime::Handle, period: Duration) {
        let weak = Arc::downgrade(tls);
        handle.spawn(async move {
            loop {
                tokio::time::sleep(period).await;
                let Some(tls) = weak.upgrade() else { return };
                // Reading files blocks: off the runtime's threads.
                let _ = tokio::task::spawn_blocking(move || tls.reload()).await;
            }
        });
    }
}

/// The test certificates of `tests/fixtures/internal-tls`
/// (`scripts/generate-internal-tls-fixtures.sh`).
#[cfg(test)]
pub(crate) mod test_certs {
    use super::*;

    /// The fixture directory.
    pub(crate) fn dir() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/internal-tls")
    }

    /// The path of fixture `name`.pem.
    pub(crate) fn pem(name: &str) -> PathBuf {
        dir().join(format!("{name}.pem"))
    }

    /// The DER of the first certificate of fixture `name`.
    pub(crate) fn der(name: &str) -> CertificateDer<'static> {
        CertificateDer::from_pem_file(pem(name)).unwrap()
    }

    /// The files of certificate `cert` with its key, under CA `ca`.
    pub(crate) fn files(ca: &str, cert: &str) -> TlsFiles {
        TlsFiles {
            ca: pem(ca),
            cert: pem(cert),
            key: pem(&format!("{cert}-key")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_certs::{files, pem};
    use super::*;

    fn load(ca: &str, cert: &str, host: &str) -> Result<InternalTls, String> {
        InternalTls::load(files(ca, cert), host, ClusterTelemetry::new())
    }

    #[test]
    fn hosts_come_from_origins() {
        assert_eq!(
            url_host("https://n1.knotrel.test:7443"),
            Some("n1.knotrel.test")
        );
        assert_eq!(url_host("http://10.0.0.1:7000/"), Some("10.0.0.1"));
        assert_eq!(url_host("https://[fd00::1]:7443"), Some("fd00::1"));
        assert_eq!(url_host("https://n1.knotrel.test"), Some("n1.knotrel.test"));
        for url in [
            "n1:7000",
            "https://",
            "https://n1/x",
            "https://u@n1:1",
            "https://[::1",
        ] {
            assert_eq!(url_host(url), None, "{url}");
        }
    }

    #[test]
    fn a_node_certificate_for_its_own_host_loads() {
        load("ca", "n1", "n1.knotrel.test").unwrap();
        // Several names, all the node's own.
        load("ca", "n1-alt", "n1.knotrel.test").unwrap();
        load("ca", "n1-alt", "n1-alt.knotrel.test").unwrap();
        // A bundle with an old and a new CA.
        load("ca-bundle", "n1-ca2", "n1.knotrel.test").unwrap();
        load("ca", "ip", "127.0.0.1").unwrap();
    }

    #[test]
    fn startup_refuses_a_certificate_that_breaks_the_issuance_rules() {
        let refused = [
            (
                "ca",
                "n1",
                "n2.knotrel.test",
                "server certificate for n2.knotrel.test",
            ),
            ("ca", "wildcard", "n1.knotrel.test", "wildcard"),
            (
                "ca",
                "wildcard-extra",
                "n1.knotrel.test",
                "wildcard name *.other.test",
            ),
            ("ca", "wildcard-label", "n1.test", "server certificate"),
            ("ca", "cn-only", "n1.knotrel.test", "server certificate"),
            ("ca", "n1-expired", "n1.knotrel.test", "server certificate"),
            ("ca", "n1-server-only", "n1.knotrel.test", "clientAuth"),
            (
                "ca",
                "n1-untrusted",
                "n1.knotrel.test",
                "chain to the internal CA",
            ),
            (
                "ca",
                "n1-ca2",
                "n1.knotrel.test",
                "chain to the internal CA",
            ),
            ("ca", "n1-rsa1024", "n1.knotrel.test", "at least 2048 bits"),
            ("ca", "n1", "not a host", "not a DNS name"),
        ];
        for (ca, cert, host, expected) in refused {
            let error = load(ca, cert, host).unwrap_err();
            assert!(error.contains(expected), "{cert} as {host}: {error}");
        }
        // A key that is not the certificate's.
        let mismatched = TlsFiles {
            key: pem("n2-key"),
            ..files("ca", "n1")
        };
        let error =
            InternalTls::load(mismatched, "n1.knotrel.test", ClusterTelemetry::new()).unwrap_err();
        assert!(error.contains("internal key file"), "{error}");
        // Missing and empty files.
        let missing = TlsFiles {
            ca: pem("absent"),
            ..files("ca", "n1")
        };
        let error =
            InternalTls::load(missing, "n1.knotrel.test", ClusterTelemetry::new()).unwrap_err();
        assert!(
            error.contains("cannot read the internal CA file"),
            "{error}"
        );
        let empty = TlsFiles {
            ca: pem("n1-key"),
            ..files("ca", "n1")
        };
        let error =
            InternalTls::load(empty, "n1.knotrel.test", ClusterTelemetry::new()).unwrap_err();
        assert!(error.contains("no certificate"), "{error}");
        // Files that are not what they should be.
        let dir = crate::migration::test_support::TempDir::new("internal-tls-garbage");
        std::fs::create_dir_all(&dir.0).unwrap();
        let write = |name: &str, text: &str| {
            let path = dir.0.join(name);
            std::fs::write(&path, text).unwrap();
            path
        };
        let bad_base64 = write(
            "bad-base64.pem",
            "-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n",
        );
        let not_a_cert = write(
            "not-a-cert.pem",
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        );
        let nothing = write("nothing.pem", "no PEM here\n");
        let cases = [
            (
                TlsFiles {
                    ca: bad_base64.clone(),
                    ..files("ca", "n1")
                },
                "internal CA file",
            ),
            (
                TlsFiles {
                    ca: not_a_cert,
                    ..files("ca", "n1")
                },
                "internal CA file",
            ),
            (
                TlsFiles {
                    cert: bad_base64,
                    ..files("ca", "n1")
                },
                "internal certificate file",
            ),
            (
                TlsFiles {
                    cert: nothing.clone(),
                    ..files("ca", "n1")
                },
                "no certificate",
            ),
            (
                TlsFiles {
                    key: nothing,
                    ..files("ca", "n1")
                },
                "internal key file",
            ),
        ];
        for (files, expected) in cases {
            let error =
                InternalTls::load(files, "n1.knotrel.test", ClusterTelemetry::new()).unwrap_err();
            assert!(error.contains(expected), "{expected}: {error}");
        }
    }

    #[test]
    fn material_debug_output_shows_no_key() {
        let tls = load("ca", "n1", "n1.knotrel.test").unwrap();
        let shown = format!("{tls:?} {:?}", tls.current());
        assert!(shown.contains("n1.knotrel.test"), "{shown}");
        assert!(shown.contains("Material"), "{shown}");
        assert!(!shown.contains("PRIVATE"), "{shown}");
    }

    #[tokio::test]
    async fn reloads_run_on_their_period_while_the_material_lives() {
        let dir = crate::migration::test_support::TempDir::new("internal-tls-period");
        std::fs::create_dir_all(&dir.0).unwrap();
        let copy = |from: &str, to: &str| std::fs::copy(pem(from), dir.0.join(to)).unwrap();
        copy("ca", "ca.pem");
        copy("n1", "cert.pem");
        copy("n1-key", "key.pem");
        let files = TlsFiles {
            ca: dir.0.join("ca.pem"),
            cert: dir.0.join("cert.pem"),
            key: dir.0.join("key.pem"),
        };
        let telemetry = ClusterTelemetry::new();
        let tls = Arc::new(InternalTls::load(files, "n1.knotrel.test", telemetry.clone()).unwrap());
        InternalTls::reload_each(
            &tls,
            &tokio::runtime::Handle::current(),
            Duration::from_millis(10),
        );
        copy("n1-rotated", "cert.pem");
        copy("n1-rotated-key", "key.pem");
        crate::migration::test_support::eventually(async || {
            telemetry.internal_tls_reloads().0 == 1
        })
        .await;
        // Once the material is gone, the task ends.
        drop(tls);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    #[test]
    fn a_reload_applies_what_loads_and_keeps_the_rest() {
        let dir = crate::migration::test_support::TempDir::new("internal-tls-reload");
        std::fs::create_dir_all(&dir.0).unwrap();
        let copy = |from: &str, to: &str| std::fs::copy(pem(from), dir.0.join(to)).unwrap();
        copy("ca", "ca.pem");
        copy("n1", "cert.pem");
        copy("n1-key", "key.pem");
        let files = TlsFiles {
            ca: dir.0.join("ca.pem"),
            cert: dir.0.join("cert.pem"),
            key: dir.0.join("key.pem"),
        };
        let telemetry = ClusterTelemetry::new();
        let tls = InternalTls::load(files, "n1.knotrel.test", telemetry.clone()).unwrap();
        let first = tls.current();
        assert_eq!(tls.reload(), Reload::Unchanged);
        assert!(Arc::ptr_eq(&first, &tls.current()));
        // Half a rotation (a new certificate, the old key) does not load.
        copy("n1-rotated", "cert.pem");
        assert!(matches!(tls.reload(), Reload::Failed(_)));
        assert!(Arc::ptr_eq(&first, &tls.current()));
        copy("n1-rotated-key", "key.pem");
        assert_eq!(tls.reload(), Reload::Applied);
        assert!(!Arc::ptr_eq(&first, &tls.current()));
        // A certificate for another host is refused, as at startup.
        copy("n2", "cert.pem");
        copy("n2-key", "key.pem");
        assert!(matches!(tls.reload(), Reload::Failed(error) if error.contains("n1.knotrel.test")));
        std::fs::remove_file(dir.0.join("ca.pem")).unwrap();
        assert!(matches!(tls.reload(), Reload::Failed(error) if error.contains("cannot read")));
        assert_eq!(telemetry.internal_tls_reloads(), (1, 3));
    }
}
