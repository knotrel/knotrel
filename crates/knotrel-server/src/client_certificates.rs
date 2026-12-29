//! Identity from a client certificate (`KNOTREL_AUTH=client-certificate`,
//! experimental, new in 1.9, [ADR 0055]).
//!
//! Two files, each read again every [`READ_EVERY`] and applied on its own:
//!
//! - the client CAs, which decide who completes a TLS handshake;
//! - the map, which says who a certificate is and which keys are revoked.
//!
//! The handshake is not the only check: every request is checked against the
//! files as they are now ([`ClientCertificates::identify`]), so a change
//! reaches connections that are already open.
//!
//! [ADR 0055]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0055-client-certificate-identity.md

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::{Mutex, RwLock};
use prometheus_client::metrics::{counter::Counter, family::Family};
use prometheus_client::registry::Registry;
use rustls::client::danger::HandshakeSignatureValid;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::{ParsedCertificate, WebPkiClientVerifier};
use rustls::{DigitallySignedStruct, DistinguishedName, RootCertStore, SignatureScheme};
use serde::Deserialize;

use crate::ConfigError;
use crate::auth::{Action, Principal, TenantId, Unauthenticated};
use crate::internal::der::{AlternativeName, alternative_names};
use crate::internal::tls::{provider, read};

/// How often the files are read. A change must apply within 30 seconds, so
/// this leaves room for a slow read.
const READ_EVERY: Duration = Duration::from_secs(10);

/// The longest accepted URI, the limit of a SPIFFE ID.
const MAX_URI_BYTES: usize = 2048;

/// The SHA-256 of a certificate's DER `SubjectPublicKeyInfo`.
type KeyFingerprint = [u8; 32];

/// The client CAs and the certificate map of
/// [`Authentication::client_certificate`](crate::auth::Authentication::client_certificate)
/// (experimental, new in 1.9, [ADR 0055]).
///
/// [`crate::serve()`] reads both files again every 10 seconds. A file that
/// changed and loads applies to every later request, on open connections
/// too; one that does not load keeps its previous content.
///
/// [ADR 0055]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0055-client-certificate-identity.md
#[derive(Clone)]
pub struct ClientCertificates(Arc<Inner>);

struct Inner {
    ca_file: PathBuf,
    map_file: PathBuf,
    /// Whether the role `cluster-admin` exists.
    cluster: bool,
    cas: RwLock<Arc<ClientCas>>,
    map: RwLock<Arc<CertificateMap>>,
    reloads: Family<[(&'static str, &'static str); 2], Counter>,
}

// The locks guard values that are only ever replaced whole, and the rest is
// atomic counters, so a panic leaves nothing half changed.
impl std::panic::UnwindSafe for Inner {}
impl std::panic::RefUnwindSafe for Inner {}

impl std::fmt::Debug for ClientCertificates {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientCertificates")
            .field("ca_file", &self.0.ca_file)
            .field("map_file", &self.0.map_file)
            .finish_non_exhaustive()
    }
}

/// One content of the client CA file.
struct ClientCas {
    contents: Vec<u8>,
    verifier: Arc<dyn ClientCertVerifier>,
}

impl ClientCas {
    fn parse(path: &Path, contents: Vec<u8>) -> Result<Self, String> {
        let invalid = |detail: &dyn std::fmt::Display| {
            format!("invalid client CA file {}: {detail}", path.display())
        };
        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(&contents) {
            let cert = cert.map_err(|error| invalid(&error))?;
            roots.add(cert).map_err(|error| invalid(&error))?;
        }
        if roots.is_empty() {
            return Err(invalid(&"no certificate"));
        }
        let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider())
            .build()
            .map_err(|error| invalid(&error))?;
        Ok(Self { contents, verifier })
    }
}

/// One content of the map file.
struct CertificateMap {
    contents: Vec<u8>,
    identities: HashMap<AlternativeName, Principal>,
    revoked_keys: HashSet<KeyFingerprint>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MapFile {
    version: u64,
    identities: Vec<MapEntry>,
    #[serde(default)]
    revoked_keys: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MapEntry {
    #[serde(default, deserialize_with = "present")]
    uri: Option<String>,
    #[serde(default, deserialize_with = "present")]
    dns: Option<String>,
    subject: String,
    #[serde(default, deserialize_with = "present")]
    tenant: Option<String>,
    roles: Vec<String>,
}

/// An optional field that must be a string when it is there: `null` is no
/// other way to leave out a tenant.
fn present<'de, D: serde::Deserializer<'de>>(value: D) -> Result<Option<String>, D::Error> {
    String::deserialize(value).map(Some)
}

impl CertificateMap {
    fn parse(path: &Path, contents: Vec<u8>, cluster: bool) -> Result<Self, String> {
        let (identities, revoked_keys) = Self::entries(&contents, cluster)
            .map_err(|detail| format!("invalid certificate map {}: {detail}", path.display()))?;
        Ok(Self {
            contents,
            identities,
            revoked_keys,
        })
    }

    #[expect(clippy::type_complexity, reason = "the two halves of the map")]
    fn entries(
        contents: &[u8],
        cluster: bool,
    ) -> Result<(HashMap<AlternativeName, Principal>, HashSet<KeyFingerprint>), String> {
        let file: MapFile = serde_json::from_slice(contents).map_err(|error| error.to_string())?;
        if file.version != 1 {
            return Err(format!("version {} is not supported", file.version));
        }
        let mut identities = HashMap::with_capacity(file.identities.len());
        let mut subjects: HashMap<String, Principal> = HashMap::new();
        for (index, entry) in file.identities.into_iter().enumerate() {
            let at = |detail: String| format!("identities[{index}]: {detail}");
            let (name, principal) = entry.resolve(cluster).map_err(at)?;
            // Rate limits and audit know a client by its subject.
            let same = subjects
                .entry(principal.subject().to_owned())
                .or_insert_with(|| principal.clone());
            if *same != principal {
                return Err(at(
                    "its subject is listed before with another tenant or other roles".into(),
                ));
            }
            if identities.insert(name, principal).is_some() {
                return Err(at("its certificate name is listed twice".into()));
            }
        }
        // A key listed twice is harmless, and refusing the file would delay
        // the revocations in it.
        let revoked_keys = file
            .revoked_keys
            .iter()
            .enumerate()
            .map(|(index, text)| {
                fingerprint(text).ok_or_else(|| {
                    format!("revoked_keys[{index}]: not 64 lowercase hexadecimal digits")
                })
            })
            .collect::<Result<_, _>>()?;
        Ok((identities, revoked_keys))
    }
}

impl MapEntry {
    fn resolve(self, cluster: bool) -> Result<(AlternativeName, Principal), String> {
        let name = match (self.uri, self.dns) {
            (Some(uri), None) if is_uri(&uri) => AlternativeName::Uri(uri),
            (None, Some(dns)) if is_dns_name(&dns) => AlternativeName::Dns(dns),
            (Some(_), None) => return Err("invalid uri".into()),
            (None, Some(_)) => {
                return Err("invalid dns name (lowercase, without wildcards)".into());
            }
            _ => return Err("needs exactly one of uri and dns".into()),
        };
        let mut principal = Principal::new(self.subject).map_err(|error| error.to_string())?;
        if let Some(tenant) = self.tenant {
            let tenant = TenantId::new(tenant).map_err(|error| error.to_string())?;
            principal = principal.with_tenant(tenant);
        }
        if self.roles.is_empty() {
            return Err("no roles".into());
        }
        for role in &self.roles {
            let role = Action::parse(role)
                .filter(|role| cluster || *role != Action::ClusterAdmin)
                .ok_or_else(|| format!("unknown role {role:?}"))?;
            if principal.has_role(role) {
                return Err(format!("role {role} is listed twice"));
            }
            principal = principal.with_role(role);
        }
        Ok((name, principal))
    }
}

/// Reads 64 lowercase hexadecimal digits.
fn fingerprint(text: &str) -> Option<KeyFingerprint> {
    let digit = |byte: u8| match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    };
    let (pairs, rest) = text.as_bytes().as_chunks::<2>();
    if !rest.is_empty() || pairs.len() != 32 {
        return None;
    }
    let mut out = [0; 32];
    for (byte, [high, low]) in out.iter_mut().zip(pairs) {
        *byte = digit(*high)? << 4 | digit(*low)?;
    }
    Some(out)
}

/// Whether `uri` can be the URI of a certificate: a scheme and visible
/// ASCII; for `spiffe://` also the rules of a SPIFFE ID, so that a typing
/// error is found at startup.
fn is_uri(uri: &str) -> bool {
    let Some((scheme, rest)) = uri.split_once(':') else {
        return false;
    };
    let plain = uri.len() <= MAX_URI_BYTES
        && uri.bytes().all(|byte| byte.is_ascii_graphic())
        && !rest.is_empty()
        && scheme.starts_with(|first: char| first.is_ascii_alphabetic())
        && scheme
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"+-.".contains(&byte));
    if !plain || !scheme.eq_ignore_ascii_case("spiffe") {
        return plain;
    }
    let Some(id) = uri.strip_prefix("spiffe://") else {
        return false;
    };
    let mut parts = id.split('/');
    let domain = parts.next().unwrap_or_default();
    let word = |text: &str, upper: bool| {
        !text.is_empty()
            && text.bytes().all(|byte| {
                byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || b"-._".contains(&byte)
                    || upper && byte.is_ascii_uppercase()
            })
    };
    word(domain, false) && parts.all(|part| word(part, true) && part != "." && part != "..")
}

/// Whether `name` is a lowercase DNS name without wildcards.
fn is_dns_name(name: &str) -> bool {
    name.len() <= 253
        && name.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        })
}

/// The certificate the client of a connection proved to hold, read once per
/// connection and attached to each of its requests.
pub(crate) struct PeerCertificate {
    chain: Vec<CertificateDer<'static>>,
    /// The key's fingerprint and the names; `None` if they cannot be read.
    content: Option<(KeyFingerprint, Vec<AlternativeName>)>,
    /// The CAs the chain last verified against, and the second it did.
    verified: Mutex<Option<(Arc<ClientCas>, u64)>>,
}

// `RequestHead` borrows this and is unwind safe in the public API. The chain
// and its names never change, and the lock guards a value that is only ever
// replaced whole, so a panic leaves nothing half changed.
impl std::panic::UnwindSafe for PeerCertificate {}
impl std::panic::RefUnwindSafe for PeerCertificate {}

impl PeerCertificate {
    /// Reads the certificate `chain`, the client's own first.
    pub(crate) fn new(chain: &[CertificateDer<'_>]) -> Self {
        let chain: Vec<_> = chain.iter().map(|cert| cert.clone().into_owned()).collect();
        let content = chain.first().and_then(|cert| {
            let key = ParsedCertificate::try_from(cert)
                .ok()?
                .subject_public_key_info();
            let digest = ring::digest::digest(&ring::digest::SHA256, &key);
            Some((digest.as_ref().try_into().ok()?, names(cert)?))
        });
        Self {
            chain,
            content,
            verified: Mutex::new(None),
        }
    }

    /// Whether the chain verifies against `cas` at `now`. Checked once per
    /// second and change of the CAs, so that a busy connection does not pay
    /// for signatures on every request.
    fn verifies(&self, cas: &Arc<ClientCas>, now: UnixTime) -> bool {
        let mut verified = self.verified.lock();
        if verified
            .as_ref()
            .is_some_and(|(last, second)| Arc::ptr_eq(last, cas) && *second == now.as_secs())
        {
            return true;
        }
        let valid = self
            .chain
            .split_first()
            .is_some_and(|(own, intermediates)| {
                cas.verifier
                    .verify_client_cert(own, intermediates, now)
                    .is_ok()
            });
        *verified = valid.then(|| (Arc::clone(cas), now.as_secs()));
        valid
    }
}

/// The names of `cert` as the map spells them; `None` if they cannot be
/// read, or if a SPIFFE ID is not the only URI, as SPIFFE requires.
fn names(cert: &CertificateDer<'_>) -> Option<Vec<AlternativeName>> {
    let mut names = alternative_names(cert).ok()?;
    let is_spiffe = |uri: &str| {
        uri.split_once(':')
            .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("spiffe"))
    };
    let (mut uris, mut spiffe) = (0, false);
    for name in &mut names {
        match name {
            AlternativeName::Uri(uri) => {
                uris += 1;
                spiffe |= is_spiffe(uri);
            }
            // DNS names do not distinguish case; the map has lowercase.
            AlternativeName::Dns(dns) => dns.make_ascii_lowercase(),
        }
    }
    (!spiffe || uris == 1).then_some(names)
}

/// What reading one file again did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Read {
    Unchanged,
    Applied,
    Failed,
}

impl ClientCertificates {
    /// Loads the client CAs of `ca_file` (PEM, one or more certificates) and
    /// the map of `map_file` (JSON, [ADR 0055] decision 3) for a server
    /// without cluster mode, where the role `cluster-admin` is unknown.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming the file that cannot be read or is invalid.
    ///
    /// [ADR 0055]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0055-client-certificate-identity.md
    pub fn load(
        ca_file: impl Into<PathBuf>,
        map_file: impl Into<PathBuf>,
    ) -> Result<Self, ConfigError> {
        Self::load_with(ca_file.into(), map_file.into(), false).map_err(ConfigError)
    }

    /// Like [`Self::load`], for a server in cluster mode: the map may grant
    /// the role `cluster-admin`.
    ///
    /// # Errors
    ///
    /// As [`Self::load`].
    pub fn load_for_cluster(
        ca_file: impl Into<PathBuf>,
        map_file: impl Into<PathBuf>,
    ) -> Result<Self, ConfigError> {
        Self::load_with(ca_file.into(), map_file.into(), true).map_err(ConfigError)
    }

    pub(crate) fn load_with(
        ca_file: PathBuf,
        map_file: PathBuf,
        cluster: bool,
    ) -> Result<Self, String> {
        let cas = ClientCas::parse(&ca_file, read("client CA file", &ca_file)?)?;
        let map = CertificateMap::parse(&map_file, read("certificate map", &map_file)?, cluster)?;
        let reloads = Family::<[(&'static str, &'static str); 2], Counter>::default();
        for file in ["client_ca", "certificate_map"] {
            for result in ["success", "failure"] {
                let _ = reloads.get_or_create(&[("file", file), ("result", result)]);
            }
        }
        Ok(Self(Arc::new(Inner {
            ca_file,
            map_file,
            cluster,
            cas: RwLock::new(Arc::new(cas)),
            map: RwLock::new(Arc::new(map)),
            reloads,
        })))
    }

    /// Registers the counters in `registry`.
    pub(crate) fn register(&self, registry: &mut Registry) {
        registry.register(
            "knotrel_client_certificate_reloads",
            "Reloads that found the client CA file or the certificate map changed, by file (client_ca, certificate_map) and result: success (the new content applies) or failure (the previous one stays, and so do the certificates it accepts); only with KNOTREL_AUTH=client-certificate",
            self.0.reloads.clone(),
        );
    }

    /// The verifier of the TLS handshake, which follows the client CAs as
    /// they change.
    pub(crate) fn verifier(&self) -> Arc<dyn ClientCertVerifier> {
        Arc::new(CurrentCas(self.clone()))
    }

    fn cas(&self) -> Arc<ClientCas> {
        Arc::clone(&self.0.cas.read())
    }

    /// Who the client with certificate `peer` is, by the files as they are
    /// now.
    pub(crate) fn identify(
        &self,
        peer: &PeerCertificate,
        now: UnixTime,
    ) -> Result<Principal, Unauthenticated> {
        if !peer.verifies(&self.cas(), now) {
            return Err(Unauthenticated::new("invalid_client_certificate"));
        }
        let Some((key, names)) = &peer.content else {
            return Err(Unauthenticated::new("unreadable_client_certificate"));
        };
        let map = Arc::clone(&self.0.map.read());
        if map.revoked_keys.contains(key) {
            return Err(Unauthenticated::new("revoked_client_certificate"));
        }
        let names: HashSet<_> = names.iter().collect();
        let mut found = names.iter().filter_map(|name| map.identities.get(*name));
        match (found.next(), found.next()) {
            (Some(principal), None) => Ok(principal.clone()),
            (None, _) => Err(Unauthenticated::new("unknown_client_certificate")),
            (Some(_), Some(_)) => Err(Unauthenticated::new("ambiguous_client_certificate")),
        }
    }

    /// Reads both files again; each applies on its own if it changed and
    /// loads.
    fn reload(&self) -> [Read; 2] {
        let inner = &*self.0;
        let cas = match read("client CA file", &inner.ca_file) {
            Ok(contents) if contents == inner.cas.read().contents => Ok(None),
            Ok(contents) => ClientCas::parse(&inner.ca_file, contents).map(Some),
            Err(error) => Err(error),
        };
        let map = match read("certificate map", &inner.map_file) {
            Ok(contents) if contents == inner.map.read().contents => Ok(None),
            Ok(contents) => {
                CertificateMap::parse(&inner.map_file, contents, inner.cluster).map(Some)
            }
            Err(error) => Err(error),
        };
        [
            self.apply("client_ca", cas, &inner.cas),
            self.apply("certificate_map", map, &inner.map),
        ]
    }

    fn apply<T>(
        &self,
        file: &'static str,
        loaded: Result<Option<T>, String>,
        current: &RwLock<Arc<T>>,
    ) -> Read {
        let (outcome, result) = match loaded {
            Ok(None) => return Read::Unchanged,
            Ok(Some(new)) => {
                *current.write() = Arc::new(new);
                tracing::info!(file, "new client certificate settings apply");
                (Read::Applied, "success")
            }
            Err(error) => {
                tracing::warn!(file, %error, "client certificate settings cannot be reloaded; the previous ones stay, and so do the certificates they accept");
                (Read::Failed, "failure")
            }
        };
        self.0
            .reloads
            .get_or_create(&[("file", file), ("result", result)])
            .inc();
        outcome
    }

    /// Reads the files every [`READ_EVERY`], until dropped.
    pub(crate) async fn reload_regularly(self) {
        self.reload_every(READ_EVERY).await;
    }

    pub(crate) async fn reload_every(self, period: Duration) {
        loop {
            tokio::time::sleep(period).await;
            let certificates = self.clone();
            // Reading files blocks: off the runtime's threads.
            let _ = tokio::task::spawn_blocking(move || certificates.reload()).await;
        }
    }
}

/// Verifies handshakes against the client CAs in use at that moment.
#[derive(Debug)]
struct CurrentCas(ClientCertificates);

impl ClientCertVerifier for CurrentCas {
    /// None: the CAs can change, and the list is only a hint that would tell
    /// every caller which CAs are trusted.
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        self.0
            .cas()
            .verifier
            .verify_client_cert(end_entity, intermediates, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0
            .cas()
            .verifier
            .verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0
            .cas()
            .verifier
            .verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.cas().verifier.supported_verify_schemes()
    }
}

/// The test files of `tests/fixtures/client-tls`
/// (`scripts/generate-client-tls-fixtures.sh`).
#[cfg(test)]
pub(crate) mod test_files {
    /// The path of fixture `name`.
    pub(crate) fn path(name: &str) -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/client-tls")
            .join(name)
    }
}

#[cfg(test)]
#[path = "client_certificates_tests.rs"]
mod tests;
