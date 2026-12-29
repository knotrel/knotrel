//! Endpoints, the trusted set, credentials and timeouts.

use std::fmt;
use std::time::Duration;

use http::{HeaderName, HeaderValue};

use crate::error::Error;

/// The scheme of an endpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Scheme {
    Http,
    Https,
}

/// An `http://` or `https://` origin: scheme, host and port, normalized so
/// that equal origins compare equal (lowercase host, explicit port).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Origin {
    pub(crate) scheme: Scheme,
    /// The host, without brackets for an IPv6 address.
    pub(crate) host: String,
    pub(crate) port: u16,
}

impl Origin {
    /// Parses `scheme://host[:port]`, with at most a trailing `/`. A path,
    /// query, fragment or user information is refused: Knotrel serves its
    /// routes at the root of an origin, and owner hints are origins.
    pub(crate) fn parse(text: &str) -> Result<Self, Error> {
        let invalid = |why: &str| {
            Error::InvalidArgument(format!(
                "endpoint {text:?} must be an http:// or https:// origin: {why}"
            ))
        };
        let (scheme, rest) = if let Some(rest) = strip_prefix_ignore_case(text, "https://") {
            (Scheme::Https, rest)
        } else if let Some(rest) = strip_prefix_ignore_case(text, "http://") {
            (Scheme::Http, rest)
        } else {
            return Err(invalid("unknown scheme"));
        };
        let rest = rest.strip_suffix('/').unwrap_or(rest);
        if rest.contains(['/', '?', '#', '@', '\\']) || rest.chars().any(char::is_whitespace) {
            return Err(invalid("no path, query, fragment or user information"));
        }
        let default_port = match scheme {
            Scheme::Http => 80,
            Scheme::Https => 443,
        };
        let (host, port) = if let Some(bracketed) = rest.strip_prefix('[') {
            let (host, after) = bracketed
                .split_once(']')
                .ok_or_else(|| invalid("unclosed '['"))?;
            if host.parse::<std::net::Ipv6Addr>().is_err() {
                return Err(invalid("not an IPv6 address in brackets"));
            }
            let port = match after.strip_prefix(':') {
                Some(port) => Some(port),
                None if after.is_empty() => None,
                None => return Err(invalid("text after ']'")),
            };
            (host, port)
        } else {
            match rest.split_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (rest, None),
            }
        };
        if host.is_empty() {
            return Err(invalid("no host"));
        }
        let port = match port {
            Some(port) => port
                .parse::<u16>()
                .ok()
                .filter(|port| *port != 0)
                .ok_or_else(|| invalid("invalid port"))?,
            None => default_port,
        };
        let host = host.to_ascii_lowercase();
        if scheme == Scheme::Https
            && rustls::pki_types::ServerName::try_from(host.as_str()).is_err()
        {
            return Err(invalid("not a valid TLS server name"));
        }
        Ok(Self { scheme, host, port })
    }

    /// The `Host` header value.
    pub(crate) fn authority(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

fn strip_prefix_ignore_case<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
    let head = text.get(..prefix.len())?;
    head.eq_ignore_ascii_case(prefix)
        .then(|| &text[prefix.len()..])
}

impl fmt::Display for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let scheme = match self.scheme {
            Scheme::Http => "http",
            Scheme::Https => "https",
        };
        write!(f, "{scheme}://{}", self.authority())
    }
}

/// How the client authenticates to a gateway in front of Knotrel.
///
/// The credentials go, in the `Authorization` header, to every trusted
/// endpoint and to no other origin. `Debug` never shows the secret.
///
/// Knotrel itself does not read this header: with gateway-verified
/// identity, the gateway checks the credentials and sets the reserved
/// `X-Knotrel-Auth-*` headers, which the client never sends.
///
/// ```
/// use knotrel_client::Credentials;
///
/// let credentials = Credentials::bearer("s3cr3t");
/// assert!(!format!("{credentials:?}").contains("s3cr3t"));
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct Credentials(CredentialsKind);

#[derive(Clone, PartialEq, Eq)]
enum CredentialsKind {
    Basic { user: String, password: String },
    Bearer(String),
}

impl Credentials {
    /// HTTP Basic credentials, as the gateway of the deployment guide uses.
    pub fn basic(user: &str, password: &str) -> Self {
        Self(CredentialsKind::Basic {
            user: user.to_owned(),
            password: password.to_owned(),
        })
    }

    /// A bearer token.
    pub fn bearer(token: &str) -> Self {
        Self(CredentialsKind::Bearer(token.to_owned()))
    }

    /// The `Authorization` header value, marked sensitive so that the HTTP
    /// stack never logs it.
    pub(crate) fn header(&self) -> Result<HeaderValue, Error> {
        let text = match &self.0 {
            CredentialsKind::Basic { user, password } => {
                if user.contains(':') {
                    return Err(Error::InvalidArgument(
                        "a Basic user name cannot contain ':'".to_owned(),
                    ));
                }
                format!("Basic {}", base64(format!("{user}:{password}").as_bytes()))
            }
            CredentialsKind::Bearer(token) => format!("Bearer {token}"),
        };
        let invalid = || Error::InvalidArgument("credentials must be printable ASCII".to_owned());
        if !text.bytes().all(|byte| (b' '..=b'~').contains(&byte)) {
            return Err(invalid());
        }
        let mut value = HeaderValue::from_str(&text).map_err(|_| invalid())?;
        value.set_sensitive(true);
        Ok(value)
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            CredentialsKind::Basic { .. } => f.write_str("Credentials::Basic(<redacted>)"),
            CredentialsKind::Bearer(_) => f.write_str("Credentials::Bearer(<redacted>)"),
        }
    }
}

/// Standard base64 with padding (RFC 4648, section 4).
fn base64(input: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let bytes = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(bytes[0]) << 16) | (u32::from(bytes[1]) << 8) | u32::from(bytes[2]);
        for (index, shift) in [18, 12, 6, 0].into_iter().enumerate() {
            if index <= chunk.len() {
                out.push(char::from(ALPHABET[(n >> shift) as usize & 63]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// Headers the client sets itself, or that only a gateway may set.
const RESERVED_HEADERS: &[&str] = &[
    "authorization",
    "connection",
    "content-length",
    "content-type",
    "host",
    "idempotency-key",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

/// The checked settings of a client.
#[derive(Clone)]
pub(crate) struct Settings {
    /// The configured endpoints, the first one primary; all of them are
    /// trusted.
    pub(crate) endpoints: Vec<Origin>,
    /// Further trusted origins, which receive requests only as owners.
    pub(crate) trusted: Vec<Origin>,
    pub(crate) credentials: Option<Credentials>,
    /// Extra headers, sent to trusted origins only; their values are
    /// treated as secrets.
    pub(crate) headers: Vec<(HeaderName, HeaderValue)>,
    pub(crate) timeout: Duration,
    pub(crate) connect_timeout: Duration,
    pub(crate) pool_idle_timeout: Duration,
    pub(crate) max_resends: u32,
    pub(crate) max_moving_retries: u32,
    pub(crate) root_certificates: Vec<Vec<u8>>,
    pub(crate) client_certificate: Option<ClientCertificate>,
}

impl Settings {
    /// Whether `origin` may receive requests and credentials.
    pub(crate) fn is_trusted(&self, origin: &Origin) -> bool {
        self.endpoints.contains(origin) || self.trusted.contains(origin)
    }
}

impl fmt::Debug for Settings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let show = |origins: &[Origin]| origins.iter().map(ToString::to_string).collect::<Vec<_>>();
        let headers: Vec<String> = self
            .headers
            .iter()
            .map(|(name, _)| format!("{name}: <redacted>"))
            .collect();
        f.debug_struct("Settings")
            .field("endpoints", &show(&self.endpoints))
            .field("trusted", &show(&self.trusted))
            .field("credentials", &self.credentials)
            .field("headers", &headers)
            .field("timeout", &self.timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("pool_idle_timeout", &self.pool_idle_timeout)
            .field("max_resends", &self.max_resends)
            .field("max_moving_retries", &self.max_moving_retries)
            .field("root_certificates", &self.root_certificates.len())
            .field("client_certificate", &self.client_certificate.is_some())
            .finish()
    }
}

/// The PEM certificate chain and key a client presents to servers. Never
/// shown: the key is a secret.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct ClientCertificate {
    pub(crate) chain: Vec<u8>,
    pub(crate) key: Vec<u8>,
}

/// Builds a [`crate::Client`].
///
/// - **Endpoints** ([`Self::endpoint`]): the nodes the client sends a
///   request to first, the first one primary. The default graph and
///   `GET /v1/info` belong to one node, so they always go to the primary
///   endpoint. A request for a created graph, or a graph creation, that
///   cannot reach an endpoint (nothing was sent), or that an endpoint
///   refuses with `503 shutting_down` while it drains for a restart, goes
///   to the next one; each node is tried at most once per call.
/// - **Trusted endpoints** ([`Self::trusted_endpoint`]): further origins
///   the client accepts in an owner hint. Every endpoint is trusted too. An
///   owner hint to any other origin is not followed, and the call fails
///   with [`crate::RoutingErrorKind::UntrustedOwner`]; that origin
///   receives no request, credentials or payload. List every node's
///   advertised client URL (`KNOTREL_CLUSTER_ADVERTISE_URL`), or each
///   node's per-node gateway address.
///
/// ```
/// use std::time::Duration;
/// use knotrel_client::{Client, Credentials};
///
/// let client = Client::builder()
///     .endpoint("https://n1.graphs.example.com")?
///     .trusted_endpoint("https://n2.graphs.example.com")?
///     .trusted_endpoint("https://n3.graphs.example.com")?
///     .credentials(Credentials::basic("app", "secret"))
///     .timeout(Duration::from_secs(10))
///     .build()?;
/// # let _ = client;
/// # Ok::<(), knotrel_client::Error>(())
/// ```
#[derive(Debug)]
pub struct ClientBuilder {
    settings: Settings,
}

impl Default for ClientBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl ClientBuilder {
    /// The default deadline of a call: 30 seconds.
    pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
    /// The default bound on opening a connection: 5 seconds.
    pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
    /// The default time an idle connection is kept for reuse: 2 seconds,
    /// less than the server's default keep-alive idle time of 5 seconds.
    pub const DEFAULT_POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(2);
    /// The default number of resends of a deduplicated write after an
    /// unknown outcome: 2.
    pub const DEFAULT_MAX_RESENDS: u32 = 2;
    /// The default number of retries after `503 graph_moving`: 5.
    pub const DEFAULT_MAX_MOVING_RETRIES: u32 = 5;

    /// A builder with no endpoint and the default settings.
    pub fn new() -> Self {
        Self {
            settings: Settings {
                endpoints: Vec::new(),
                trusted: Vec::new(),
                credentials: None,
                headers: Vec::new(),
                timeout: Self::DEFAULT_TIMEOUT,
                connect_timeout: Self::DEFAULT_CONNECT_TIMEOUT,
                pool_idle_timeout: Self::DEFAULT_POOL_IDLE_TIMEOUT,
                max_resends: Self::DEFAULT_MAX_RESENDS,
                max_moving_retries: Self::DEFAULT_MAX_MOVING_RETRIES,
                root_certificates: Vec::new(),
                client_certificate: None,
            },
        }
    }

    /// Adds an endpoint, an `http://` or `https://` origin such as
    /// `http://127.0.0.1:8080`. The first one is primary. Endpoints are
    /// trusted.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if `url` is not an origin.
    pub fn endpoint(mut self, url: &str) -> Result<Self, Error> {
        let origin = Origin::parse(url)?;
        if !self.settings.endpoints.contains(&origin) {
            self.settings.endpoints.push(origin);
        }
        Ok(self)
    }

    /// Adds an origin the client accepts in an owner hint, without sending
    /// it requests first.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if `url` is not an origin.
    pub fn trusted_endpoint(mut self, url: &str) -> Result<Self, Error> {
        let origin = Origin::parse(url)?;
        if !self.settings.trusted.contains(&origin) {
            self.settings.trusted.push(origin);
        }
        Ok(self)
    }

    /// Sets the credentials for the gateway.
    #[must_use]
    pub fn credentials(mut self, credentials: Credentials) -> Self {
        self.settings.credentials = Some(credentials);
        self
    }

    /// Adds a header to every request, for a gateway that needs one (an API
    /// key, for example). Its value is treated as a secret: it goes to
    /// trusted endpoints only and `Debug` hides it.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if the name or value is invalid, if the
    /// client sets the header itself (`Authorization`: use
    /// [`Self::credentials`]; `Host`, `Content-Type`, `Idempotency-Key`,
    /// hop-by-hop headers), or if it is a reserved `X-Knotrel-Auth-*`
    /// header, which only the gateway may set.
    pub fn header(mut self, name: &str, value: &str) -> Result<Self, Error> {
        let name = HeaderName::try_from(name)
            .map_err(|_| Error::InvalidArgument("invalid header name".to_owned()))?;
        if name.as_str().starts_with("x-knotrel-auth-") {
            return Err(Error::InvalidArgument(
                "X-Knotrel-Auth-* headers are set by the gateway, never by a client".to_owned(),
            ));
        }
        if RESERVED_HEADERS.contains(&name.as_str()) {
            return Err(Error::InvalidArgument(format!(
                "the client sets the {name} header itself"
            )));
        }
        let mut value = HeaderValue::from_str(value)
            .map_err(|_| Error::InvalidArgument("invalid header value".to_owned()))?;
        value.set_sensitive(true);
        self.settings.headers.push((name, value));
        Ok(self)
    }

    /// Sets the deadline of a call: one bound for every attempt, owner hint,
    /// wait after `graph_moving` and resend of the call.
    #[must_use]
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.settings.timeout = timeout;
        self
    }

    /// Sets the bound on opening one connection (TCP and TLS), within the
    /// call's deadline.
    #[must_use]
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.settings.connect_timeout = timeout;
        self
    }

    /// Sets how long an idle connection is kept for reuse; zero keeps none.
    /// Keep it below the server's (or gateway's) keep-alive idle time.
    #[must_use]
    pub fn pool_idle_timeout(mut self, timeout: Duration) -> Self {
        self.settings.pool_idle_timeout = timeout;
        self
    }

    /// Sets how many times the client resends a write whose outcome is
    /// unknown, when the write has an idempotency key that the server
    /// deduplicates; zero leaves every resend to the caller.
    #[must_use]
    pub fn max_resends(mut self, resends: u32) -> Self {
        self.settings.max_resends = resends;
        self
    }

    /// Sets how many times the client retries after `503 graph_moving`;
    /// zero returns that answer at once.
    #[must_use]
    pub fn max_moving_retries(mut self, retries: u32) -> Self {
        self.settings.max_moving_retries = retries;
        self
    }

    /// Trusts the certificate authorities of a PEM bundle for `https://`
    /// endpoints instead of the operating system's. May be called several
    /// times.
    #[must_use]
    pub fn add_root_certificates_pem(mut self, pem: &[u8]) -> Self {
        self.settings.root_certificates.push(pem.to_vec());
        self
    }

    /// Presents a certificate to `https://` nodes that ask for one, as a
    /// server with `KNOTREL_AUTH=client-certificate` does: the PEM chain
    /// `chain_pem`, the client's own certificate first, and its PEM key
    /// `key_pem`. It is presented to every trusted origin. To renew it, build
    /// a new client. [`Self::build`] refuses a chain or key that cannot be
    /// used.
    #[must_use]
    pub fn client_certificate_pem(mut self, chain_pem: &[u8], key_pem: &[u8]) -> Self {
        self.settings.client_certificate = Some(ClientCertificate {
            chain: chain_pem.to_vec(),
            key: key_pem.to_vec(),
        });
        self
    }

    /// Builds the client. No connection is opened until the first call.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if no endpoint was given, a timeout is
    /// zero, the credentials are not printable ASCII, or a PEM bundle holds
    /// no valid certificate.
    pub fn build(self) -> Result<crate::Client, Error> {
        let settings = self.settings;
        if settings.endpoints.is_empty() {
            return Err(Error::InvalidArgument("no endpoint".to_owned()));
        }
        if settings.timeout.is_zero() || settings.connect_timeout.is_zero() {
            return Err(Error::InvalidArgument(
                "timeouts must be greater than zero".to_owned(),
            ));
        }
        if let Some(credentials) = &settings.credentials {
            credentials.header()?;
        }
        crate::client::Client::from_settings(settings)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origins_are_normalized_and_checked() {
        let origin = Origin::parse("HTTPS://N1.Example/").unwrap();
        assert_eq!(origin.to_string(), "https://n1.example:443");
        assert_eq!(origin, Origin::parse("https://n1.example:443").unwrap());
        assert_eq!(
            Origin::parse("http://127.0.0.1").unwrap().to_string(),
            "http://127.0.0.1:80"
        );
        let v6 = Origin::parse("http://[::1]:8080").unwrap();
        assert_eq!(v6.host, "::1");
        assert_eq!(v6.authority(), "[::1]:8080");
        assert_eq!(Origin::parse("https://[::1]").unwrap().port, 443);
        for bad in [
            "ftp://x",
            "x",
            "http://",
            "http://a/b",
            "http://a?b",
            "http://a#b",
            "http://u:p@a",
            "http://a:0",
            "http://a:99999",
            "http://a:x",
            "http://[::1",
            "http://[x]:1",
            "http://[::1]x",
            "http://a b",
            "https://a..b",
            "h",
        ] {
            assert!(Origin::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn base64_follows_rfc_4648() {
        for (input, output) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64(input.as_bytes()), output);
        }
    }

    #[test]
    fn credentials_are_sensitive_and_hidden() {
        let basic = Credentials::basic("Aladdin", "open sesame");
        let header = basic.header().unwrap();
        assert_eq!(header, "Basic QWxhZGRpbjpvcGVuIHNlc2FtZQ==");
        assert!(header.is_sensitive());
        assert_eq!(format!("{basic:?}"), "Credentials::Basic(<redacted>)");
        let bearer = Credentials::bearer("t0ken");
        assert_eq!(bearer.header().unwrap(), "Bearer t0ken");
        assert_eq!(format!("{bearer:?}"), "Credentials::Bearer(<redacted>)");
        assert!(Credentials::basic("a:b", "c").header().is_err());
        assert!(Credentials::bearer("é").header().is_err());
        assert_eq!(basic.clone(), basic);
    }

    #[test]
    fn the_builder_refuses_what_it_cannot_send_safely() {
        assert!(ClientBuilder::new().build().is_err());
        let builder = || ClientBuilder::default().endpoint("http://a").unwrap();
        assert!(builder().timeout(Duration::ZERO).build().is_err());
        assert!(builder().connect_timeout(Duration::ZERO).build().is_err());
        assert!(
            builder()
                .credentials(Credentials::bearer("\n"))
                .build()
                .is_err()
        );
        for name in ["X-Knotrel-Auth-Tenant", "Authorization", "Host", "bad name"] {
            assert!(builder().header(name, "v").is_err(), "{name}");
        }
        assert!(builder().header("x-api-key", "\n").is_err());
        assert!(builder().endpoint("nope").is_err());
        assert!(builder().trusted_endpoint("nope").is_err());

        let configured = builder()
            .endpoint("http://a:80")
            .unwrap()
            .trusted_endpoint("http://b")
            .unwrap()
            .trusted_endpoint("http://b")
            .unwrap()
            .header("X-Api-Key", "k3y-value")
            .unwrap()
            .credentials(Credentials::basic("app", "pa55word"));
        assert_eq!(configured.settings.endpoints.len(), 1);
        assert_eq!(configured.settings.trusted.len(), 1);
        assert!(
            configured
                .settings
                .is_trusted(&Origin::parse("http://b").unwrap())
        );
        assert!(
            !configured
                .settings
                .is_trusted(&Origin::parse("http://c").unwrap())
        );
        let shown = format!("{configured:?}");
        assert!(
            !shown.contains("k3y-value") && !shown.contains("pa55word"),
            "{shown}"
        );
        assert!(shown.contains("x-api-key: <redacted>"), "{shown}");
    }
}
