//! Identity from a client certificate (`KNOTREL_AUTH=client-certificate`,
//! ADR 0055), with real handshakes against [`knotrel_server::serve`].

use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use knotrel_server::auth::{Authentication, ClientCertificates};
use knotrel_server::{Lifecycle, ServerConfig};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject};
use rustls::{ClientConfig, RootCertStore, SupportedProtocolVersion, version};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    task::JoinHandle,
    time::timeout,
};
use tokio_rustls::{TlsConnector, client::TlsStream};

/// Longer than one step should take.
const STEP: Duration = Duration::from_secs(10);

fn fixture(dir: &str, name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(dir)
        .join(name)
}

fn client_file(name: &str) -> PathBuf {
    fixture("client-tls", name)
}

struct Server {
    address: SocketAddr,
    task: JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Server {
    async fn start(ca: &Path, map: &Path) -> Self {
        let certificates = ClientCertificates::load(ca, map).unwrap();
        let config = ServerConfig::default()
            .with_metrics_enabled(true)
            .with_tls(
                fixture("internal-tls", "n1.pem"),
                fixture("internal-tls", "n1-key.pem"),
            )
            .unwrap()
            // After `with_tls`, as an embedder may do it.
            .with_authentication(Authentication::client_certificate(certificates));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let lifecycle = Lifecycle::new();
        let app = knotrel_server::router_with_lifecycle(config.clone(), lifecycle.clone());
        let task = tokio::spawn(async move {
            let never = std::future::pending();
            knotrel_server::serve(listener, app, &config, &lifecycle, never).await;
        });
        Self { address, task }
    }

    async fn default() -> Self {
        Self::start(&client_file("ca.pem"), &client_file("map.json")).await
    }

    /// A connection that presents certificate `name`, if any.
    async fn connect_with(
        &self,
        name: Option<&str>,
        version: &'static SupportedProtocolVersion,
    ) -> std::io::Result<Connection> {
        let mut roots = RootCertStore::empty();
        let ca = CertificateDer::from_pem_file(fixture("internal-tls", "ca.pem")).unwrap();
        roots.add(ca).unwrap();
        #[expect(deprecated, reason = "the provider the server uses")]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[version])
            .unwrap()
            .with_root_certificates(roots);
        let config = match name {
            Some(name) => {
                let cert = CertificateDer::from_pem_file(client_file(&format!("{name}.pem")));
                let key = PrivateKeyDer::from_pem_file(client_file(&format!("{name}-key.pem")));
                config
                    .with_client_auth_cert(vec![cert.unwrap()], key.unwrap())
                    .unwrap()
            }
            None => config.with_no_client_auth(),
        };
        let tcp = TcpStream::connect(self.address).await.unwrap();
        TlsConnector::from(Arc::new(config))
            .connect(ServerName::try_from("n1.knotrel.test").unwrap(), tcp)
            .await
            .map(Connection)
    }

    async fn connect(&self, name: &str) -> Connection {
        self.connect_with(Some(name), &version::TLS13)
            .await
            .unwrap()
    }
}

struct Connection(TlsStream<TcpStream>);

impl Connection {
    /// Sends one request with the extra header lines `headers`; the status
    /// and the body of its answer.
    async fn send(
        &mut self,
        method: &str,
        path: &str,
        headers: &str,
        body: &str,
    ) -> std::io::Result<(u16, String)> {
        let request = format!(
            "{method} {path} HTTP/1.1\r\nhost: n1.knotrel.test\r\n{headers}\
             content-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        );
        let exchange = async {
            self.0.write_all(request.as_bytes()).await?;
            self.0.flush().await?;
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(self.0.read_u8().await?);
            }
            let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
            let status = head.split(' ').nth(1).unwrap().parse().unwrap();
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .unwrap()
                .parse()
                .unwrap();
            let mut body = vec![0; length];
            self.0.read_exact(&mut body).await?;
            Ok((status, String::from_utf8(body).unwrap()))
        };
        timeout(STEP, exchange).await.unwrap()
    }

    async fn status(&mut self, method: &str, path: &str, body: &str) -> u16 {
        self.send(method, path, "", body).await.unwrap().0
    }

    async fn get(&mut self, path: &str) -> u16 {
        self.status("GET", path, "").await
    }
}

#[tokio::test]
async fn no_connection_without_a_valid_certificate() {
    let server = Server::default().await;
    for name in [
        None,
        Some("feeder-untrusted"),
        Some("feeder-ca2"),
        Some("feeder-expired"),
        Some("feeder-server-only"),
    ] {
        for version in [&version::TLS12, &version::TLS13] {
            // A TLS 1.3 client learns of the refusal when it first reads.
            let refused = match server.connect_with(name, version).await {
                Ok(mut connection) => connection.send("GET", "/health", "", "").await.is_err(),
                Err(_) => true,
            };
            assert!(refused, "{name:?} {version:?}");
        }
    }
    for version in [&version::TLS12, &version::TLS13] {
        let mut probe = server.connect_with(Some("probe"), version).await.unwrap();
        assert_eq!(probe.get("/health").await, 200);
    }
}

#[tokio::test]
async fn a_signed_certificate_is_not_enough() {
    let server = Server::default().await;
    for name in [
        "unknown",
        "cn-only",
        "wildcard",
        "two-identities",
        "two-uris",
    ] {
        let mut connection = server.connect(name).await;
        for path in ["/health", "/ready", "/metrics", "/v1/info", "/nowhere"] {
            let (status, body) = connection.send("GET", path, "", "").await.unwrap();
            assert_eq!(status, 401, "{name} {path}");
            assert!(body.contains(r#""code":"unauthenticated""#), "{body}");
        }
    }
}

#[tokio::test]
async fn each_certificate_has_its_own_rights() {
    let server = Server::default().await;
    let add = r#"{"operations":[{"op":"add_node","node":"1"}]}"#;
    let mut probe = server.connect("probe").await;
    assert_eq!(probe.get("/ready").await, 200);
    for path in ["/v1/info", "/v1/stats", "/metrics"] {
        assert_eq!(probe.get(path).await, 403, "{path}");
    }
    let mut feeder = server.connect("feeder").await;
    assert_eq!(feeder.get("/v1/stats").await, 200);
    assert_eq!(feeder.get("/health").await, 403);
    assert_eq!(feeder.status("POST", "/v1/batch", add).await, 403);

    let mut admin = server.connect("admin").await;
    let (status, info) = admin.send("GET", "/v1/info", "", "").await.unwrap();
    assert_eq!(status, 200);
    assert!(
        info.contains(r#""authentication":"client-certificate""#),
        "{info}"
    );
    assert_eq!(admin.status("POST", "/v1/batch", add).await, 200);
    assert_eq!(admin.get("/metrics").await, 200);

    // A graph of the administrator's tenant, which reports' tenant is not.
    let graph = r#"{"name":"orders"}"#;
    let (status, body) = admin.send("POST", "/v1/graphs", "", graph).await.unwrap();
    assert_eq!(status, 201, "{body}");
    let mut reports = server.connect("reports").await;
    let id = body.split(r#""id":""#).nth(1).unwrap();
    let stats = format!("/v1/graphs/{}/stats", id.split('"').next().unwrap());
    assert_eq!(admin.get(&stats).await, 200);
    assert_eq!(reports.get(&stats).await, 404);
    assert_eq!(reports.get("/v1/stats").await, 200);
}

#[tokio::test]
async fn identity_headers_are_refused() {
    let server = Server::default().await;
    let mut admin = server.connect("admin").await;
    for header in [
        "x-knotrel-auth-subject: root\r\n",
        "X-Knotrel-Auth-Roles: read,mutate\r\n",
        "x-knotrel-auth-tenant: acme\r\n",
        "x-knotrel-auth-other: 1\r\n",
    ] {
        let (status, _) = admin.send("GET", "/v1/info", header, "").await.unwrap();
        assert_eq!(status, 401, "{header}");
    }
    assert_eq!(admin.get("/v1/info").await, 200);
}

#[tokio::test]
async fn the_rust_client_presents_its_certificate() {
    let read = |name: &str| std::fs::read(client_file(name)).unwrap();
    // The other tests' server is n1.knotrel.test, which no resolver knows;
    // this one has the certificate of 127.0.0.1.
    let config = ServerConfig::default()
        .with_authentication(Authentication::client_certificate(
            ClientCertificates::load(client_file("ca.pem"), client_file("map.json")).unwrap(),
        ))
        .with_tls(
            fixture("internal-tls", "ip.pem"),
            fixture("internal-tls", "ip-key.pem"),
        )
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}", listener.local_addr().unwrap());
    let lifecycle = Lifecycle::new();
    let app = knotrel_server::router_with_lifecycle(config.clone(), lifecycle.clone());
    let task = tokio::spawn(async move {
        knotrel_server::serve(listener, app, &config, &lifecycle, std::future::pending()).await
    });
    let builder = || {
        let ca = std::fs::read(fixture("internal-tls", "ca.pem")).unwrap();
        knotrel_client::Client::builder()
            .endpoint(&url)
            .unwrap()
            .add_root_certificates_pem(&ca)
    };
    let client = builder()
        .client_certificate_pem(&read("admin.pem"), &read("admin-key.pem"))
        .build()
        .unwrap();
    assert!(client.info().await.is_ok());
    assert!(builder().build().unwrap().info().await.is_err());
    task.abort();
}

/// Every change must reach open connections within 30 seconds (ADR 0055
/// decision 6). Uses the real reload period, each change on its own server.
#[tokio::test]
async fn changes_reach_open_connections_in_time() {
    let map = std::fs::read_to_string(client_file("map.json")).unwrap();
    let revoked = {
        let pem = std::fs::read(client_file("feeder.pem")).unwrap();
        let cert = CertificateDer::from_pem_slice(&pem).unwrap();
        let parsed = rustls::server::ParsedCertificate::try_from(&cert).unwrap();
        let digest = knotrel_storage::sha256(&parsed.subject_public_key_info());
        digest
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    };
    let changes = [
        // The identity is removed.
        ("map.json", map.replace("/feeder/orders", "/feeder/x"), 401),
        // One of its rights is removed.
        (
            "map.json",
            map.replace(r#""import", "read""#, r#""import""#),
            403,
        ),
        // Its key is revoked.
        (
            "map.json",
            map.replacen('{', &format!(r#"{{"revoked_keys":["{revoked}"],"#), 1),
            401,
        ),
        // Its CA is removed.
        (
            "ca.pem",
            std::fs::read_to_string(client_file("ca2.pem")).unwrap(),
            401,
        ),
    ];
    let runs = changes.into_iter().enumerate().map(|(index, change)| {
        tokio::spawn(async move {
            let (file, content, expected) = change;
            let dir = std::env::temp_dir().join(format!(
                "knotrel-open-connection-{}-{index}",
                std::process::id()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            for name in ["ca.pem", "map.json"] {
                std::fs::copy(client_file(name), dir.join(name)).unwrap();
            }
            let server = Server::start(&dir.join("ca.pem"), &dir.join("map.json")).await;
            let mut connection = server.connect("feeder").await;
            assert_eq!(connection.get("/v1/stats").await, 200);
            std::fs::write(dir.join(file), content).unwrap();
            let changed = Instant::now();
            let status = loop {
                let status = connection.get("/v1/stats").await;
                if status != 200 {
                    break status;
                }
                assert!(
                    changed.elapsed() < Duration::from_secs(30),
                    "change {index}"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            };
            assert_eq!(status, expected, "change {index}");
            std::fs::remove_dir_all(&dir).unwrap();
        })
    });
    for run in runs.collect::<Vec<_>>() {
        run.await.unwrap();
    }
}
