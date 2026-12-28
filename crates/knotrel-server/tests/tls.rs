//! TLS on the client listener (`KNOTREL_TLS=server`, ADR 0036), with real
//! handshakes against [`knotrel_server::serve`].

use std::{net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use knotrel_server::{Lifecycle, ServerConfig, ShutdownOutcome};
use rustls::pki_types::{CertificateDer, ServerName, pem::PemObject};
use rustls::{ClientConfig, RootCertStore, SupportedProtocolVersion, version};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
    task::JoinHandle,
    time::timeout,
};
use tokio_rustls::{TlsConnector, client::TlsStream};

/// Longer than anything here should take.
const STEP: Duration = Duration::from_secs(10);

fn pem(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/internal-tls")
        .join(format!("{name}.pem"))
}

struct Server {
    address: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<ShutdownOutcome>,
}

impl Server {
    async fn start(adjust: impl FnOnce(ServerConfig) -> ServerConfig) -> Self {
        let config = ServerConfig::default()
            .with_metrics_enabled(true)
            .with_tls(pem("n1"), pem("n1-key"))
            .unwrap();
        let config = adjust(config);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let lifecycle = Lifecycle::new();
        let app = knotrel_server::router_with_lifecycle(config.clone(), lifecycle.clone());
        let task = tokio::spawn(async move {
            knotrel_server::serve(listener, app, &config, &lifecycle, async {
                let _ = stopped.await;
            })
            .await
        });
        Self {
            address,
            stop,
            task,
        }
    }

    async fn stop(self) -> ShutdownOutcome {
        self.stop.send(()).unwrap();
        timeout(STEP, self.task).await.unwrap().unwrap()
    }

    async fn tcp(&self) -> TcpStream {
        TcpStream::connect(self.address).await.unwrap()
    }

    /// A TLS connection of a client that trusts `ca` and expects the server
    /// to be `name`.
    async fn connect_as(
        &self,
        ca: &str,
        name: &'static str,
        versions: &[&'static SupportedProtocolVersion],
    ) -> std::io::Result<TlsStream<TcpStream>> {
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from_pem_file(pem(ca)).unwrap())
            .unwrap();
        #[expect(deprecated, reason = "the provider the server uses")]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut config = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(versions)
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        TlsConnector::from(Arc::new(config))
            .connect(ServerName::try_from(name).unwrap(), self.tcp().await)
            .await
    }

    async fn connect(&self) -> TlsStream<TcpStream> {
        self.connect_as("ca", "n1.knotrel.test", &[&version::TLS13])
            .await
            .unwrap()
    }
}

/// Sends one request and reads its whole answer: the status and the body.
async fn request(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    method: &str,
    path: &str,
    body: &str,
) -> (u16, String) {
    let head = format!(
        "{method} {path} HTTP/1.1\r\nhost: n1.knotrel.test\r\n\
         content-type: application/json\r\ncontent-length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    timeout(STEP, answer(stream)).await.unwrap()
}

async fn answer(stream: &mut (impl AsyncRead + Unpin)) -> (u16, String) {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await.unwrap());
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
    stream.read_exact(&mut body).await.unwrap();
    (status, String::from_utf8(body).unwrap())
}

/// The value of an unlabelled metric.
async fn metric(server: &Server, name: &str) -> u64 {
    let (status, text) = request(&mut server.connect().await, "GET", "/metrics", "").await;
    assert_eq!(status, 200);
    text.lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))
        .unwrap_or_else(|| panic!("no {name} in {text}"))
        .parse()
        .unwrap()
}

/// Reads until the server closes the connection; returns what it sent.
async fn closed(stream: &mut (impl AsyncRead + Unpin)) -> Vec<u8> {
    let mut sent = Vec::new();
    // A reset instead of an orderly end is a close too.
    let _ = timeout(STEP, stream.read_to_end(&mut sent)).await.unwrap();
    sent
}

#[tokio::test]
async fn both_tls_versions_serve_the_api_on_a_kept_alive_connection() {
    let server = Server::start(|config| config).await;
    for (index, version) in [&version::TLS12, &version::TLS13].into_iter().enumerate() {
        let mut stream = server
            .connect_as("ca", "n1.knotrel.test", &[version])
            .await
            .unwrap();
        let session = stream.get_ref().1;
        assert_eq!(session.protocol_version(), Some(version.version));
        assert_eq!(session.alpn_protocol(), Some(&b"http/1.1"[..]));
        assert_eq!(request(&mut stream, "GET", "/health", "").await.0, 200);
        assert_eq!(request(&mut stream, "GET", "/ready", "").await.0, 200);
        // A body of many TLS records.
        let operations: Vec<String> = (0..1000)
            .map(|node| {
                let node = 1000 * index + node;
                format!(r#"{{"op":"add_node","node":"{node}"}}"#)
            })
            .collect();
        let body = format!(r#"{{"operations":[{}]}}"#, operations.join(","));
        let (status, answer) = request(&mut stream, "POST", "/v1/batch", &body).await;
        assert_eq!(status, 200, "{answer}");
        let (_, stats) = request(&mut stream, "GET", "/v1/stats", "").await;
        assert!(
            stats.contains(&format!(r#""node_count":{},"#, 1000 * (index + 1))),
            "{stats}"
        );
    }
    assert_eq!(server.stop().await, ShutdownOutcome::Drained);
}

#[tokio::test]
async fn a_client_that_does_not_trust_the_certificate_gives_up() {
    let server = Server::start(|config| config).await;
    for (ca, name) in [("ca2", "n1.knotrel.test"), ("ca", "n2.knotrel.test")] {
        let error = server.connect_as(ca, name, &[&version::TLS13]).await;
        assert_eq!(
            error.unwrap_err().kind(),
            std::io::ErrorKind::InvalidData,
            "{ca} {name}"
        );
    }
}

#[tokio::test]
async fn plain_http_is_never_answered() {
    let server = Server::start(|config| config).await;
    assert_eq!(
        metric(&server, "knotrel_tls_handshake_failures_total").await,
        0
    );
    let mut plain = server.tcp().await;
    plain
        .write_all(b"GET /health HTTP/1.1\r\nhost: n1.knotrel.test\r\n\r\n")
        .await
        .unwrap();
    let sent = closed(&mut plain).await;
    assert!(!sent.starts_with(b"HTTP"), "{sent:?}");
    assert_eq!(
        metric(&server, "knotrel_tls_handshake_failures_total").await,
        1
    );
}

#[tokio::test]
async fn a_silent_client_is_closed_in_time_and_blocks_nobody() {
    let limit = Duration::from_millis(300);
    let server = Server::start(|config| config.with_header_read_timeout(limit).unwrap()).await;
    let mut silent = server.tcp().await;
    assert_eq!(
        request(&mut server.connect().await, "GET", "/health", "")
            .await
            .0,
        200
    );
    assert!(closed(&mut silent).await.is_empty());
    assert_eq!(
        metric(&server, "knotrel_tls_handshake_failures_total").await,
        1
    );
}

#[tokio::test]
async fn a_connection_beyond_the_limit_is_closed_without_an_answer() {
    let server = Server::start(|config| config.with_max_connections(1).unwrap()).await;
    let mut first = server.connect().await;
    assert_eq!(request(&mut first, "GET", "/health", "").await.0, 200);
    assert!(closed(&mut server.tcp().await).await.is_empty());
    assert_eq!(request(&mut first, "GET", "/health", "").await.0, 200);
}

#[tokio::test]
async fn a_drain_answers_the_request_in_progress_and_drops_open_handshakes() {
    let server = Server::start(|config| config).await;
    let mut handshaking = server.tcp().await;
    let mut idle = server.connect().await;
    assert_eq!(request(&mut idle, "GET", "/health", "").await.0, 200);
    let mut busy = server.connect().await;
    let body = r#"{"operations":[{"op":"add_node","node":"1"}]}"#;
    let head = format!(
        "POST /v1/batch HTTP/1.1\r\nhost: n1.knotrel.test\r\n\
         content-type: application/json\r\nexpect: 100-continue\r\ncontent-length: {}\r\n\r\n",
        body.len()
    );
    busy.write_all(head.as_bytes()).await.unwrap();
    // The interim answer shows that the request was admitted.
    let mut interim = [0; 25];
    timeout(STEP, busy.read_exact(&mut interim))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");

    let finish = async {
        // Both are closed by the drain, not by the 30 s limits.
        assert!(closed(&mut idle).await.is_empty());
        assert!(closed(&mut handshaking).await.is_empty());
        busy.write_all(body.as_bytes()).await.unwrap();
        timeout(STEP, answer(&mut busy)).await.unwrap()
    };
    let (outcome, (status, text)) = tokio::join!(server.stop(), finish);
    assert_eq!(status, 200, "{text}");
    assert_eq!(outcome, ShutdownOutcome::Drained);
}
