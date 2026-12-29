//! TLS, the https-to-http rule, and secrets kept out of `Debug` and logs,
//! on scripted nodes (simulated transport).

mod support;

use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::Full;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use knotrel_client::{
    Batch, Client, Credentials, Error, GraphId, IdempotencyKey, Operation, RoutingErrorKind,
    TransportErrorKind,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use support::{Reply, changed, node, not_owned, resource};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

fn fixture(name: &str) -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/tls")
        .join(name)
}

/// An `https://localhost:port` node answering every request with `status`
/// and `body`, or, with `handshake` off, one that accepts TCP and never
/// answers.
async fn https_node(status: u16, body: String, handshake: bool) -> String {
    let chain = CertificateDer::pem_file_iter(fixture("server.pem"))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_file(fixture("server-key.pem")).unwrap();
    #[expect(deprecated, reason = "the client's provider")]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            if !handshake {
                held.push(tcp);
                continue;
            }
            let (acceptor, body) = (acceptor.clone(), body.clone());
            tokio::spawn(async move {
                let Ok(tls) = acceptor.accept(tcp).await else {
                    return;
                };
                let service = service_fn(move |_: Request<hyper::body::Incoming>| {
                    let body = body.clone();
                    async move {
                        let response = Response::builder()
                            .status(status)
                            .body(Full::new(Bytes::from(body)))
                            .unwrap();
                        Ok::<_, std::convert::Infallible>(response)
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(tls), service)
                    .await;
            });
        }
    });
    format!("https://localhost:{port}")
}

const INFO: &str = r#"{"engine":"compact-bfs","experimental":false,"max_pending_jobs":32,
    "max_body_bytes":1048576,"max_batch_operations":1024,"max_nodes":null,"max_edges":null}"#;

#[tokio::test]
async fn https_endpoints_use_the_configured_authorities() {
    let url = https_node(200, INFO.to_owned(), true).await;
    let ca = std::fs::read(fixture("ca.pem")).unwrap();
    let client = Client::builder()
        .endpoint(&url)
        .unwrap()
        .add_root_certificates_pem(&ca)
        .build()
        .unwrap();
    assert_eq!(client.info().await.unwrap().engine, "compact-bfs");

    // The operating system does not trust the test authority.
    let error = Client::new(&url).unwrap().info().await.unwrap_err();
    assert!(
        matches!(&error, Error::Transport(t) if t.kind == TransportErrorKind::Tls && !t.sent),
        "{error:?}"
    );
    // The certificate also names 127.0.0.1.
    let by_ip = url.replace("localhost", "127.0.0.1");
    let ip_client = Client::builder()
        .endpoint(&by_ip)
        .unwrap()
        .add_root_certificates_pem(&ca)
        .build()
        .unwrap();
    assert!(ip_client.info().await.is_ok());

    assert!(
        Client::builder()
            .endpoint(&url)
            .unwrap()
            .add_root_certificates_pem(b"no certificate here")
            .build()
            .is_err()
    );
}

#[test]
fn an_unusable_client_certificate_fails_the_build() {
    let read = |name: &str| std::fs::read(fixture(name)).unwrap();
    let (cert, key) = (read("server.pem"), read("server-key.pem"));
    let build = |cert: &[u8], key: &[u8]| {
        Client::builder()
            .endpoint("https://localhost:1")
            .unwrap()
            .client_certificate_pem(cert, key)
            .build()
    };
    let client = build(&cert, &key).unwrap();
    let text = format!("{client:?}");
    assert!(
        !text.contains("PRIVATE") && !text.contains("BEGIN"),
        "{text}"
    );
    for (cert, key, detail) in [
        (&b""[..], &key[..], "holds no certificate"),
        (&cert[..], &b"secret"[..], "not a PEM private key"),
        (&read("ca.pem")[..], &key[..], "unusable client certificate"),
    ] {
        let error = build(cert, key).unwrap_err().to_string();
        assert!(
            error.contains(detail) && !error.contains("secret"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn opening_a_connection_is_bounded() {
    let url = https_node(200, INFO.to_owned(), false).await;
    let ca = std::fs::read(fixture("ca.pem")).unwrap();
    let connect_bound = Client::builder()
        .endpoint(&url)
        .unwrap()
        .add_root_certificates_pem(&ca)
        .connect_timeout(Duration::from_millis(200))
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap();
    let error = connect_bound.info().await.unwrap_err();
    assert!(
        matches!(&error, Error::Transport(t) if t.kind == TransportErrorKind::Connect && !t.sent),
        "{error:?}"
    );

    let deadline_bound = Client::builder()
        .endpoint(&url)
        .unwrap()
        .add_root_certificates_pem(&ca)
        .timeout(Duration::from_millis(200))
        .build()
        .unwrap();
    let error = deadline_bound.default_graph().link(1, 2).await.unwrap_err();
    // Nothing was sent, so even a write applied nothing.
    assert!(
        matches!(&error, Error::Transport(t) if t.kind == TransportErrorKind::Timeout && !t.sent),
        "{error:?}"
    );
}

#[tokio::test]
async fn an_https_hint_never_leads_to_http() {
    let plain = node(|_, _| changed()).await;
    let body = serde_json::json!({"result": "error", "code": "graph_not_owned", "message": "m",
        "owner": {"node": "n2", "url": plain.url, "epoch": "1"}});
    let secure = https_node(421, body.to_string(), true).await;
    let ca = std::fs::read(fixture("ca.pem")).unwrap();
    let client = Client::builder()
        .endpoint(&secure)
        .unwrap()
        .trusted_endpoint(&plain.url)
        .unwrap()
        .add_root_certificates_pem(&ca)
        .credentials(Credentials::bearer("t0ken"))
        .build()
        .unwrap();
    let batch = Batch::new([Operation::Link {
        source: 1,
        target: 2,
    }]);
    let error = client
        .graph(GraphId::new("g_1").unwrap())
        .batch(&batch)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::Routing(r) if r.kind == RoutingErrorKind::Downgrade),
        "{error:?}"
    );
    support::settle().await;
    assert_eq!(plain.connections(), 0);
}

/// A writer that keeps everything written to it.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Self;

    fn make_writer(&'a self) -> Self {
        self.clone()
    }
}

#[tokio::test]
async fn secrets_stay_out_of_debug_and_logs() {
    let captured = Captured::default();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(captured.clone())
            .with_max_level(tracing::Level::TRACE)
            .finish(),
    );
    let owner = node(|seen, n| match (seen.method.as_str(), n) {
        ("POST", 0) => Reply::Drop,
        ("GET", _) => resource("g_1", "durable"),
        _ => changed(),
    })
    .await;
    let owner_url = owner.url.clone();
    let outsider = node(|_, _| changed()).await;
    let outsider_url = outsider.url.clone();
    let entry = node(move |seen, _| {
        if seen.path.contains("g_2") {
            not_owned("n9", &outsider_url, 1)
        } else {
            not_owned("n2", &owner_url, 1)
        }
    })
    .await;
    let client = Client::builder()
        .endpoint(&entry.url)
        .unwrap()
        .trusted_endpoint(&owner.url)
        .unwrap()
        .credentials(Credentials::basic("app", "pa55word-secret"))
        .header("x-api-key", "api-key-secret")
        .unwrap()
        .build()
        .unwrap();
    let shown = format!("{client:?}");
    for secret in ["pa55word-secret", "api-key-secret", "cGE1NXdvcmQ"] {
        assert!(!shown.contains(secret), "{shown}");
    }
    assert!(shown.contains("<redacted>"), "{shown}");

    // A hint followed, a lost answer, a durability lookup, a resend, a hint
    // refused and a moving graph: every log event of the client.
    let batch = Batch::new([Operation::Link {
        source: 987_654_321,
        target: 123_456_789,
    }])
    .with_idempotency_key(IdempotencyKey::new("idem-key-value").unwrap());
    client
        .graph(GraphId::new("g_1").unwrap())
        .batch(&batch)
        .await
        .unwrap();
    let refused = client
        .graph(GraphId::new("g_2").unwrap())
        .batch(&batch)
        .await;
    assert!(matches!(refused, Err(Error::Routing(_))));
    let moving = node(|_, n| {
        if n == 0 {
            Reply::JsonWith(
                503,
                serde_json::json!({"result": "error", "code": "graph_moving", "message": "m"}),
                vec![("retry-after", "0".to_owned())],
            )
        } else {
            changed()
        }
    })
    .await;
    Client::new(&moving.url)
        .unwrap()
        .graph(GraphId::new("g_3").unwrap())
        .batch(&batch)
        .await
        .unwrap();

    // A drain: the entry hints at a node that is shutting down, which is
    // also the next endpoint, so the one after it answers.
    let draining = node(|_, _| {
        Reply::Json(
            503,
            serde_json::json!({"result": "error", "code": "shutting_down", "message": "m"}),
        )
    })
    .await;
    let draining_url = draining.url.clone();
    let hinting = node(move |_, _| not_owned("n1", &draining_url, 1)).await;
    let serving = node(|_, _| changed()).await;
    Client::builder()
        .endpoint(&hinting.url)
        .unwrap()
        .endpoint(&draining.url)
        .unwrap()
        .endpoint(&serving.url)
        .unwrap()
        .credentials(Credentials::basic("app", "pa55word-secret"))
        .build()
        .unwrap()
        .graph(GraphId::new("g_4").unwrap())
        .batch(&batch)
        .await
        .unwrap();
    assert_eq!(
        (
            hinting.seen().len(),
            draining.seen().len(),
            serving.seen().len()
        ),
        (1, 1, 1)
    );

    let logs = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    assert!(logs.contains("following an owner hint"), "{logs}");
    assert!(logs.contains("resending a write"), "{logs}");
    assert!(logs.contains("owner hint not followed"), "{logs}");
    assert!(logs.contains("the graph is moving"), "{logs}");
    assert!(logs.contains("the node is shutting down"), "{logs}");
    for secret in [
        "pa55word-secret",
        "api-key-secret",
        "cGE1NXdvcmQ",
        "Basic ",
        "987654321",
        "idem-key-value",
    ] {
        assert!(!logs.contains(secret), "{secret} in {logs}");
    }
}
