//! A scripted HTTPS server for unit tests of the transport and of the
//! paths a real etcd does not take on demand (broken answers, closed
//! connections, endless conflicts). It speaks just enough HTTP/1.1: one
//! request at a time per connection, bodies sized by `Content-Length`.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

/// How the server answers one request.
#[derive(Clone)]
pub(super) enum Reply {
    /// A complete answer with this status and body.
    Json(u16, String),
    /// A complete answer, then the connection is closed.
    JsonThenClose(u16, String),
    /// Close the connection without answering.
    Close,
    /// Announce a longer body than is sent, then close.
    Truncated,
    /// Never answer (the connection stays open until the client closes it).
    Hang,
    /// A complete 200 answer with this body, after this delay.
    After(std::time::Duration, String),
    /// A chunked answer of these chunks, then close without the last chunk.
    Chunks(Vec<String>),
    /// A chunked answer of these chunks, then silence: the connection
    /// stays open, as on a watch whose member stops answering.
    ChunksThenHang(Vec<String>),
}

/// Starts a listener that accepts TCP connections and then never reads or
/// writes, as a cut-off member behind a proxy does, and returns its
/// `https://127.0.0.1:port` endpoint. Connections stay open until the
/// client closes them.
pub(super) async fn serve_silent() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((tcp, _)) = listener.accept().await {
            held.push(tcp);
        }
    });
    format!("https://127.0.0.1:{port}")
}

/// The path of a test certificate file.
pub(super) fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/tls")
        .join(name)
}

/// The TLS connections a server holds open: now, and at most at once.
#[derive(Debug, Default)]
pub(super) struct Gauge {
    open: AtomicUsize,
    peak: AtomicUsize,
}

impl Gauge {
    /// The most connections open at once so far.
    pub(super) fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }

    fn opened(&self) {
        let open = self.open.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(open, Ordering::SeqCst);
    }

    fn closed(&self) {
        self.open.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Starts a server answering with `handler(path, body)` and returns its
/// `https://127.0.0.1:port` endpoint.
pub(super) async fn serve(handler: impl Fn(&str, &str) -> Reply + Send + Sync + 'static) -> String {
    serve_gauged(handler).await.0
}

/// [`serve`], with the gauge of the connections it holds open.
pub(super) async fn serve_gauged(
    handler: impl Fn(&str, &str) -> Reply + Send + Sync + 'static,
) -> (String, Arc<Gauge>) {
    serve_inner(move |path, body, _| handler(path, body)).await
}

/// [`serve`], with the request's `Authorization` header passed to
/// `handler(path, body, token)`.
pub(super) async fn serve_with_token(
    handler: impl Fn(&str, &str, Option<&str>) -> Reply + Send + Sync + 'static,
) -> String {
    serve_inner(handler).await.0
}

async fn serve_inner(
    handler: impl Fn(&str, &str, Option<&str>) -> Reply + Send + Sync + 'static,
) -> (String, Arc<Gauge>) {
    let chain = CertificateDer::pem_file_iter(fixture("server.pem"))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_file(fixture("server-key.pem")).unwrap();
    #[expect(deprecated, reason = "the same provider as the client")]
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
    let handler = Arc::new(handler);
    let gauge = Arc::new(Gauge::default());
    let connections = Arc::clone(&gauge);
    tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            let acceptor = acceptor.clone();
            let handler = Arc::clone(&handler);
            let gauge = Arc::clone(&connections);
            tokio::spawn(async move {
                // A client that gives up during the handshake ends here.
                let Ok(mut tls) = acceptor.accept(tcp).await else {
                    return;
                };
                gauge.opened();
                let _closed = Closed(&gauge);
                while let Some((path, body, token)) = read_request(&mut tls).await {
                    let (bytes, close) = match handler(&path, &body, token.as_deref()) {
                        Reply::Json(status, body) => (answer(status, &body), false),
                        Reply::JsonThenClose(status, body) => (answer(status, &body), true),
                        Reply::Close => return,
                        Reply::Truncated => (
                            b"HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\n{}".to_vec(),
                            true,
                        ),
                        // Until the client closes the connection.
                        Reply::Hang => {
                            let mut byte = [0_u8; 1];
                            while tls.read(&mut byte).await.is_ok_and(|read| read > 0) {}
                            return;
                        }
                        Reply::After(delay, body) => {
                            tokio::time::sleep(delay).await;
                            (answer(200, &body), false)
                        }
                        Reply::Chunks(chunks) => (chunked(&chunks), true),
                        Reply::ChunksThenHang(chunks) => {
                            if tls.write_all(&chunked(&chunks)).await.is_err() {
                                return;
                            }
                            let mut byte = [0_u8; 1];
                            while tls.read(&mut byte).await.is_ok_and(|read| read > 0) {}
                            return;
                        }
                    };
                    if tls.write_all(&bytes).await.is_err() || close {
                        let _ = tls.shutdown().await;
                        return;
                    }
                }
            });
        }
    });
    (format!("https://127.0.0.1:{port}"), gauge)
}

/// Counts a connection's end when dropped.
struct Closed<'a>(&'a Gauge);

impl Drop for Closed<'_> {
    fn drop(&mut self) {
        self.0.closed();
    }
}

/// The head of a chunked 200 answer and these chunks, without the last
/// (empty) chunk.
fn chunked(chunks: &[String]) -> Vec<u8> {
    let mut bytes = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n".to_vec();
    for chunk in chunks {
        bytes.extend(format!("{:x}\r\n{chunk}\r\n", chunk.len()).bytes());
    }
    bytes
}

fn answer(status: u16, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

/// A request: its path, body and `Authorization` header.
type Request = (String, String, Option<String>);

/// Reads one request, or `None` at the end.
async fn read_request(stream: &mut (impl AsyncReadExt + Unpin)) -> Option<Request> {
    let mut data = Vec::new();
    let mut buffer = [0_u8; 4096];
    loop {
        if let Some(end) = data.windows(4).position(|window| window == b"\r\n\r\n") {
            let head_end = end + 4;
            let original = String::from_utf8_lossy(&data[..head_end]).into_owned();
            let head = original.to_lowercase();
            let length: usize = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .and_then(|value| value.trim().parse().ok())
                .unwrap_or(0);
            if data.len() >= head_end + length {
                let path = head.split_whitespace().nth(1)?.to_owned();
                let body = String::from_utf8_lossy(&data[head_end..head_end + length]);
                let token = original.lines().find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("authorization")
                        .then(|| value.trim().to_owned())
                });
                return Some((path, body.into_owned(), token));
            }
        }
        let read = stream
            .read(&mut buffer)
            .await
            .ok()
            .filter(|read| *read > 0)?;
        data.extend_from_slice(&buffer[..read]);
    }
}
