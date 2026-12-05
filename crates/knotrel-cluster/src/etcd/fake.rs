//! A scripted HTTPS server for unit tests of the transport and of the
//! paths a real etcd does not take on demand (broken answers, closed
//! connections, endless conflicts). It speaks just enough HTTP/1.1: one
//! request at a time per connection, bodies sized by `Content-Length`.

use std::path::PathBuf;
use std::sync::Arc;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

/// How the server answers one request.
pub(super) enum Reply {
    /// A complete answer with this status and body.
    Json(u16, String),
    /// A complete answer, then the connection is closed.
    JsonThenClose(u16, String),
    /// Close the connection without answering.
    Close,
    /// Announce a longer body than is sent, then close.
    Truncated,
    /// Never answer (the connection stays open).
    Hang,
    /// A chunked answer of these chunks, then close without the last chunk.
    Chunks(Vec<String>),
}

/// The path of a test certificate file.
pub(super) fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/tls")
        .join(name)
}

/// Starts a server answering with `handler(path, body)` and returns its
/// `https://127.0.0.1:port` endpoint.
pub(super) async fn serve(handler: impl Fn(&str, &str) -> Reply + Send + Sync + 'static) -> String {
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
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(tcp).await else {
                    return;
                };
                while let Some((path, body)) = read_request(&mut tls).await {
                    let (bytes, close) = match handler(&path, &body) {
                        Reply::Json(status, body) => (answer(status, &body), false),
                        Reply::JsonThenClose(status, body) => (answer(status, &body), true),
                        Reply::Close => return,
                        Reply::Truncated => (
                            b"HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\n{}".to_vec(),
                            true,
                        ),
                        Reply::Hang => {
                            std::future::pending::<()>().await;
                            return;
                        }
                        Reply::Chunks(chunks) => {
                            let mut bytes =
                                b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n".to_vec();
                            for chunk in chunks {
                                bytes.extend(format!("{:x}\r\n{chunk}\r\n", chunk.len()).bytes());
                            }
                            (bytes, true)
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
    format!("https://127.0.0.1:{port}")
}

fn answer(status: u16, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

/// Reads one request: its path and body, or `None` at the end.
async fn read_request(stream: &mut (impl AsyncReadExt + Unpin)) -> Option<(String, String)> {
    let mut data = Vec::new();
    let mut buffer = [0_u8; 4096];
    let head_end = loop {
        if let Some(end) = data.windows(4).position(|window| window == b"\r\n\r\n") {
            break end + 4;
        }
        let read = stream
            .read(&mut buffer)
            .await
            .ok()
            .filter(|read| *read > 0)?;
        data.extend_from_slice(&buffer[..read]);
    };
    let head = String::from_utf8_lossy(&data[..head_end]).to_lowercase();
    let path = head.split_whitespace().nth(1)?.to_owned();
    let length: usize = head
        .lines()
        .find_map(|line| line.strip_prefix("content-length:"))
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(0);
    while data.len() < head_end + length {
        let read = stream
            .read(&mut buffer)
            .await
            .ok()
            .filter(|read| *read > 0)?;
        data.extend_from_slice(&buffer[..read]);
    }
    let body = String::from_utf8_lossy(&data[head_end..head_end + length]).into_owned();
    Some((path, body))
}
