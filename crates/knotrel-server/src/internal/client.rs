//! The client of other nodes' internal listeners.
//!
//! The internal network authenticates and encrypts the channel (a service
//! mesh, an encrypted overlay: conditions of a supported deployment,
//! [ADR 0029] decision 3), so the client speaks plain HTTP/1.1 to the
//! registered `http://host:port` internal URL of the node it asks. An
//! `https://` URL is refused: a TLS client for the internal listener is
//! planned (#223).
//!
//! Each request uses a connection of its own, closed after the answer. The
//! caller bounds the whole exchange with its own timeout.
//!
//! [ADR 0029]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md

use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Limited};
use hyper::StatusCode;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;

/// The largest error answer read, whatever the caller's limit for a
/// successful one.
pub(crate) const MAX_ERROR_BODY: usize = 64 * 1024;

/// A failure to exchange a request with a node: no connection, a broken
/// connection, an invalid answer or one over its limit.
pub(crate) type TransportError = Box<dyn std::error::Error + Send + Sync>;

/// The node's client of other nodes' internal listeners, shared by planned
/// moves and backup discovery. Cheap to clone.
#[derive(Clone, Debug, Default)]
pub(crate) struct InternalClient {
    _private: (),
}

/// Another node's internal listener, as [`InternalClient::peer`] parsed it
/// from the node's registered internal URL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Peer {
    /// `host:port`, as the URL names it.
    authority: String,
}

impl Peer {
    /// `host:port` of the listener, for logs and errors.
    pub(crate) fn authority(&self) -> &str {
        &self.authority
    }
}

impl InternalClient {
    /// The client of a node whose internal traffic is plain HTTP.
    pub(crate) fn plain() -> Self {
        Self::default()
    }

    /// The listener at `internal_url`, a node's registered internal URL: an
    /// `http://host:port` origin.
    ///
    /// # Errors
    ///
    /// Why the URL cannot be used: it is not an `http://` origin (an
    /// `https://` URL is planned, #223).
    pub(crate) fn peer(&self, internal_url: &str) -> Result<Peer, String> {
        internal_url
            .strip_prefix("http://")
            .map(|rest| rest.trim_end_matches('/'))
            .filter(|rest| !rest.is_empty() && !rest.contains('/'))
            .map(|authority| Peer {
                authority: authority.to_owned(),
            })
            .ok_or_else(|| {
                format!(
                    "the internal URL {internal_url} is not an http:// origin \
                     (a TLS client for the internal listener is planned)"
                )
            })
    }

    /// Sends `method` `path` (with its query) and `headers` to `peer` on a
    /// connection of its own, and returns the answer's status and body. A
    /// successful answer's body is read up to `limit` bytes, any other up
    /// to [`MAX_ERROR_BODY`].
    ///
    /// # Errors
    ///
    /// The [`TransportError`] of a connection that failed or broke, an
    /// invalid answer, or a body over its limit.
    pub(crate) async fn send(
        &self,
        peer: &Peer,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        limit: usize,
    ) -> Result<(StatusCode, Bytes), TransportError> {
        let tcp = TcpStream::connect(&peer.authority).await?;
        let _ = tcp.set_nodelay(true);
        let (mut sender, connection) = http1::handshake(TokioIo::new(tcp)).await?;
        tokio::spawn(async move {
            // The connection ends with the sender or when the node closes it.
            let _ = connection.await;
        });
        let mut request = hyper::Request::builder()
            .method(method)
            .uri(path)
            .header(hyper::header::HOST, &peer.authority);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = sender
            .send_request(request.body(Empty::<Bytes>::new())?)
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

    #[test]
    fn only_http_origins_are_peers() {
        let client = InternalClient::plain();
        let peer = client.peer("http://10.0.0.1:7000/").unwrap();
        assert_eq!(peer.authority(), "10.0.0.1:7000");
        assert_eq!(
            client.peer("http://[fd00::1]:7000").unwrap().authority(),
            "[fd00::1]:7000"
        );
        for url in [
            "https://n1.example:7000",
            "http://",
            "http://n1.example:7000/path",
            "n1.example:7000",
        ] {
            let error = client.peer(url).unwrap_err();
            assert!(error.contains("not an http:// origin"), "{url}: {error}");
        }
    }
}
