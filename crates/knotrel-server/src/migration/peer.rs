//! The destination's transport to a source's internal listener, over
//! HTTP/1.1 ([ADR 0029]).
//!
//! The internal network authenticates and encrypts the channel (a service
//! mesh, an encrypted overlay), so the peer speaks plain HTTP to the
//! source's registered internal URL. Startup refuses an `https://` internal
//! URL in cluster mode, and so does the peer: a TLS client for the internal
//! listener is planned (#223).
//!
//! Each request uses its own connection and is bounded by a timeout; a
//! record chunk's body is read up to [`CHUNK_BYTES`] plus the largest
//! record the log accepts.
//!
//! [ADR 0029]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md

use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Limited};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use knotrel_cluster::{BoxFuture, TransferRequest};
use knotrel_storage::wal::{CommitPosition, DEFAULT_MAX_RECORD_BYTES};
use tokio::net::TcpStream;

use super::listener::{DESTINATION_HEADER, EPOCH_HEADER, TOKEN_HEADER};
use super::transfer::{CHUNK_BYTES, PeerError, TransferPeer};

/// How long one request may take, connection included.
pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// The largest record chunk body read: a chunk ends after the record that
/// reaches [`CHUNK_BYTES`].
const MAX_CHUNK_BODY: usize = (CHUNK_BYTES + DEFAULT_MAX_RECORD_BYTES as u64 + (1 << 20)) as usize;

/// The largest error or open answer read.
const MAX_SMALL_BODY: usize = 64 * 1024;

/// The transport of one migration to its source's internal listener.
pub(crate) struct HttpPeer {
    /// `host:port` of the source's internal listener.
    authority: String,
    request: TransferRequest,
    timeout: Duration,
}

impl std::fmt::Debug for HttpPeer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The request carries the transfer token.
        f.debug_struct("HttpPeer")
            .field("authority", &self.authority)
            .field("graph", &self.request.graph)
            .finish_non_exhaustive()
    }
}

impl HttpPeer {
    /// The transport to the internal listener at `internal_url` (the
    /// source's registered `http://host:port` origin) for `request`.
    ///
    /// # Errors
    ///
    /// [`PeerError::Unavailable`] for an `https://` URL (planned) or a URL
    /// that is not an origin.
    pub(crate) fn new(internal_url: &str, request: TransferRequest) -> Result<Self, PeerError> {
        let authority = internal_url
            .strip_prefix("http://")
            .map(|rest| rest.trim_end_matches('/'))
            .filter(|rest| !rest.is_empty() && !rest.contains('/'))
            .ok_or_else(|| {
                PeerError::Unavailable(format!(
                    "the internal URL {internal_url} is not an http:// origin \
                     (a TLS client for the internal listener is planned)"
                ))
            })?;
        Ok(Self {
            authority: authority.to_owned(),
            request,
            timeout: REQUEST_TIMEOUT,
        })
    }

    /// The same transport with another request timeout.
    #[cfg(test)]
    pub(crate) fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// The request path for `suffix` of this migration's graph.
    fn path(&self, suffix: &str) -> String {
        let mut path = String::from("/internal/v1/transfers/");
        for byte in self.request.graph.as_str().bytes() {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
                path.push(char::from(byte));
            } else {
                path.push_str(&format!("%{byte:02X}"));
            }
        }
        path.push_str(suffix);
        path
    }

    /// Sends one request and returns the body of a successful answer.
    async fn send(&self, method: &str, path: String, limit: usize) -> Result<Bytes, PeerError> {
        match tokio::time::timeout(self.timeout, self.exchange(method, path, limit)).await {
            Ok(result) => result,
            Err(_) => Err(PeerError::Unavailable(format!(
                "no answer from {} within {} ms",
                self.authority,
                self.timeout.as_millis()
            ))),
        }
    }

    async fn exchange(&self, method: &str, path: String, limit: usize) -> Result<Bytes, PeerError> {
        let (status, body) = self
            .round_trip(method, path, limit)
            .await
            .map_err(|error| PeerError::Unavailable(format!("{}: {error}", self.authority)))?;
        if status.is_success() {
            return Ok(body);
        }
        let error = serde_json::from_slice::<serde_json::Value>(&body)
            .map(|value| value["error"].clone())
            .unwrap_or_default();
        let text = |name: &str| error[name].as_str().unwrap_or_default().to_owned();
        let code = text("code");
        Err(match code.as_str() {
            "transfer_refused" | "move_ended" => PeerError::Refused,
            "no_checkpoint" => PeerError::NoCheckpoint,
            "transfer_gap" => PeerError::Gap,
            "graph_not_movable" => PeerError::NotMovable(text("message")),
            _ => PeerError::Unavailable(format!(
                "{}: status {status}, error code {code:?}",
                self.authority
            )),
        })
    }

    /// Asks the source to cut its writes over
    /// ([`super::source::cut_over`]) and returns the final position P it
    /// recorded.
    ///
    /// # Errors
    ///
    /// [`PeerError::Refused`] if no open move matches, or the move ended
    /// (aborted, committed, or the source lost the graph);
    /// [`PeerError::Unavailable`] if the transport failed or P is not
    /// recorded yet: the destination observes the record, then retries.
    pub(crate) async fn cutover(&self) -> Result<CommitPosition, PeerError> {
        let body = self
            .send("POST", self.path("/cutover"), MAX_SMALL_BODY)
            .await?;
        self.position(&body, "cutover_position")
    }

    /// The image of snapshot P of a `source_managed` graph, once P is
    /// recorded ([`super::image`]).
    ///
    /// # Errors
    ///
    /// [`PeerError::Refused`] if no open move matches, or P is not recorded;
    /// [`PeerError::Unavailable`] if the transport or the source failed.
    pub(crate) async fn image(&self) -> Result<Vec<u8>, PeerError> {
        // An image is the whole graph: its size is the graph's.
        let body = self.send("GET", self.path("/image"), usize::MAX).await?;
        Ok(body.to_vec())
    }

    /// The decimal position named `field` in a JSON answer.
    fn position(&self, body: &[u8], field: &str) -> Result<CommitPosition, PeerError> {
        serde_json::from_slice::<serde_json::Value>(body)
            .ok()
            .and_then(|value| value[field].as_str()?.parse().ok())
            .map(CommitPosition::new)
            .ok_or_else(|| {
                PeerError::Unavailable(format!("invalid answer from {}", self.authority))
            })
    }

    /// One request on a connection of its own: the answer's status and its
    /// body, read up to `limit` bytes (an error body up to a small limit).
    async fn round_trip(
        &self,
        method: &str,
        path: String,
        limit: usize,
    ) -> Result<(hyper::StatusCode, Bytes), Box<dyn std::error::Error + Send + Sync>> {
        let tcp = TcpStream::connect(&self.authority).await?;
        let _ = tcp.set_nodelay(true);
        let (mut sender, connection) = http1::handshake(TokioIo::new(tcp)).await?;
        tokio::spawn(async move {
            // The connection ends with the sender or when the source closes it.
            let _ = connection.await;
        });
        let request = hyper::Request::builder()
            .method(method)
            .uri(path)
            .header(hyper::header::HOST, &self.authority)
            .header(EPOCH_HEADER, self.request.epoch.get().to_string())
            .header(DESTINATION_HEADER, self.request.destination.as_str())
            .header(TOKEN_HEADER, &self.request.token)
            .body(Empty::<Bytes>::new())?;
        let response = sender.send_request(request).await?;
        let status = response.status();
        let limit = if status.is_success() {
            limit
        } else {
            MAX_SMALL_BODY
        };
        let body = Limited::new(response.into_body(), limit).collect().await?;
        Ok((status, body.to_bytes()))
    }
}

impl TransferPeer for HttpPeer {
    fn open(&self) -> BoxFuture<'_, Result<CommitPosition, PeerError>> {
        Box::pin(async move {
            let body = self.send("POST", self.path(""), MAX_SMALL_BODY).await?;
            self.position(&body, "checkpoint_position")
        })
    }

    fn checkpoint(&self) -> BoxFuture<'_, Result<Vec<u8>, PeerError>> {
        Box::pin(async move {
            // A checkpoint is the whole graph: its size is the graph's.
            let body = self
                .send("GET", self.path("/checkpoint"), usize::MAX)
                .await?;
            Ok(body.to_vec())
        })
    }

    fn records(
        &self,
        after: CommitPosition,
        up_to: Option<CommitPosition>,
        max_bytes: u64,
    ) -> BoxFuture<'_, Result<Vec<u8>, PeerError>> {
        Box::pin(async move {
            let mut query = format!("/records?after={}&max_bytes={max_bytes}", after.get());
            if let Some(up_to) = up_to {
                query.push_str(&format!("&up_to={}", up_to.get()));
            }
            let body = self.send("GET", self.path(&query), MAX_CHUNK_BODY).await?;
            Ok(body.to_vec())
        })
    }
}
