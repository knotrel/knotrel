//! The destination's transport to a source's internal listener, over
//! HTTP/1.1 ([ADR 0029]), through the node's shared
//! [`InternalClient`].
//!
//! The peer speaks to the source's registered internal URL. Each request
//! uses its own connection and is bounded by a timeout; a record chunk's
//! body is read up to [`CHUNK_BYTES`] plus the largest record the log
//! accepts.
//!
//! [ADR 0029]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md

use std::time::Duration;

use bytes::Bytes;
use knotrel_cluster::{BoxFuture, TransferRequest};
use knotrel_storage::wal::{CommitPosition, DEFAULT_MAX_RECORD_BYTES};

use super::listener::{
    DESTINATION_HEADER, EPOCH_HEADER, REVISION_HEADER, STEP_KID_HEADER, STEP_SIGNATURE_HEADER,
    TOKEN_HEADER,
};
use super::transfer::{CHUNK_BYTES, PeerError, TransferPeer};
use crate::internal::{InternalClient, Peer};

/// How long one request may take, connection included.
pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// The largest record chunk body read: a chunk ends after the record that
/// reaches [`CHUNK_BYTES`].
const MAX_CHUNK_BODY: usize = (CHUNK_BYTES + DEFAULT_MAX_RECORD_BYTES as u64 + (1 << 20)) as usize;

/// The largest open or cutover answer read.
const MAX_SMALL_BODY: usize = 64 * 1024;

/// The transport of one migration to its source's internal listener.
pub(crate) struct HttpPeer {
    client: InternalClient,
    /// The source's internal listener.
    source: Peer,
    request: TransferRequest,
    timeout: Duration,
}

impl std::fmt::Debug for HttpPeer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The request carries the transfer token.
        f.debug_struct("HttpPeer")
            .field("source", &self.source)
            .field("graph", &self.request.graph)
            .finish_non_exhaustive()
    }
}

impl HttpPeer {
    /// The transport, through `client`, to the internal listener of node
    /// `source` at `internal_url` (its registered internal URL) for
    /// `request`.
    ///
    /// # Errors
    ///
    /// [`PeerError::Unavailable`] for a URL the client cannot use
    /// ([`InternalClient::peer`]).
    pub(crate) fn new(
        client: &InternalClient,
        source: &knotrel_cluster::ClusterNodeId,
        internal_url: &str,
        request: TransferRequest,
    ) -> Result<Self, PeerError> {
        let source = client
            .peer(source, internal_url)
            .map_err(PeerError::Unavailable)?;
        Ok(Self {
            client: client.clone(),
            source,
            request,
            timeout: REQUEST_TIMEOUT,
        })
    }

    /// A plain HTTP transport to the source at `internal_url` (tests only).
    #[cfg(test)]
    pub(crate) fn plain_for_test(
        internal_url: &str,
        request: TransferRequest,
    ) -> Result<Self, PeerError> {
        let source = knotrel_cluster::ClusterNodeId::new("source").expect("a valid identifier");
        Self::new(&InternalClient::plain(), &source, internal_url, request)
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
                self.source.authority(),
                self.timeout.as_millis()
            ))),
        }
    }

    async fn exchange(&self, method: &str, path: String, limit: usize) -> Result<Bytes, PeerError> {
        let (status, body) = self
            .round_trip(method, path, limit, &[])
            .await
            .map_err(|error| {
                PeerError::Unavailable(format!("{}: {error}", self.source.authority()))
            })?;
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
                self.source.authority()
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

    /// Asks the source to write step `step` (`begin`, `commit`, `abort` or
    /// `clear`) of this migration on control-plane layout 2, where only the
    /// source writes its migration record ([`super::via_source`]); a
    /// `revision` is the record's revision the step expects, and
    /// `signature` the destination's signature of the step (ADR 0052,
    /// proposed). Returns the answer's status and body, whatever the
    /// status.
    ///
    /// # Errors
    ///
    /// The transport's failure, or no answer within the request timeout:
    /// the request may or may not have been delivered.
    pub(crate) async fn coordinate(
        &self,
        step: knotrel_cluster::TransferStep,
        revision: Option<knotrel_cluster::Revision>,
        signature: &knotrel_cluster::TransferStepSignature,
    ) -> Result<(hyper::StatusCode, Bytes), String> {
        let revision = revision.map(|revision| revision.get().to_string());
        let signed = signature.signature_hex();
        let mut extra: Vec<(&str, &str)> = revision
            .iter()
            .map(|revision| (REVISION_HEADER, revision.as_str()))
            .collect();
        extra.push((STEP_KID_HEADER, signature.kid.as_str()));
        extra.push((STEP_SIGNATURE_HEADER, signed.as_str()));
        let path = self.path(&format!("/{step}"));
        let exchange = self.round_trip("POST", path, MAX_SMALL_BODY, &extra);
        match tokio::time::timeout(self.timeout, exchange).await {
            Ok(Ok(answer)) => Ok(answer),
            Ok(Err(error)) => Err(format!("{}: {error}", self.source.authority())),
            Err(_) => Err(format!(
                "no answer from {} within {} ms",
                self.source.authority(),
                self.timeout.as_millis()
            )),
        }
    }

    /// The decimal position named `field` in a JSON answer.
    fn position(&self, body: &[u8], field: &str) -> Result<CommitPosition, PeerError> {
        serde_json::from_slice::<serde_json::Value>(body)
            .ok()
            .and_then(|value| value[field].as_str()?.parse().ok())
            .map(CommitPosition::new)
            .ok_or_else(|| {
                PeerError::Unavailable(format!("invalid answer from {}", self.source.authority()))
            })
    }

    /// One request on a connection of its own, with the migration's
    /// headers: the answer's status and its body, read up to `limit` bytes
    /// (an error body up to a small limit).
    async fn round_trip(
        &self,
        method: &str,
        path: String,
        limit: usize,
        extra: &[(&str, &str)],
    ) -> Result<(hyper::StatusCode, Bytes), crate::internal::TransportError> {
        let epoch = self.request.epoch.get().to_string();
        let mut headers = vec![
            (EPOCH_HEADER, epoch.as_str()),
            (DESTINATION_HEADER, self.request.destination.as_str()),
            (TOKEN_HEADER, self.request.token.as_str()),
        ];
        headers.extend_from_slice(extra);
        self.client
            .send(&self.source, method, &path, &headers, limit)
            .await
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
