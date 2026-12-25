//! Watches over etcd's streamed `/v3/watch` answers.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use http_body_util::BodyExt;
use hyper::body::Incoming;
use serde_json::Value as Json;

use crate::error::ControlPlaneError;
use crate::ids::{LeaseId, Revision};
use crate::model::{Change, Versioned, WatchEvent, WatchScope};
use crate::plane::{BoxFuture, ControlPlaneResult, Watcher};

use super::auth::{Authenticator, FENCED};
use super::codec::prefix_end;
use super::codec::{self, Key, Layout};
use super::transport::{Failure, Transport, status_failure, unavailable};
use super::{Kv, base64_encode, gateway_error, int, kv, uint};

/// The key prefix a scope watches. A graph's scope watches everything and
/// filters, since its keys sit under several prefixes.
pub(super) fn prefix(layout: &Layout, scope: &WatchScope) -> String {
    match scope {
        WatchScope::All | WatchScope::Graph(_) => layout.prefix().to_owned(),
        WatchScope::Catalog => layout.kind_prefix("graphs"),
        WatchScope::Claims => layout.kind_prefix("claims"),
        WatchScope::Migrations => layout.kind_prefix("migrations"),
        WatchScope::Nodes => layout.kind_prefix("nodes"),
    }
}

/// The keys a watch covers and the revision it starts at.
#[derive(Clone, Debug)]
pub(super) struct WatchRange {
    /// The watched prefix.
    pub(super) prefix: String,
    /// The first revision to deliver.
    pub(super) start: u64,
}

impl WatchRange {
    /// The gateway's `create_request` for this range from `start`.
    fn request(&self, start: u64) -> Vec<u8> {
        let request = serde_json::json!({"create_request": {
            "key": base64_encode(self.prefix.as_bytes()),
            "range_end": base64_encode(&prefix_end(&self.prefix)),
            "start_revision": start.to_string(),
        }});
        serde_json::to_vec(&request).expect("a JSON value always encodes")
    }
}

/// Opens a watch stream of `range` from revision `start`, and returns it
/// with the index of its endpoint. `after` names the endpoint of a stream
/// that went silent, so the new one starts elsewhere
/// ([`Transport::stream`]). A stream that was sent but not answered in
/// time, or that a member answered it cannot serve, is opened again, once
/// per endpoint: the transport avoids that endpoint, so the next try goes
/// to another member, and opening a watch changes nothing.
pub(super) async fn open(
    transport: &Transport,
    auth: &Authenticator,
    range: &WatchRange,
    start: u64,
    after: Option<usize>,
) -> Result<(Incoming, usize), Failure> {
    let body = range.request(start);
    let mut tries = transport.endpoint_count();
    loop {
        tries -= 1;
        match auth
            .stream(transport, "/v3/watch", body.clone(), after)
            .await
        {
            Err(failure)
                if tries > 0 && (matches!(failure, Failure::Sent(_)) || unavailable(&failure)) => {}
            other => return other,
        }
    }
}

/// A watch stream: etcd sends one JSON message per batch of events,
/// `{"result": {"events": [..], ..}}`, one after another in the body.
///
/// A stream on a member that stops answering would wait forever: etcd
/// sends nothing on a watch while no watched key changes, so silence alone
/// cannot tell a quiet store from a silent member. When nothing arrives
/// for three request timeouts ([`EtcdWatcher::idle`]), the watcher opens
/// the stream again from the revision after the last event it decoded,
/// starting with another member than the silent stream's. A quiet store
/// costs one new stream per watch every 15 s with the default timeout,
/// moving round the members; pooled connections are left as they are.
///
/// Two consequences for a caller of [`Watcher::next`]:
///
/// - **Compaction.** The new stream starts at the revision after the last
///   event delivered. On a quiet scope of a store where other keys change,
///   that revision may have been compacted in the meantime (etcd's
///   automatic compaction, for example), and `next` then returns
///   [`ControlPlaneError::Compacted`], as for a watch opened at that
///   revision; the caller watches again from a current revision.
/// - **A member that lost its peers** may accept the watch and stay silent
///   (the watch asks for no leader, so etcd does not refuse it). Each such
///   member costs another three request timeouts before an event arrives:
///   with the default timeout, 15 s per member, so 15 s with three members
///   of which one is cut off, at most 30 s with five members of which two
///   are.
#[derive(Debug)]
pub(super) struct EtcdWatcher {
    body: Incoming,
    /// The index of the stream's endpoint.
    endpoint: usize,
    decoder: Decoder,
    /// The connection's authentication: a watch delivers nothing while
    /// the node is fenced, since anyone may write to an etcd whose
    /// authentication was turned off.
    auth: Arc<Authenticator>,
    /// The transport the stream is opened again on.
    transport: Arc<Transport>,
    range: WatchRange,
    /// How long the stream may stay silent before it is opened again.
    idle: Duration,
}

impl EtcdWatcher {
    pub(super) fn new(
        (body, endpoint): (Incoming, usize),
        layout: Layout,
        scope: WatchScope,
        auth: Arc<Authenticator>,
        transport: Arc<Transport>,
        range: WatchRange,
    ) -> Self {
        let idle = Self::idle(transport.timeout());
        Self {
            body,
            endpoint,
            decoder: Decoder::new(layout, scope),
            auth,
            transport,
            range,
            idle,
        }
    }

    /// How long a stream may stay silent before it is opened again: three
    /// request timeouts. Opening a stream takes at most one timeout per
    /// endpoint, so a silent member is left within a few timeouts.
    pub(super) fn idle(timeout: Duration) -> Duration {
        timeout * 3
    }

    /// Opens the stream again after the last event decoded. Bytes of an
    /// incomplete message are dropped: its events come again on the new
    /// stream, since a revision's events arrive in one message.
    async fn reopen(&mut self) -> ControlPlaneResult<()> {
        let start = self.decoder.resume(self.range.start);
        let (body, endpoint) = open(
            &self.transport,
            &self.auth,
            &self.range,
            start,
            Some(self.endpoint),
        )
        .await
        .map_err(Failure::for_read)?;
        self.body = body;
        self.endpoint = endpoint;
        self.decoder.drop_partial();
        Ok(())
    }

    async fn next_event(&mut self) -> ControlPlaneResult<WatchEvent> {
        loop {
            if self.auth.fenced() {
                return Err(ControlPlaneError::Unavailable(FENCED.to_owned()));
            }
            if let Some(event) = self.decoder.next()? {
                return Ok(event);
            }
            let Ok(frame) = tokio::time::timeout(self.idle, self.body.frame()).await else {
                self.reopen().await?;
                continue;
            };
            match frame {
                None => {
                    return Err(ControlPlaneError::Unavailable(
                        "etcd closed the watch".to_owned(),
                    ));
                }
                Some(Err(error)) => return Err(Failure::Sent(error.to_string()).for_read()),
                // Trailers carry no data and leave the buffer unchanged.
                Some(Ok(frame)) => self
                    .decoder
                    .push(frame.data_ref().map_or(&[][..], |data| data)),
            }
        }
    }
}

impl Watcher for EtcdWatcher {
    fn next(&mut self) -> BoxFuture<'_, ControlPlaneResult<WatchEvent>> {
        Box::pin(self.next_event())
    }
}

/// Turns the bytes of a watch stream into events of one scope.
#[derive(Debug)]
pub(super) struct Decoder {
    /// Received bytes not yet parsed.
    buffer: Vec<u8>,
    /// Decoded events not yet returned.
    pending: VecDeque<WatchEvent>,
    /// The highest revision of an event decoded, watched or not (0 for
    /// none).
    newest: u64,
    layout: Layout,
    scope: WatchScope,
}

impl Decoder {
    pub(super) fn new(layout: Layout, scope: WatchScope) -> Self {
        Self {
            buffer: Vec::new(),
            pending: VecDeque::new(),
            newest: 0,
            layout,
            scope,
        }
    }

    /// The revision to watch from again: the one after the newest event
    /// decoded, or `start` if none was.
    pub(super) fn resume(&self, start: u64) -> u64 {
        start.max(self.newest + 1)
    }

    /// Drops the bytes of an incomplete message.
    pub(super) fn drop_partial(&mut self) {
        self.buffer.clear();
    }

    /// Appends received bytes.
    pub(super) fn push(&mut self, bytes: &[u8]) {
        self.buffer.extend_from_slice(bytes);
    }

    /// The next event the received bytes hold, or `None` until more arrive.
    ///
    /// A message is parsed from the buffer's start each time bytes arrive, so
    /// a message received in `k` chunks costs `O(k * size)`; it is removed
    /// once complete.
    pub(super) fn next(&mut self) -> ControlPlaneResult<Option<WatchEvent>> {
        loop {
            if let Some(event) = self.pending.pop_front() {
                return Ok(Some(event));
            }
            let mut messages =
                serde_json::Deserializer::from_slice(&self.buffer).into_iter::<Json>();
            let message = match messages.next() {
                Some(Ok(message)) => message,
                Some(Err(error)) if !error.is_eof() => {
                    return Err(gateway_error(&format!("invalid watch message: {error}")));
                }
                // Nothing but whitespace, or an incomplete message.
                _ => return Ok(None),
            };
            let used = messages.byte_offset();
            self.buffer.drain(..used);
            self.absorb(&message)?;
        }
    }

    /// Turns one message into events, or into the error it reports.
    fn absorb(&mut self, message: &Json) -> ControlPlaneResult<()> {
        if message.get("error").is_some_and(Json::is_object) {
            return Err(status_failure(message, 200).for_read());
        }
        let result = message.get("result").unwrap_or(message);
        if result.get("canceled").and_then(Json::as_bool) == Some(true) {
            let compacted = uint(result.get("compact_revision"))?;
            if compacted > 0 {
                return Err(ControlPlaneError::Compacted {
                    compact_revision: Revision::new(compacted),
                });
            }
            let reason = result
                .get("cancel_reason")
                .and_then(Json::as_str)
                .unwrap_or("the watch was canceled");
            return Err(ControlPlaneError::Unavailable(format!("etcd: {reason}")));
        }
        let events = result
            .get("events")
            .and_then(Json::as_array)
            .map_or(&[][..], Vec::as_slice);
        for event in events {
            // proto3 JSON leaves out the default type, PUT (0).
            let kind = event.get("type");
            let deleted = kind.and_then(Json::as_str) == Some("DELETE") || int(kind) == Some(1);
            let pair = kv(event.get("kv").unwrap_or(&Json::Null))?;
            self.newest = self.newest.max(pair.mod_revision);
            if let Some(change) = self.change(&pair, deleted)?
                && self.scope.matches(&change)
            {
                self.pending.push_back(WatchEvent {
                    revision: Revision::new(pair.mod_revision),
                    change,
                });
            }
        }
        Ok(())
    }

    /// The change an event makes, or `None` for keys that are not watched
    /// (tenant counts, the tenant index and transfer tokens).
    fn change(&self, pair: &Kv, deleted: bool) -> ControlPlaneResult<Option<Change>> {
        let name = String::from_utf8_lossy(&pair.key);
        let revision = Revision::new(pair.mod_revision);
        let lease = LeaseId::new(pair.lease);
        let value = &pair.value;
        Ok(Some(match (self.layout.parse(&name), deleted) {
            (Some(Key::Entry(graph)), true) => Change::GraphRemoved(graph),
            (Some(Key::Claim(graph)), true) => Change::ClaimRemoved(graph),
            (Some(Key::Migration(graph)), true) => Change::MigrationRemoved(graph),
            (Some(Key::Node(node)), true) => Change::NodeRemoved(node),
            (Some(Key::Entry(_)), false) => Change::Graph(Versioned {
                value: codec::decode_entry(&name, value)?,
                revision,
            }),
            (Some(Key::Claim(_)), false) => Change::Claim(Versioned {
                value: codec::decode_claim(&name, value, lease)?,
                revision,
            }),
            (Some(Key::Migration(_)), false) => Change::Migration(Versioned {
                value: codec::decode_migration(&name, value)?,
                revision,
            }),
            (Some(Key::Node(_)), false) => Change::Node(Versioned {
                value: codec::decode_node(&name, value, lease)?,
                revision,
            }),
            _ => return Ok(None),
        }))
    }
}
