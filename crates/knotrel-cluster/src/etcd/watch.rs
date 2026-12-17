//! Watches over etcd's streamed `/v3/watch` answers.

use std::collections::VecDeque;
use std::sync::Arc;

use http_body_util::BodyExt;
use hyper::body::Incoming;
use serde_json::Value as Json;

use crate::error::ControlPlaneError;
use crate::ids::{LeaseId, Revision};
use crate::model::{Change, Versioned, WatchEvent, WatchScope};
use crate::plane::{BoxFuture, ControlPlaneResult, Watcher};

use super::auth::{Authenticator, FENCED};
use super::codec::{self, Key, Layout};
use super::transport::{Failure, status_failure};
use super::{Kv, gateway_error, int, kv, uint};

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

/// A watch stream: etcd sends one JSON message per batch of events,
/// `{"result": {"events": [..], ..}}`, one after another in the body.
#[derive(Debug)]
pub(super) struct EtcdWatcher {
    body: Incoming,
    decoder: Decoder,
    /// The connection's authentication: a watch delivers nothing while
    /// the node is fenced, since anyone may write to an etcd whose
    /// authentication was turned off.
    auth: Arc<Authenticator>,
}

impl EtcdWatcher {
    pub(super) fn new(
        body: Incoming,
        layout: Layout,
        scope: WatchScope,
        auth: Arc<Authenticator>,
    ) -> Self {
        Self {
            body,
            decoder: Decoder::new(layout, scope),
            auth,
        }
    }

    async fn next_event(&mut self) -> ControlPlaneResult<WatchEvent> {
        loop {
            if self.auth.fenced() {
                return Err(ControlPlaneError::Unavailable(FENCED.to_owned()));
            }
            if let Some(event) = self.decoder.next()? {
                return Ok(event);
            }
            match self.body.frame().await {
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
    layout: Layout,
    scope: WatchScope,
}

impl Decoder {
    pub(super) fn new(layout: Layout, scope: WatchScope) -> Self {
        Self {
            buffer: Vec::new(),
            pending: VecDeque::new(),
            layout,
            scope,
        }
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
