//! A lease lost after the sync of a write (#161, fault injection): the
//! owner syncs a write, its lease deadline passes before the answer, which
//! is 503 `commit_unconfirmed`, and the client retries with the same
//! `Idempotency-Key` on whichever node owns the graph next ([ADR 0027]).
//!
//! Each test checks, on the final owner, that
//!
//! - every confirmed write survives, and its retry gets the same answer
//!   without applying again;
//! - the write whose answer was lost survives too, and its retry applies
//!   nothing again: the same key never has two effects;
//! - every no-effect answer (421 `graph_not_owned`, 503
//!   `graph_owner_unavailable`, 503 `graph_moving`) was truthful: the
//!   write had not applied, and its retry applies it once.
//!
//! The variants: no move (the owner comes back at the next epoch), and
//! during a planned move to another node, with the lease kept or lost
//! before the cutover position P is recorded, or lost after it.
//!
//! [ADR 0027]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0027-owner-routing-and-no-effect-answers.md

use std::collections::{BTreeMap, BTreeSet};

use axum::http::StatusCode;
use knotrel_cluster::{ControlPlane, MemoryControlPlane};
use knotrel_runtime::LeaseClock;
use serde_json::{Value, json};

use super::tests::{graph, keyed_link, prepared, root};
use super::*;
use crate::migration::test_support::*;

/// What a client was told about each key it sent.
#[derive(Debug, Default)]
pub(super) struct Ledger {
    /// Confirmed writes, with their answer.
    confirmed: BTreeMap<String, Value>,
    /// Writes answered 503 `commit_unconfirmed`: synced, or refused by
    /// their own checks, but not confirmed.
    unknown: BTreeSet<String>,
    /// Writes that only ever got a no-effect answer.
    refused: BTreeSet<String>,
}

/// The first of the two nodes the write of `key` links: each key links
/// nodes of its own (FNV-1a of the key, below 10^15, doubled).
fn first_node(key: &str) -> u64 {
    let hash = key.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    });
    2 * (hash % 1_000_000_000_000_000)
}

impl Ledger {
    /// Sends the write of `key` to `node` and records what it was told.
    pub(super) async fn write(&mut self, node: &Node, id: &str, key: &str) -> (StatusCode, Value) {
        let (status, body) = keyed_link(node, id, key, first_node(key)).await;
        let code = body["code"].as_str().unwrap_or_default();
        match (status, code) {
            (StatusCode::OK, _) => {
                if let Some(first) = self.confirmed.get(key) {
                    assert_eq!(&body, first, "{key}: a retry gets the first answer");
                }
                self.confirmed.insert(key.to_owned(), body.clone());
                self.refused.remove(key);
            }
            (StatusCode::SERVICE_UNAVAILABLE, "commit_unconfirmed") => {
                assert!(!self.confirmed.contains_key(key), "{key}: {body}");
                self.unknown.insert(key.to_owned());
                self.refused.remove(key);
            }
            (
                StatusCode::MISDIRECTED_REQUEST | StatusCode::SERVICE_UNAVAILABLE,
                "graph_not_owned" | "graph_owner_unavailable" | "graph_moving",
            ) => {
                if !self.confirmed.contains_key(key) && !self.unknown.contains(key) {
                    self.refused.insert(key.to_owned());
                }
            }
            _ => panic!("{key}: unexpected answer {status} {body}"),
        }
        (status, body)
    }

    /// Writes with fresh keys `{prefix}-{n}` to `node`, whose lease deadline
    /// passes at the `n`-th clock reading of the `n`-th write, until one is
    /// answered `commit_unconfirmed`; the node renews its lease after each.
    /// Returns that write's key.
    pub(super) async fn lose_an_answer(
        &mut self,
        node: &Node,
        clock: &TripClock,
        id: &str,
        prefix: &str,
    ) -> String {
        for n in 0..64 {
            let key = format!("{prefix}-{n}");
            clock.arm(n);
            let (_, body) = self.write(node, id, &key).await;
            assert!(
                clock.disarm(),
                "the write ended before reading the clock {n} times"
            );
            node.cluster().renew().await.unwrap();
            assert!(node.cluster().has_valid_lease());
            if body["code"] == "commit_unconfirmed" {
                return key;
            }
        }
        panic!("no write was synced without a confirmed lease");
    }

    /// Checks, on the graph's final owner, what the client was told (see
    /// the module's documentation). `lost` is the key of the write synced
    /// before the lease was lost.
    pub(super) async fn settle(&mut self, owner: &Node, id: &str, lost: &str) {
        assert!(self.unknown.contains(lost), "{lost}");
        self.check(owner, id).await;
    }

    /// Checks, on the graph's final owner, that every confirmed write and
    /// every write answered `commit_unconfirmed` (all synced) applied once,
    /// and that every no-effect answer was truthful.
    pub(super) async fn check(&mut self, owner: &Node, id: &str) {
        let start = node_count(owner, id).await;
        // Applied writes count two nodes each: the confirmed ones and the
        // write whose answer was lost, which was synced.
        assert_eq!(
            start,
            2 * (self.confirmed.len() + self.unknown.len()) as u64,
            "{self:?}"
        );
        for (key, answer) in self.confirmed.clone() {
            let (status, body) = self.write(owner, id, &key).await;
            assert_eq!((status, &body), (StatusCode::OK, &answer), "{key}");
        }
        for key in self.unknown.clone() {
            let (status, body) = self.write(owner, id, &key).await;
            assert_eq!(status, StatusCode::OK, "{key}: {body}");
        }
        assert_eq!(node_count(owner, id).await, start, "nothing applied twice");
        // Each refused write applies once, now.
        let refused = std::mem::take(&mut self.refused);
        for (n, key) in refused.iter().enumerate() {
            let (status, body) = self.write(owner, id, key).await;
            assert_eq!(status, StatusCode::OK, "{key}: {body}");
            assert_eq!(
                node_count(owner, id).await,
                start + 2 * (n as u64 + 1),
                "{key} applied once, now"
            );
            assert_eq!(self.write(owner, id, key).await.1, body, "{key}");
        }
        assert_eq!(
            node_count(owner, id).await,
            start + 2 * refused.len() as u64
        );
    }
}

/// The node count `node` serves for `id`.
pub(super) async fn node_count(node: &Node, id: &str) -> u64 {
    let reply = stats(node, id).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    reply.body["node_count"].as_u64().unwrap()
}

/// The source n0, serving its internal routes, on a clock the test trips.
async fn source(plane: &MemoryControlPlane) -> (Node, Arc<TripClock>) {
    let clock = TripClock::new();
    let build = Build {
        listening: true,
        clock: Some(Arc::clone(&clock) as Arc<dyn LeaseClock>),
        ..Build::default()
    };
    (node_built(plane, "n0", build).await, clock)
}

/// The destination n1, whose lease is kept for the test.
async fn destination(plane: &MemoryControlPlane) -> Node {
    let n1 = node(plane, "n1").await;
    keep_lease(&n1);
    n1
}

/// Renews the lease of `node` every second until dropped, as
/// [`keep_lease`] does, but stoppable.
pub(super) struct Renewing(tokio::task::JoinHandle<()>);

impl Renewing {
    pub(super) fn start(node: &Node) -> Self {
        let cluster = node.cluster().clone();
        Self(tokio::spawn(async move {
            loop {
                let _ = cluster.renew().await;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }))
    }
}

impl Drop for Renewing {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Lets the control plane expire n0's lease, which no longer renews, while
/// `kept` renews; n0 then learns the loss from its next renewal.
pub(super) async fn expire(plane: &MemoryControlPlane, n0: &Node, kept: &Node) {
    for _ in 0..2 {
        kept.cluster().renew().await.unwrap();
        plane.advance(Duration::from_secs(6));
    }
    kept.cluster().renew().await.unwrap();
    assert!(kept.cluster().has_valid_lease());
    n0.cluster().renew().await.unwrap();
    assert!(!n0.cluster().has_valid_lease());
}

/// The catalog's owner of `id` and its epoch.
pub(super) async fn owner(node: &Node, id: &str) -> (String, u64) {
    let entry = node.client.graph(graph(id)).await.unwrap().unwrap().value;
    (entry.owner.as_str().to_owned(), entry.epoch.get())
}

#[tokio::test]
async fn a_write_synced_before_a_lost_lease_applies_once_at_the_next_epoch() {
    let plane = MemoryControlPlane::new();
    let (n0, clock) = source(&plane).await;
    let n1 = destination(&plane).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let mut ledger = Ledger::default();
    ledger.write(&n0, &id, "confirmed-1").await;
    let lost = ledger.lose_an_answer(&n0, &clock, &id, "lost").await;

    // The lease expires before the client retries: no node serves the
    // graph, and every answer meanwhile is a no-effect one.
    expire(&plane, &n0, &n1).await;
    for node in [&n0, &n1] {
        for key in [lost.as_str(), "while-lost", "confirmed-1"] {
            let (status, body) = ledger.write(node, &id, key).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
            assert_eq!(body["code"], "graph_owner_unavailable");
        }
    }

    // The owner joins again and claims the next epoch.
    n0.cluster().join().await.unwrap();
    assert_eq!(owner(&n1, &id).await, ("n0".into(), 2));
    let (status, body) = ledger.write(&n1, &id, &lost).await;
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{body}");
    ledger.settle(&n0, &id, &lost).await;
}

/// A move of `id` from n0 to n1, copied while n0 still admits writes.
pub(super) struct Moving<'a> {
    pub(super) this: Move<'a>,
    pub(super) mv: DestinationMove,
    peer: Arc<HttpPeer>,
    /// The copy, until it is published.
    copy: Option<CopyDriver>,
}

/// Opens the move of `id` from n0 to n1 on n1's control plane and copies
/// what n0 has.
pub(super) async fn copying<'a>(
    n1: &'a Node,
    graphs: &'a Graphs,
    id: &str,
    root: &'a Path,
) -> Moving<'a> {
    let this = prepared(n1, graphs, id, root).await;
    this.record_intent().unwrap();
    let plane = n1.cluster().plane().as_ref();
    let n0 = knotrel_cluster::ClusterNodeId::new("n0").unwrap();
    let mv = DestinationMove::begin(plane, graph(id), n0.clone(), n1.cluster().node_id().clone())
        .await
        .unwrap();
    let request = knotrel_cluster::TransferRequest {
        graph: graph(id),
        epoch: mv.epoch(),
        destination: n1.cluster().node_id().clone(),
        token: mv.token().unwrap().expose_hex(),
    };
    let internal = plane.node(n0).await.unwrap().unwrap().value.internal_url;
    let peer = Arc::new(
        HttpPeer::new(
            &crate::internal::InternalClient::plain(),
            &internal,
            request,
        )
        .unwrap(),
    );
    let copy = this
        .catch_up(&mv, Arc::clone(&peer) as Arc<dyn TransferPeer>)
        .await
        .unwrap();
    Moving {
        this,
        mv,
        peer,
        copy: Some(copy),
    }
}

impl Moving<'_> {
    /// The source cuts over and records P; the destination publishes its
    /// copy at P (with the writes synced since the copy started) and
    /// commits.
    pub(super) async fn cut_over(&mut self) -> CutoverPosition {
        self.this.cut_over(&mut self.mv, &self.peer).await.unwrap()
    }

    pub(super) async fn publish_and_commit(&mut self, position: CutoverPosition) {
        let mut copy = self.copy.take().expect("not published yet");
        copy.finish(CommitPosition::new(position.0)).await.unwrap();
        drop(copy);
        self.this.commit(&mut self.mv, position).await.unwrap();
    }
}

/// Every node answers a new write of `id` with no effect while the move is
/// in its cutover.
pub(super) async fn refused_during_the_cutover(
    ledger: &mut Ledger,
    nodes: [&Node; 2],
    id: &str,
    lost: &str,
) {
    for node in nodes {
        for key in [lost, "during-cutover"] {
            let (status, body) = ledger.write(node, id, key).await;
            assert!(
                status == StatusCode::SERVICE_UNAVAILABLE
                    || status == StatusCode::MISDIRECTED_REQUEST,
                "{status} {body}"
            );
        }
    }
}

#[tokio::test]
async fn a_write_synced_before_p_is_answered_by_the_destination_after_the_move() {
    let plane = MemoryControlPlane::new();
    let (n0, clock) = source(&plane).await;
    let n1 = destination(&plane).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let mut ledger = Ledger::default();
    ledger.write(&n0, &id, "confirmed-1").await;
    let (graphs, root) = (Graphs::new(&n1.config), root(&n1));
    let mut moving = copying(&n1, &graphs, &id, &root).await;

    // Writes are still admitted while the destination copies: one is
    // confirmed, the next is synced but its answer is lost. The deadline
    // passed on n0 only: its renewal finds the lease alive.
    ledger.write(&n0, &id, "confirmed-2").await;
    let lost = ledger.lose_an_answer(&n0, &clock, &id, "lost").await;
    let _renewing = Renewing::start(&n0);

    let position = moving.cut_over().await;
    refused_during_the_cutover(&mut ledger, [&n0, &n1], &id, &lost).await;
    moving.publish_and_commit(position).await;
    assert_eq!(
        moving.this.take_over(&mut moving.mv).await.unwrap(),
        Epoch::new(2)
    );

    // The client retries on n0 first, which sends it to the new owner.
    let (status, body) = ledger.write(&n0, &id, &lost).await;
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{body}");
    assert_eq!(body["owner"]["node"], "n1");
    ledger.settle(&n1, &id, &lost).await;
}

#[tokio::test]
async fn a_write_synced_before_p_survives_a_lease_lost_after_p() {
    let plane = MemoryControlPlane::new();
    let (n0, clock) = source(&plane).await;
    let n1 = destination(&plane).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let mut ledger = Ledger::default();
    ledger.write(&n0, &id, "confirmed-1").await;
    let (graphs, root) = (Graphs::new(&n1.config), root(&n1));
    let mut moving = copying(&n1, &graphs, &id, &root).await;
    let lost = ledger.lose_an_answer(&n0, &clock, &id, "lost").await;
    let renewing = Renewing::start(&n0);
    let position = moving.cut_over().await;

    // After P, n0's lease expires: it never releases its claim, which goes
    // with the lease, and the destination commits all the same.
    drop(renewing);
    expire(&plane, &n0, &n1).await;
    refused_during_the_cutover(&mut ledger, [&n0, &n1], &id, &lost).await;
    moving.publish_and_commit(position).await;
    assert_eq!(
        moving.this.take_over(&mut moving.mv).await.unwrap(),
        Epoch::new(2)
    );
    assert_eq!(owner(&n1, &id).await, ("n1".into(), 2));
    ledger.settle(&n1, &id, &lost).await;
}

#[tokio::test]
async fn a_lease_lost_before_p_ends_the_move_and_the_write_applies_once_on_the_source() {
    let plane = MemoryControlPlane::new();
    let (n0, clock) = source(&plane).await;
    let n1 = destination(&plane).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let mut ledger = Ledger::default();
    ledger.write(&n0, &id, "confirmed-1").await;
    let (graphs, root) = (Graphs::new(&n1.config), root(&n1));
    let mut moving = copying(&n1, &graphs, &id, &root).await;
    let lost = ledger.lose_an_answer(&n0, &clock, &id, "lost").await;

    // Before P, n0's lease expires: the source holds no claim to cut over
    // with, so the move cannot commit and ends without the destination.
    expire(&plane, &n0, &n1).await;
    let error = moving
        .this
        .cut_over(&mut moving.mv, &moving.peer)
        .await
        .unwrap_err();
    let error = moving.this.give_up(&mut moving.mv, error).await;
    assert!(!matches!(error, MoveError::Unsettled), "{error}");
    drop(moving);
    assert!(!copy_dir(&root, &id).exists());
    assert!(
        n1.client
            .migration(graph(&id))
            .await
            .unwrap()
            .is_none_or(|record| record.value.state == knotrel_cluster::MigrationState::Aborted)
    );
    let (status, body) = ledger.write(&n1, &id, &lost).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");

    // n0 joins again and claims the next epoch; the client's retry finds
    // the write there.
    n0.cluster().join().await.unwrap();
    assert_eq!(owner(&n1, &id).await, ("n0".into(), 2));
    eventually(async || stats(&n0, &id).await.status == StatusCode::OK).await;
    ledger.settle(&n0, &id, &lost).await;
}
