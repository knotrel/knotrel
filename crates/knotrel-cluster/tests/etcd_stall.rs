//! Writes whose outcome is uncertain, against a real etcd (#409 model
//! gate; the 5 s write stall of the three-member check on #414).
//!
//! In the three-member check, a write sent to a follower at the moment the
//! leader was killed got no answer within the client's 5 s timeout: etcd
//! held the proposal until a new leader was elected, or until its own
//! request timeout. Knotrel's etcd client has the same 5 s timeout
//! ([`EtcdConfig::DEFAULT_REQUEST_TIMEOUT`]), so such a write ends in
//! [`ControlPlaneError::OutcomeUnknown`]: it may or may not have been
//! applied.
//!
//! These tests reproduce both outcomes deterministically with a TCP proxy
//! between one node's connection and the first etcd endpoint:
//!
//! - **answer lost:** the write reaches etcd and is applied, but its answer
//!   never reaches the node;
//! - **request delayed:** the write is held until the node has given up,
//!   read the store, retried and succeeded; only then is the original
//!   delivered to etcd, late.
//!
//! In both cases they check:
//!
//! - **classification:** the node gets `OutcomeUnknown`, never a refusal
//!   or a success;
//! - **retries:** after reading the store, a retry learns the outcome;
//! - **idempotence:** the transition is applied once. A retry of an
//!   applied claim is refused, a retry of an applied commit returns the
//!   committed record at the same revision, and a late original changes
//!   nothing, because its guards no longer hold;
//! - **fencing:** no second node can claim, and no write at an older epoch
//!   is accepted.
//!
//! **Leader changes.** When `KNOTREL_TEST_ETCD_STALL_HOOK` is set, the test
//! runs it with `sh -c` while it holds the answer or the request, for
//! example a command that moves or kills the etcd leader.
//! `scripts/etcd-stall-check.sh` runs this file against a three-member
//! etcd, once with a leader move and once with a leader kill. The node
//! under test has the proxy as its only endpoint: since knotrel 1.8.0 a
//! read that one member leaves unanswered is sent again to another member,
//! and the operation then succeeds. With a single endpoint a read gets one
//! attempt, as before, so a lost read still ends the operation. After a
//! leader kill the node reaches etcd again once the member behind the proxy
//! is back; its retries keep trying while that lasts.
//!
//! The proxy cannot see inside TLS, so it counts exchanges, a flight of
//! the client followed by the answer. It does not know in advance which
//! exchange of an operation is the write, so each test tries exchange 1, 2,
//! 3 and so on on a fresh connection. A lost read ends the operation with
//! `Unavailable` and changes nothing, so the search is safe. It stops at
//! the first exchange that ends in `OutcomeUnknown`, which is the write.
//! An operation that succeeds although its planned exchange was held or
//! lost fails the test: the node must have sent something again.
//!
//! **The TLS handshake is not an exchange.** A client flight that starts
//! with a TLS handshake record (content type 22) carries no request: it
//! is the ClientHello. Holding it would only make the connection fail before
//! any request was sent (with several endpoints, since knotrel 1.8.0, the
//! node would connect to another one instead and succeed with nothing sent
//! twice). So the proxy forwards such flights and
//! counts only the others. The node negotiates TLS 1.3 with etcd (its
//! client offers 1.3 and 1.2; etcd's Go server picks 1.3), where the
//! handshake has one such flight: the client's next flight is encrypted and
//! already carries its Finished, and may carry the request, so it counts as
//! an exchange. Every test checks that each connection had exactly one
//! handshake flight; with TLS 1.2 there would be two, and the test fails.
//!
//! Settings are those of `tests/etcd_faults.rs`; without them each test
//! returns at once.

mod support;

use std::process::Command;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use knotrel_cluster::{
    ClaimRequest, Conflict, ControlPlane, ControlPlaneError, CutoverBound, CutoverPosition,
    DestinationMove, DestinationStatus, Epoch, EtcdConfig, EtcdControlPlane, GraphId,
    MigrationState, NewGraph, ReservationRequest, Room, SourceMove, SourceStatus, TakeOver,
    TenantId, TransferRequest,
};
use support::etcd::{Etcd, EtcdNode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

/// The node's request timeout: the client timeout of the check.
const STALL: Duration = EtcdConfig::DEFAULT_REQUEST_TIMEOUT;
/// Lease time-to-live: no lease expires by itself during a test.
const TTL: u64 = 120;
/// How long reads and retries keep trying while etcd elects a leader.
const SETTLE: Duration = Duration::from_secs(30);
/// The most exchanges an operation is searched for its write.
const MAX_EXCHANGES: usize = 8;
const P: CutoverPosition = CutoverPosition(1_000);

fn etcd(name: &str) -> Option<Etcd> {
    Etcd::new(&format!("stall-{name}"))
}

fn graph(name: &str) -> GraphId {
    GraphId::new(name).unwrap()
}

// ----- The proxy ------------------------------------------------------------

/// What the proxy does to one exchange, counted from when it was armed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Plan {
    /// Forward everything.
    Pass,
    /// Forward the request of this exchange, and drop its answer and
    /// everything after it on that connection.
    LoseAnswer(usize),
    /// Hold the request of this exchange until [`Proxy::release`].
    HoldRequest(usize),
}

#[derive(Debug, Default)]
struct State {
    plan: Option<Plan>,
    exchanges: usize,
    /// Whether the planned exchange happened.
    hit: bool,
    /// Bytes etcd answered to a held request after its release.
    late_answer: Option<usize>,
    /// The most client flights that started with a TLS handshake record on
    /// one connection: 1 with TLS 1.3, 2 with TLS 1.2.
    handshake_flights: usize,
    hook: Option<std::thread::JoinHandle<()>>,
    /// Incremented by each [`Proxy::arm`]. A plan applies only to
    /// connections accepted after it was armed, never to an older one that
    /// is still closing.
    generation: u64,
}

/// The content type of a TLS handshake record (RFC 8446, section 5.1).
const TLS_HANDSHAKE: u8 = 22;

/// A TCP proxy in front of one etcd endpoint.
#[derive(Clone)]
struct Proxy {
    url: String,
    state: Arc<Mutex<State>>,
    release: watch::Sender<bool>,
}

impl Proxy {
    async fn start(upstream: &str) -> Self {
        let upstream = upstream
            .trim_start_matches("https://")
            .trim_end_matches('/')
            .to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let (release, _) = watch::channel(false);
        let proxy = Self {
            url,
            state: Arc::default(),
            release,
        };
        let accepted = proxy.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                tokio::spawn(accepted.clone().serve(client, upstream.clone()));
            }
        });
        proxy
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Applies `plan` to the exchanges that start from now.
    fn arm(&self, plan: Plan) {
        self.release.send_replace(false);
        let mut state = self.state();
        *state = State {
            plan: Some(plan),
            generation: state.generation + 1,
            ..State::default()
        };
    }

    fn hit(&self) -> bool {
        self.state().hit
    }

    /// Panics unless every connection since [`Proxy::arm`] used TLS 1.3:
    /// one handshake flight of the client (see the module documentation).
    fn assert_tls13(&self) {
        let flights = self.state().handshake_flights;
        assert!(
            flights <= 1,
            "{flights} handshake flights on one connection: not TLS 1.3"
        );
    }

    /// Records a client flight that starts with a TLS handshake record, the
    /// `count`th on its connection.
    fn handshake_flight(&self, generation: u64, count: usize) {
        let mut state = self.state();
        if state.generation == generation {
            state.handshake_flights = state.handshake_flights.max(count);
        }
    }

    /// Delivers a held request to etcd.
    fn release(&self) {
        self.release.send_replace(true);
    }

    /// Waits for etcd's answer to a released request, as a byte count.
    async fn late_answer(&self) -> Option<usize> {
        let until = Instant::now() + Duration::from_secs(10);
        while Instant::now() < until {
            if let Some(bytes) = self.state().late_answer {
                return Some(bytes);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        None
    }

    /// Waits for the hook started by the planned exchange, if any.
    async fn hook_done(&self) {
        let hook = self.state().hook.take();
        if let Some(hook) = hook {
            tokio::task::spawn_blocking(move || hook.join().unwrap())
                .await
                .unwrap();
        }
    }

    /// Counts a new exchange and returns what to do with it.
    fn next_exchange(&self, generation: u64) -> (bool, bool) {
        let mut state = self.state();
        if state.generation != generation {
            return (false, false);
        }
        state.exchanges += 1;
        let n = state.exchanges;
        let (lose, hold) = match state.plan {
            Some(Plan::LoseAnswer(at)) => (at == n, false),
            Some(Plan::HoldRequest(at)) => (false, at == n),
            _ => (false, false),
        };
        if lose || hold {
            state.hit = true;
            state.hook = hook();
        }
        (lose, hold)
    }

    async fn serve(self, client: TcpStream, upstream: String) {
        let generation = self.state().generation;
        let Ok(server) = TcpStream::connect(&upstream).await else {
            return;
        };
        let (mut client_read, mut client_write) = client.into_split();
        let (mut server_read, mut server_write) = server.into_split();
        let mut release = self.release.subscribe();
        let (mut cbuf, mut sbuf) = (vec![0u8; 16 * 1024], vec![0u8; 16 * 1024]);
        let mut from_client = false;
        let mut handshake_flights = 0;
        let mut lose_this = false;
        let mut dropping = false;
        let mut held: Option<Vec<u8>> = None;
        let mut client_open = true;
        let mut awaiting_late_answer = false;
        // Whether the etcd member closed the connection while a request was
        // held or an answer withheld (the hook killed it). The client connection then stays open,
        // so the node waits for its timeout as it would for a member that
        // stops answering, instead of resending the request elsewhere.
        let mut server_gone = false;
        loop {
            tokio::select! {
                read = client_read.read(&mut cbuf), if client_open => match read {
                    Ok(0) | Err(_) => {
                        client_open = false;
                        if held.is_none() && !awaiting_late_answer {
                            break;
                        }
                    }
                    Ok(n) => {
                        if !from_client {
                            from_client = true;
                            if cbuf[0] == TLS_HANDSHAKE {
                                // Not an exchange: no request can be in it.
                                handshake_flights += 1;
                                self.handshake_flight(generation, handshake_flights);
                                lose_this = false;
                            } else {
                                let (lose, hold) = self.next_exchange(generation);
                                lose_this = lose;
                                if hold {
                                    held = Some(Vec::new());
                                }
                            }
                        }
                        if let Some(buffer) = held.as_mut() {
                            buffer.extend_from_slice(&cbuf[..n]);
                        } else if server_write.write_all(&cbuf[..n]).await.is_err() {
                            break;
                        }
                    }
                },
                changed = release.changed(), if held.is_some() => {
                    if changed.is_err() || !*release.borrow() {
                        continue;
                    }
                    let buffer = held.take().unwrap_or_default();
                    if server_gone || server_write.write_all(&buffer).await.is_err() {
                        eprintln!("late original not delivered: the member closed the connection");
                        break;
                    }
                    awaiting_late_answer = true;
                },
                read = server_read.read(&mut sbuf), if !server_gone => match read {
                    Ok(0) | Err(_) if held.is_some() || lose_this => server_gone = true,
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        from_client = false;
                        if awaiting_late_answer {
                            self.state().late_answer = Some(n);
                            if !client_open {
                                break;
                            }
                            awaiting_late_answer = false;
                        }
                        if lose_this {
                            dropping = true;
                        }
                        if dropping || !client_open {
                            continue;
                        }
                        if client_write.write_all(&sbuf[..n]).await.is_err() {
                            client_open = false;
                        }
                    }
                },
            }
        }
    }
}

/// Starts `KNOTREL_TEST_ETCD_STALL_HOOK`, if set, on a thread of its own.
fn hook() -> Option<std::thread::JoinHandle<()>> {
    let command = std::env::var("KNOTREL_TEST_ETCD_STALL_HOOK")
        .ok()
        .filter(|command| !command.is_empty())?;
    Some(std::thread::spawn(move || {
        let status = Command::new("sh").arg("-c").arg(&command).status();
        eprintln!("stall hook {command:?}: {status:?}");
    }))
}

// ----- Helpers ----------------------------------------------------------------

/// A node's connection through the proxy, with the other endpoints as
/// fallbacks and the client timeout of the check.
/// A node whose only endpoint is the proxy (see the module documentation).
fn through(etcd: &Etcd, proxy: &Proxy) -> EtcdControlPlane {
    etcd.connect_to(vec![proxy.url.clone()], STALL)
}

/// Repeats `op` while etcd is unavailable (an election), up to [`SETTLE`].
async fn settled<T, F, Fut>(mut op: F) -> Result<T, ControlPlaneError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, ControlPlaneError>>,
{
    let until = Instant::now() + SETTLE;
    loop {
        match op().await {
            Err(ControlPlaneError::Unavailable(_)) if Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            other => return other,
        }
    }
}

/// Runs `op` on a fresh connection through the proxy, once per exchange
/// number, until the planned exchange ends in `OutcomeUnknown`. Returns
/// that connection, for the retry. Panics if the operation succeeds or is
/// refused while its write was the planned exchange.
async fn until_unknown<F, Fut, T>(
    etcd: &Etcd,
    proxy: &Proxy,
    plan: fn(usize) -> Plan,
    mut op: F,
) -> EtcdControlPlane
where
    F: FnMut(EtcdControlPlane) -> Fut,
    Fut: std::future::Future<Output = (EtcdControlPlane, Result<T, ControlPlaneError>)>,
    T: std::fmt::Debug,
{
    for exchange in 1..=MAX_EXCHANGES {
        proxy_ready(etcd, proxy).await;
        proxy.arm(plan(exchange));
        let started = Instant::now();
        let (cp, result) = op(through(etcd, proxy)).await;
        // Usually the node's timeout; earlier when the hook killed the etcd
        // member behind the proxy, which closes the connection.
        let waited = started.elapsed();
        proxy.hook_done().await;
        proxy.assert_tls13();
        match result {
            Err(ControlPlaneError::OutcomeUnknown(detail)) => {
                assert!(
                    proxy.hit(),
                    "outcome unknown without a planned fault: {detail}"
                );
                eprintln!(
                    "{:?}: exchange {exchange} is the write, OutcomeUnknown after {waited:?}: {detail}",
                    plan(exchange)
                );
                return cp;
            }
            Err(ControlPlaneError::Unavailable(detail)) if proxy.hit() => {
                eprintln!("exchange {exchange} is a read: Unavailable ({detail})");
                proxy.release();
            }
            other => panic!(
                "exchange {exchange} (planned fault hit: {}): {other:?}",
                proxy.hit()
            ),
        }
    }
    panic!("no exchange of the operation ended in OutcomeUnknown");
}

/// Waits until the etcd member behind the proxy answers through it. After
/// the hook killed and restarted that member, a fresh connection would
/// otherwise fail on it before the planned exchange.
async fn proxy_ready(etcd: &Etcd, proxy: &Proxy) {
    proxy.arm(Plan::Pass);
    let until = Instant::now() + SETTLE;
    loop {
        let cp = etcd.connect_to(vec![proxy.url.clone()], Duration::from_secs(1));
        match cp.current_revision().await {
            Ok(_) => return,
            Err(error) if Instant::now() < until => {
                eprintln!("waiting for the member behind the proxy: {error}");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(error) => panic!("the member behind the proxy stays unavailable: {error}"),
        }
    }
}

/// Creates `graph` owned by `node`, unclaimed.
async fn create_unclaimed(node: &EtcdNode, graph: &GraphId) {
    let registration = node.cp.node(node.id.clone()).await.unwrap().unwrap();
    node.cp
        .create_graph(NewGraph {
            graph: graph.clone(),
            tenant: TenantId::named("acme").unwrap(),
            record: "{}".into(),
            owner: node.id.clone(),
            creation: None,
            tenant_max_graphs: None,
            reservation: ReservationRequest {
                bytes: 1,
                registration: registration.revision,
                room: Room::UNBOUNDED,
            },
            replica_set: None,
            now_ms: 0,
        })
        .await
        .unwrap();
}

/// The graph's claim as (owner, epoch, revision), read on `cp`.
async fn claim_of(cp: &EtcdControlPlane, graph: &GraphId) -> Option<(String, Epoch, u64)> {
    settled(|| cp.claim_of(graph.clone()))
        .await
        .unwrap()
        .map(|claim| {
            (
                claim.value.owner.to_string(),
                claim.value.epoch,
                claim.revision.get(),
            )
        })
}

/// The catalog's (owner, epoch) of `graph`.
async fn owner_of(cp: &EtcdControlPlane, graph: &GraphId) -> (String, Epoch) {
    let entry = settled(|| cp.graph(graph.clone())).await.unwrap().unwrap();
    (entry.value.owner.to_string(), entry.value.epoch)
}

fn claim_request(node: &EtcdNode, graph: &GraphId, expected: u64) -> ClaimRequest {
    node.claim_request(graph, expected)
}

/// Fencing after a claim of `graph` at epoch 1 by `owner`: another node
/// cannot claim it at any epoch, and the owner cannot claim it again at an
/// older epoch.
async fn fenced_at_epoch_1(owner: &EtcdNode, other: &EtcdNode, graph: &GraphId) {
    for expected in [0, 1] {
        let refused = settled(|| other.cp.claim(claim_request(other, graph, expected))).await;
        assert!(
            matches!(refused, Err(ControlPlaneError::Conflict(_))),
            "a second node claimed at expected epoch {expected}: {refused:?}"
        );
    }
    let stale = settled(|| owner.cp.claim(claim_request(owner, graph, 0))).await;
    assert!(
        matches!(stale, Err(ControlPlaneError::Conflict(_))),
        "a claim at the older epoch was accepted: {stale:?}"
    );
    let activate = settled(|| {
        other
            .cp
            .activate_graph(graph.clone(), other.id.clone(), Epoch::new(1))
    })
    .await;
    assert!(activate.is_err(), "a non-owner activated the graph");
}

// ----- Claims -----------------------------------------------------------------

/// A claim whose answer is lost: applied once, the retry refused.
#[tokio::test]
async fn a_claim_whose_answer_is_lost_is_applied_once() {
    let Some(etcd) = etcd("claim-lost") else {
        return;
    };
    let n0 = EtcdNode::join(&etcd, "n0", TTL).await;
    let n1 = EtcdNode::join(&etcd, "n1", TTL).await;
    let proxy = Proxy::start(&etcd.endpoints()[0]).await;
    let g = graph("g_claim_lost");
    create_unclaimed(&n0, &g).await;

    let request = claim_request(&n0, &g, 0);
    let cp = until_unknown(&etcd, &proxy, Plan::LoseAnswer, |cp| {
        let request = request.clone();
        async move {
            let result = cp.claim(request).await;
            (cp, result)
        }
    })
    .await;
    proxy.arm(Plan::Pass);

    // The node reads before acting: the claim was applied, once.
    let (owner, epoch, revision) = claim_of(&n1.cp, &g).await.expect("the claim was applied");
    assert_eq!((owner.as_str(), epoch), ("n0", Epoch::new(1)));
    assert_eq!(owner_of(&n1.cp, &g).await, ("n0".to_owned(), Epoch::new(1)));

    // A retry of the same request is refused and changes nothing.
    let retry = settled(|| cp.claim(request.clone())).await;
    assert!(
        matches!(
            retry,
            Err(ControlPlaneError::Conflict(
                Conflict::ClaimHeld { .. } | Conflict::EpochMismatch { .. }
            ))
        ),
        "{retry:?}"
    );
    assert_eq!(
        claim_of(&n1.cp, &g).await,
        Some(("n0".to_owned(), Epoch::new(1), revision))
    );
    fenced_at_epoch_1(&n0, &n1, &g).await;
}

/// A claim held past the node's timeout, retried, then delivered late:
/// the retry applies it once, and the late original changes nothing.
#[tokio::test]
async fn a_claim_delivered_after_its_retry_changes_nothing() {
    let Some(etcd) = etcd("claim-late") else {
        return;
    };
    let n0 = EtcdNode::join(&etcd, "n0", TTL).await;
    let n1 = EtcdNode::join(&etcd, "n1", TTL).await;
    let proxy = Proxy::start(&etcd.endpoints()[0]).await;
    let g = graph("g_claim_late");
    create_unclaimed(&n0, &g).await;

    let request = claim_request(&n0, &g, 0);
    let cp = until_unknown(&etcd, &proxy, Plan::HoldRequest, |cp| {
        let request = request.clone();
        async move {
            let result = cp.claim(request).await;
            (cp, result)
        }
    })
    .await;

    // The original is still held: the store shows no claim.
    assert_eq!(claim_of(&n1.cp, &g).await, None);
    // The retry applies the claim.
    let retried = settled(|| cp.claim(request.clone())).await.unwrap();
    assert_eq!(retried.value.epoch, Epoch::new(1));
    let after_retry = claim_of(&n1.cp, &g).await;

    // The original reaches etcd late and fails its guards.
    proxy.release();
    let late = proxy.late_answer().await;
    eprintln!("late original released; etcd answered {late:?} bytes");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(claim_of(&n1.cp, &g).await, after_retry);
    assert_eq!(owner_of(&n1.cp, &g).await, ("n0".to_owned(), Epoch::new(1)));
    proxy.arm(Plan::Pass);
    fenced_at_epoch_1(&n0, &n1, &g).await;
}

// ----- Migration commit ------------------------------------------------------

/// A move of `graph` from n0 to n1, in cutover at P.
async fn in_cutover(n0: &EtcdNode, n1: &EtcdNode, g: &GraphId) -> (DestinationMove, SourceMove) {
    create_unclaimed(n0, g).await;
    let claim = n0.cp.claim(claim_request(n0, g, 0)).await.unwrap();
    assert_eq!(claim.value.epoch, Epoch::new(1));
    n0.cp
        .activate_graph(g.clone(), n0.id.clone(), Epoch::new(1))
        .await
        .unwrap();
    let mut dest = DestinationMove::begin(&n1.cp, g.clone(), n0.id.clone(), n1.id.clone())
        .await
        .unwrap();
    let now = Instant::now();
    let mut source =
        SourceMove::suspend(dest.record().clone(), &n0.id, CutoverBound::default(), now).unwrap();
    assert_eq!(
        source.enter_cutover(&n0.cp, P, now).await.unwrap(),
        SourceStatus::Cutover { position: P }
    );
    assert_eq!(
        dest.observe(&n1.cp).await.unwrap(),
        DestinationStatus::Cutover { position: P }
    );
    (dest, source)
}

/// A commit whose answer is lost: the retry returns the committed record
/// at the same revision, an abort is refused, and the destination takes
/// over at epoch 2 exactly once.
#[tokio::test]
async fn a_commit_whose_answer_is_lost_is_applied_once() {
    let Some(etcd) = etcd("commit-lost") else {
        return;
    };
    let n0 = EtcdNode::join(&etcd, "n0", TTL).await;
    let n1 = EtcdNode::join(&etcd, "n1", TTL).await;
    let n2 = EtcdNode::join(&etcd, "n2", TTL).await;
    let proxy = Proxy::start(&etcd.endpoints()[0]).await;
    let g = graph("g_commit_lost");
    let (mut dest, mut source) = in_cutover(&n0, &n1, &g).await;
    let record = n1.cp.migration(g.clone()).await.unwrap().unwrap();
    let expected = record.revision;
    let token = dest.token().unwrap().expose_hex();

    let cp = until_unknown(&etcd, &proxy, Plan::LoseAnswer, |cp| {
        let g = g.clone();
        async move {
            let result = cp.commit_migration(g, expected).await;
            (cp, result)
        }
    })
    .await;
    proxy.arm(Plan::Pass);

    // The node reads: committed, once.
    let read = settled(|| n1.cp.migration(g.clone()))
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(read.value.state, MigrationState::Committed { .. }),
        "{:?}",
        read.value.state
    );
    // A retry returns the committed record unchanged.
    let retry = settled(|| cp.commit_migration(g.clone(), expected))
        .await
        .unwrap();
    assert_eq!(retry.revision, read.revision);
    // Abort and commit exclude each other.
    let abort = settled(|| n0.cp.abort_migration(g.clone(), expected)).await;
    assert!(
        matches!(abort, Err(ControlPlaneError::Conflict(_))),
        "{abort:?}"
    );
    assert_eq!(
        settled(|| n1.cp.migration(g.clone()))
            .await
            .unwrap()
            .unwrap()
            .revision,
        read.revision
    );

    // The source learns the outcome, releases, and the destination claims
    // epoch 2 once.
    let now = Instant::now();
    assert_eq!(
        source.reconcile(&n0.cp, now).await.unwrap(),
        SourceStatus::HandedOver
    );
    assert_eq!(
        source.release(&n0.cp).await.unwrap(),
        SourceStatus::Released
    );
    assert_eq!(
        dest.observe(&n1.cp).await.unwrap(),
        DestinationStatus::Committed
    );
    let TakeOver::Ready(ticket) = dest.prepare_claim(&n1.cp, n1.lease).await.unwrap() else {
        panic!("the source's claim should be gone");
    };
    assert_eq!(
        dest.claim(&n1.cp, ticket).await.unwrap(),
        DestinationStatus::Owner {
            epoch: Epoch::new(2)
        }
    );
    let (owner, epoch, _) = claim_of(&n2.cp, &g).await.unwrap();
    assert_eq!((owner.as_str(), epoch), ("n1", Epoch::new(2)));
    assert_eq!(owner_of(&n2.cp, &g).await, ("n1".to_owned(), Epoch::new(2)));

    // Fencing: the old owner's writes at epoch 1 are refused, and no third
    // node can claim.
    for expected in [0, 1] {
        let stale = n0.cp.claim(claim_request(&n0, &g, expected)).await;
        assert!(stale.is_err(), "stale claim at {expected}: {stale:?}");
    }
    let stale_release = n0.cp.release(g.clone(), n0.id.clone(), Epoch::new(1)).await;
    assert!(stale_release.is_err());
    let stale_transfer = n0
        .cp
        .verify_transfer(TransferRequest {
            graph: g.clone(),
            epoch: Epoch::new(1),
            destination: n1.id.clone(),
            token,
        })
        .await;
    assert!(stale_transfer.is_err());
    let third = n2.cp.claim(claim_request(&n2, &g, 2)).await;
    assert!(
        matches!(third, Err(ControlPlaneError::Conflict(_))),
        "{third:?}"
    );
    assert_eq!(
        claim_of(&n2.cp, &g).await.map(|(o, e, _)| (o, e)),
        Some(("n1".to_owned(), Epoch::new(2)))
    );
}
