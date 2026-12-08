//! The Rust client (`knotrel-client`) against cluster nodes of one process
//! sharing an in-memory control plane, each serving its client routes on a
//! loopback socket and advertising that socket's URL (ADR 0027): the path
//! application → node A → 421 → node B → answer, a planned move, an
//! untrusted owner, a misconfigured owner URL that loops, the deadline, and
//! an unconfirmed commit settled with the same key.
//!
//! These are real nodes; only the control plane is in memory. The
//! three-hint limit needs four consecutive hints, which a consistent
//! catalog never gives; it is covered on scripted nodes in knotrel-client's
//! `tests/routing.rs`.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::Request;
use axum::middleware::{Next, from_fn};
use knotrel_client::{
    Batch, Client, Error, GraphId, IdempotencyKey, Operation, OperationResult, Outcome,
    RoutingErrorKind, TransportErrorKind,
};
use knotrel_cluster::MemoryControlPlane;
use serde_json::json;

use super::requests::round;
use crate::graphs::Graphs;
use crate::migration::test_support::{
    Build, Node, TripClock, create, keep_lease, link, node_built, post_json,
};

/// A request a node received: method, path, `Idempotency-Key` and body.
type Seen = (String, String, Option<String>, Vec<u8>);

/// A node serving its client routes on a loopback socket.
struct Served {
    node: Node,
    url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Served {
    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

/// Records every request `app` receives.
fn recorded(app: Router, seen: Arc<Mutex<Vec<Seen>>>) -> Router {
    app.layer(from_fn(move |request: Request, next: Next| {
        let seen = Arc::clone(&seen);
        async move {
            let (parts, body) = request.into_parts();
            let bytes = to_bytes(body, 1 << 20).await.unwrap();
            let key = parts
                .headers
                .get("idempotency-key")
                .map(|value| value.to_str().unwrap().to_owned());
            seen.lock().unwrap().push((
                parts.method.to_string(),
                parts.uri.to_string(),
                key,
                bytes.to_vec(),
            ));
            next.run(Request::from_parts(parts, Body::from(bytes)))
                .await
        }
    }))
}

/// Node `name`, serving its client routes and advertising `advertise`, or
/// its own socket's URL. It keeps its lease, unless the test drives its
/// clock.
async fn served(
    plane: &MemoryControlPlane,
    name: &str,
    mut build: Build,
    advertise: Option<&str>,
) -> Served {
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", socket.local_addr().unwrap());
    build.advertise = Some(advertise.unwrap_or(&url).to_owned());
    let renew = build.clock.is_none();
    let node = node_built(plane, name, build).await;
    if renew {
        keep_lease(&node);
    }
    let seen = Arc::new(Mutex::new(Vec::new()));
    socket.set_nonblocking(true).unwrap();
    let listener = tokio::net::TcpListener::from_std(socket).unwrap();
    let app = recorded(node.app.clone(), Arc::clone(&seen));
    tokio::spawn(async move { axum::serve(listener, app).await });
    Served { node, url, seen }
}

fn client(endpoint: &Served, trusted: &[&str]) -> Client {
    let mut builder = Client::builder().endpoint(&endpoint.url).unwrap();
    for url in trusted {
        builder = builder.trusted_endpoint(url).unwrap();
    }
    builder.build().unwrap()
}

fn graph_id(id: &str) -> GraphId {
    GraphId::new(id).unwrap()
}

/// The state version `owner` serves for `id`: one more per effective
/// mutation.
async fn state_version(owner: &Node, id: &str) -> u64 {
    let request = axum::http::Request::get(format!("/v1/graphs/{id}/stats"))
        .body(Body::empty())
        .unwrap();
    let response = tower::ServiceExt::oneshot(owner.app.clone(), request)
        .await
        .unwrap();
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    let stats: serde_json::Value = serde_json::from_slice(&body).unwrap();
    stats["state_version"].as_str().unwrap().parse().unwrap()
}

/// Three effective mutations: applied twice, they would advance the state
/// version by six.
fn three_changes(key: &str) -> Batch {
    Batch::new([
        Operation::Link {
            source: 10,
            target: 11,
        },
        Operation::Cut {
            source: 10,
            target: 11,
        },
        Operation::Link {
            source: 10,
            target: 11,
        },
    ])
    .with_idempotency_key(IdempotencyKey::new(key).unwrap())
}

#[tokio::test]
async fn the_wrong_node_hints_and_the_client_reaches_the_owner() {
    let plane = MemoryControlPlane::new();
    let a = served(&plane, "n0", Build::default(), None).await;
    let b = served(&plane, "n1", Build::default(), None).await;
    let id = create(&b.node, json!({"mode": "durable"})).await;
    link(&b.node, &id, 1).await;
    let before = state_version(&b.node, &id).await;

    let client = client(&a, &[&b.url]);
    let graph = client.graph(graph_id(&id));
    let results = graph.batch(&three_changes("w-1")).await.unwrap();
    assert_eq!(results, vec![OperationResult::Changed { changed: true }; 3]);
    assert_eq!(
        state_version(&b.node, &id).await,
        before + 3,
        "applied once, on the owner"
    );

    // The same graph and the same operation on both nodes.
    let (on_a, on_b) = (a.seen(), b.seen());
    assert_eq!((on_a.len(), on_b.len()), (1, 1));
    assert_eq!(on_a[0], on_b[0]);
    assert_eq!(on_a[0].1, format!("/v1/graphs/{id}/batch"));
    assert_eq!(on_a[0].2.as_deref(), Some("w-1"));

    // The owner is remembered for the next request.
    assert!(graph.connected(1, 2).await.unwrap());
    assert_eq!((a.seen().len(), b.seen().len()), (1, 2));
    // The resource answers on any node.
    assert_eq!(
        client.get_graph(&graph_id(&id)).await.unwrap().id.as_str(),
        id
    );
}

#[tokio::test]
async fn after_a_planned_move_the_client_follows_the_new_owner() {
    let plane = MemoryControlPlane::new();
    let source = served(
        &plane,
        "n0",
        Build {
            listening: true,
            ..Build::default()
        },
        None,
    )
    .await;
    let destination = served(&plane, "n1", Build::default(), None).await;
    let id = create(&source.node, json!({"mode": "durable"})).await;

    let client = client(&source, &[&destination.url]);
    let graph = client.graph(graph_id(&id));
    graph.link(1, 2).await.unwrap();
    graph.batch(&three_changes("before-move")).await.unwrap();

    let path = format!("/v1/cluster/graphs/{id}/move");
    let (status, body) = post_json(&source.node.app, &path, json!({"destination": "n1"})).await;
    assert_eq!(status, axum::http::StatusCode::ACCEPTED, "{body}");
    round(
        &destination.node.service,
        &Graphs::new(&destination.node.config),
    )
    .await;

    // The remembered owner (n0) answers 421; the client reaches n1, where
    // the graph kept its idempotency window and its content.
    let before = state_version(&destination.node, &id).await;
    let replay = graph.batch(&three_changes("before-move")).await.unwrap();
    assert_eq!(replay, vec![OperationResult::Changed { changed: true }; 3]);
    assert_eq!(
        state_version(&destination.node, &id).await,
        before,
        "answered from the window"
    );
    let last = source.seen().last().cloned().unwrap();
    assert_eq!(last.2.as_deref(), Some("before-move"));
    assert_eq!(destination.seen(), vec![last]);
    assert!(graph.connected(1, 2).await.unwrap());
    assert_eq!(destination.seen().len(), 2, "n1 is remembered as the owner");
}

#[tokio::test]
async fn an_owner_outside_the_trusted_set_is_not_contacted() {
    let plane = MemoryControlPlane::new();
    let a = served(&plane, "n0", Build::default(), None).await;
    let b = served(&plane, "n1", Build::default(), None).await;
    let id = create(&b.node, json!({"mode": "durable"})).await;

    let error = client(&a, &[])
        .graph(graph_id(&id))
        .batch(&three_changes("w-2"))
        .await
        .unwrap_err();
    let Error::Routing(routing) = &error else {
        panic!("{error:?}")
    };
    assert_eq!(routing.kind, RoutingErrorKind::UntrustedOwner);
    let owner = routing.answer.owner.as_ref().unwrap();
    assert_eq!(
        (owner.node.as_str(), owner.url.as_str()),
        ("n1", b.url.as_str())
    );
    assert_eq!(error.outcome(), Outcome::NotApplied);
    assert!(b.seen().is_empty(), "the owner received nothing");
}

#[tokio::test]
async fn a_misconfigured_owner_url_is_a_loop() {
    // n1 advertises n2's address by mistake: n0 and n2 both send the client
    // to n2 for n1's graph.
    let plane = MemoryControlPlane::new();
    let a = served(&plane, "n0", Build::default(), None).await;
    let c = served(&plane, "n2", Build::default(), None).await;
    let b = served(&plane, "n1", Build::default(), Some(&c.url)).await;
    let id = create(&b.node, json!({"mode": "durable"})).await;

    let error = client(&a, &[&c.url])
        .graph(graph_id(&id))
        .connected(1, 2)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::Routing(r) if r.kind == RoutingErrorKind::Loop),
        "{error:?}"
    );
    assert_eq!((a.seen().len(), c.seen().len(), b.seen().len()), (1, 1, 0));
}

#[tokio::test]
async fn one_deadline_bounds_a_hint_to_an_owner_that_never_answers() {
    // n1 advertises a socket that accepts connections and never answers.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent_url = format!("http://{}", silent.local_addr().unwrap());
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = silent.accept().await {
            held.push(stream);
        }
    });
    let plane = MemoryControlPlane::new();
    let a = served(&plane, "n0", Build::default(), None).await;
    let b = served(&plane, "n1", Build::default(), Some(&silent_url)).await;
    let id = create(&b.node, json!({"mode": "durable"})).await;
    let client = Client::builder()
        .endpoint(&a.url)
        .unwrap()
        .trusted_endpoint(&silent_url)
        .unwrap()
        .timeout(Duration::from_millis(500))
        .build()
        .unwrap();
    let graph = client.graph(graph_id(&id));

    let started = Instant::now();
    let error = graph.connected(1, 2).await.unwrap_err();
    assert!(
        matches!(&error, Error::Transport(t) if t.kind == TransportErrorKind::Timeout),
        "{error:?}"
    );
    assert_eq!(error.outcome(), Outcome::NotApplied);
    // Generous for slow runners, and far below two deadlines.
    assert!(started.elapsed() < Duration::from_secs(5));
    // A write sent to it may have been applied.
    let error = graph.link(1, 2).await.unwrap_err();
    assert_eq!(error.outcome(), Outcome::Unknown);
}

#[tokio::test]
async fn an_unconfirmed_commit_is_settled_by_a_resend_with_the_same_key() {
    let plane = MemoryControlPlane::new();
    let clock = TripClock::new();
    let owner = served(
        &plane,
        "n0",
        Build {
            clock: Some(Arc::clone(&clock) as Arc<dyn knotrel_runtime::LeaseClock>),
            ..Build::default()
        },
        None,
    )
    .await;
    let id = create(&owner.node, json!({"mode": "durable"})).await;
    // The caller resends; the client does not.
    let client = Client::builder()
        .endpoint(&owner.url)
        .unwrap()
        .max_resends(0)
        .build()
        .unwrap();
    let graph = client.graph(graph_id(&id));

    // The lease deadline passes at each clock reading of the write in turn,
    // until it passes after the commit and before the answer.
    let mut unconfirmed = None;
    for n in 0..64 {
        let key = format!("trip-{n}");
        let before = state_version(&owner.node, &id).await;
        clock.arm(n);
        let result = graph.batch(&three_changes(&key)).await;
        let tripped = clock.disarm();
        owner.node.cluster().renew().await.unwrap();
        assert!(
            tripped,
            "the write read the clock fewer than {n} times: {result:?}"
        );
        match result {
            Err(error) if error.code() == Some("commit_unconfirmed") => {
                assert_eq!(error.outcome(), Outcome::Unknown);
                unconfirmed = Some((key, before));
                break;
            }
            // Refused before the commit (graph_owner_unavailable), or
            // tripped after the answer.
            Err(error) => assert_eq!(error.outcome(), Outcome::NotApplied, "{error:?}"),
            Ok(_) => {}
        }
    }
    let (key, before) = unconfirmed.expect("a write answered commit_unconfirmed");
    assert_eq!(
        state_version(&owner.node, &id).await,
        before + 3,
        "it was committed"
    );

    // The caller resends the same batch: the original outcome, applied once.
    let results = graph.batch(&three_changes(&key)).await.unwrap();
    assert_eq!(results, vec![OperationResult::Changed { changed: true }; 3]);
    assert_eq!(state_version(&owner.node, &id).await, before + 3);
}
