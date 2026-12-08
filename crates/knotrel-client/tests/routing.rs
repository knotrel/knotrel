//! Owner hints, the trust boundary and the deadline, on scripted nodes
//! (simulated transport: no Knotrel server runs here; the tests against
//! real nodes are in knotrel-server).

mod support;

use std::time::{Duration, Instant};

use knotrel_client::{
    Batch, Client, Credentials, Error, GraphId, IdempotencyKey, Operation, Outcome,
    RoutingErrorKind, TransportErrorKind,
};
use support::{Reply, changed, fail, node, not_owned};

const ID: &str = "g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90";

fn id() -> GraphId {
    GraphId::new(ID).unwrap()
}

fn link() -> Batch {
    Batch::new([Operation::Link {
        source: 1,
        target: u64::MAX,
    }])
    .with_idempotency_key(IdempotencyKey::new("key-1").unwrap())
}

#[tokio::test]
async fn a_hint_to_a_trusted_owner_carries_the_same_request() {
    let b = node(|_, _| changed()).await;
    let b_url = b.url.clone();
    let a = node(move |_, _| not_owned("n2", &b_url, 7)).await;
    let client = Client::builder()
        .endpoint(&a.url)
        .unwrap()
        .trusted_endpoint(&b.url)
        .unwrap()
        .credentials(Credentials::basic("app", "pa55"))
        .header("x-api-key", "k3y")
        .unwrap()
        .build()
        .unwrap();
    let graph = client.graph(id());
    let results = graph.batch(&link()).await.unwrap();
    assert_eq!(results.len(), 1);

    let (on_a, on_b) = (a.seen(), b.seen());
    assert_eq!((on_a.len(), on_b.len()), (1, 1));
    let (first, second) = (&on_a[0], &on_b[0]);
    assert_eq!(first.method, "POST");
    assert_eq!(first.path, format!("/v1/graphs/{ID}/batch"));
    assert_eq!(
        first.body,
        r#"{"operations":[{"op":"link","source":"1","target":"18446744073709551615"}]}"#
    );
    for (name, value) in [
        ("idempotency-key", "key-1"),
        ("authorization", "Basic YXBwOnBhNTU="),
        ("x-api-key", "k3y"),
        ("content-type", "application/json"),
    ] {
        assert_eq!(first.header(name).as_deref(), Some(value), "{name}");
        assert_eq!(second.header(name).as_deref(), Some(value), "{name}");
    }
    assert_eq!(
        (&second.method, &second.path, &second.body),
        (&first.method, &first.path, &first.body)
    );
    assert!(
        first
            .header("user-agent")
            .unwrap()
            .starts_with("knotrel-client/")
    );
    assert_eq!(
        second.header("host").unwrap(),
        b.url.trim_start_matches("http://")
    );

    // The owner is remembered: the next request goes to it directly.
    graph.batch(&link()).await.unwrap();
    assert_eq!((a.seen().len(), b.seen().len()), (1, 2));
}

#[tokio::test]
async fn a_forgotten_owner_is_found_again() {
    // The owner answers 404 once (the graph was deleted and its ID is
    // unknown there), and the client starts from its endpoints again.
    let b = node(|_, n| {
        if n == 1 {
            fail(404, "graph_not_found")
        } else {
            changed()
        }
    })
    .await;
    let b_url = b.url.clone();
    let a = node(move |_, _| not_owned("n2", &b_url, 1)).await;
    let client = Client::builder()
        .endpoint(&a.url)
        .unwrap()
        .trusted_endpoint(&b.url)
        .unwrap()
        .build()
        .unwrap();
    let graph = client.graph(id());
    graph.batch(&link()).await.unwrap();
    let missing = graph.batch(&link()).await.unwrap_err();
    assert_eq!(missing.code(), Some("graph_not_found"));
    assert_eq!(missing.outcome(), Outcome::NotApplied);
    graph.batch(&link()).await.unwrap();
    assert_eq!((a.seen().len(), b.seen().len()), (2, 3));
}

#[tokio::test]
async fn an_untrusted_owner_receives_no_request_credentials_or_payload() {
    let outsider = node(|_, _| changed()).await;
    let outsider_url = outsider.url.clone();
    let a = node(move |_, _| not_owned("n9", &outsider_url, 3)).await;
    let client = Client::builder()
        .endpoint(&a.url)
        .unwrap()
        .credentials(Credentials::bearer("t0ken"))
        .build()
        .unwrap();
    let error = client.graph(id()).batch(&link()).await.unwrap_err();
    let Error::Routing(routing) = &error else {
        panic!("{error:?}")
    };
    assert_eq!(routing.kind, RoutingErrorKind::UntrustedOwner);
    let owner = routing.answer.owner.as_ref().unwrap();
    assert_eq!(
        (owner.node.as_str(), owner.url.as_str(), owner.epoch),
        ("n9", outsider.url.as_str(), 3)
    );
    assert_eq!(error.outcome(), Outcome::NotApplied);
    support::settle().await;
    assert_eq!(outsider.connections(), 0);
    assert!(outsider.seen().is_empty());
}

#[tokio::test]
async fn a_redirect_is_never_followed() {
    let outsider = node(|_, _| changed()).await;
    let location = format!("{}/v1/graphs/{ID}/batch", outsider.url);
    let a = node(move |_, _| {
        Reply::JsonWith(
            307,
            serde_json::json!({}),
            vec![("location", location.clone())],
        )
    })
    .await;
    let client = Client::builder()
        .endpoint(&a.url)
        .unwrap()
        .credentials(Credentials::bearer("t0ken"))
        .build()
        .unwrap();
    let error = client.graph(id()).batch(&link()).await.unwrap_err();
    let server = error.server_error().unwrap();
    assert_eq!((server.status, server.code.as_deref()), (307, None));
    assert_eq!(error.outcome(), Outcome::NotApplied);
    support::settle().await;
    assert_eq!(outsider.connections(), 0);
}

#[tokio::test]
async fn at_most_three_hints_are_followed() {
    // a -> b -> c -> d, each naming the next node with a higher epoch; the
    // fourth hint (to e) is not followed.
    let e = node(|_, _| changed()).await;
    let mut next = e.url.clone();
    let mut chain = Vec::new();
    for (name, epoch) in [("e", 4), ("d", 3), ("c", 2), ("b", 1)] {
        let target = next.clone();
        let hop = node(move |_, _| not_owned(name, &target, epoch)).await;
        next = hop.url.clone();
        chain.push(hop);
    }
    let a = &chain[3];
    let mut builder = Client::builder().endpoint(&a.url).unwrap();
    for trusted in chain.iter().map(|hop| &hop.url).chain([&e.url]) {
        builder = builder.trusted_endpoint(trusted).unwrap();
    }
    let error = builder
        .build()
        .unwrap()
        .graph(id())
        .batch(&link())
        .await
        .unwrap_err();
    let Error::Routing(routing) = &error else {
        panic!("{error:?}")
    };
    assert_eq!(routing.kind, RoutingErrorKind::TooManyHops);
    assert_eq!(routing.answer.owner.as_ref().unwrap().node, "e");
    assert!(chain.iter().all(|hop| hop.seen().len() == 1));
    assert_eq!(e.connections(), 0);
}

#[tokio::test]
async fn loops_are_detected() {
    // Another spelling of a host is another origin, and is not trusted.
    let selfish = node(|_, _| Reply::Drop).await;
    let url = selfish.url.clone();
    let looping =
        node(move |_, _| not_owned("me", &url.replace("127.0.0.1", "LOCALHOST"), 1)).await;
    drop(selfish);
    let client = Client::new(&looping.url).unwrap();
    let error = client.graph(id()).batch(&link()).await.unwrap_err();
    assert!(matches!(&error, Error::Routing(r) if r.kind == RoutingErrorKind::UntrustedOwner));

    let a_url = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let b = {
        let a_url = std::sync::Arc::clone(&a_url);
        node(move |_, _| not_owned("a", &a_url.lock().unwrap(), 1)).await
    };
    let b_url = b.url.clone();
    // a names b at epoch 1, then b names a at epoch 1, then a names b at
    // epoch 1 again: a cycle.
    let a = node(move |_, _| not_owned("b", &b_url, 1)).await;
    *a_url.lock().unwrap() = a.url.clone();
    let client = Client::builder()
        .endpoint(&a.url)
        .unwrap()
        .trusted_endpoint(&b.url)
        .unwrap()
        .build()
        .unwrap();
    let error = client.graph(id()).batch(&link()).await.unwrap_err();
    assert!(
        matches!(&error, Error::Routing(r) if r.kind == RoutingErrorKind::Loop),
        "{error:?}"
    );
    assert_eq!((a.seen().len(), b.seen().len()), (2, 1));

    // A node whose hint names its own origin.
    let own = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let named = {
        let own = std::sync::Arc::clone(&own);
        node(move |_, _| not_owned("x", &own.lock().unwrap(), 1)).await
    };
    *own.lock().unwrap() = format!("{}/", named.url);
    let error = Client::new(&named.url)
        .unwrap()
        .graph(id())
        .batch(&link())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::Routing(r) if r.kind == RoutingErrorKind::Loop),
        "{error:?}"
    );
    assert_eq!(named.seen().len(), 1);
}

#[tokio::test]
async fn a_malformed_hint_is_not_followed() {
    let a = node(|_, n| {
        if n == 0 {
            fail(421, "graph_not_owned")
        } else {
            Reply::Json(
                421,
                serde_json::json!({"code": "graph_not_owned",
                "owner": {"node": "n2", "url": "http://b", "epoch": "not a number"}}),
            )
        }
    })
    .await;
    let client = Client::new(&a.url).unwrap();
    for _ in 0..2 {
        let error = client.graph(id()).batch(&link()).await.unwrap_err();
        assert!(
            matches!(&error, Error::Routing(r) if r.kind == RoutingErrorKind::InvalidHint),
            "{error:?}"
        );
    }
}

#[tokio::test]
async fn the_default_graph_never_follows_a_hint() {
    let b = node(|_, _| changed()).await;
    let b_url = b.url.clone();
    let a = node(move |_, _| not_owned("n2", &b_url, 1)).await;
    let client = Client::builder()
        .endpoint(&a.url)
        .unwrap()
        .trusted_endpoint(&b.url)
        .unwrap()
        .build()
        .unwrap();
    let error = client
        .default_graph()
        .batch(&Batch::new([Operation::Connected {
            source: 1,
            target: 2,
        }]))
        .await
        .unwrap_err();
    assert!(matches!(&error, Error::Server(s) if s.status == 421));
    assert_eq!(b.connections(), 0);
}

#[tokio::test]
async fn one_deadline_bounds_every_hop() {
    let hanging = node(|_, _| Reply::Hang).await;
    let hanging_url = hanging.url.clone();
    let a = node(move |_, _| not_owned("n2", &hanging_url, 1)).await;
    let client = Client::builder()
        .endpoint(&a.url)
        .unwrap()
        .trusted_endpoint(&hanging.url)
        .unwrap()
        .timeout(Duration::from_millis(400))
        .build()
        .unwrap();
    let graph = client.graph(id());

    let started = Instant::now();
    let error = graph.connected(1, 2).await.unwrap_err();
    let Error::Transport(transport) = &error else {
        panic!("{error:?}")
    };
    assert_eq!(transport.kind, TransportErrorKind::Timeout);
    assert!(transport.sent);
    assert_eq!(
        error.outcome(),
        Outcome::NotApplied,
        "a query changes nothing"
    );
    // Generous for slow runners, and far below two deadlines.
    assert!(started.elapsed() < Duration::from_secs(3));

    // The same for a write: sent and unanswered, so its outcome is unknown.
    let error = graph.link(1, 2).await.unwrap_err();
    let Error::OutcomeUnknown(unknown) = &error else {
        panic!("{error:?}")
    };
    assert!(!unknown.safe_to_resend());
    assert!(
        matches!(&*unknown.cause, Error::Transport(t) if t.kind == TransportErrorKind::Timeout)
    );
}

#[tokio::test]
async fn an_unreachable_endpoint_is_skipped_for_created_graphs_only() {
    let dead = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        format!("http://{}", listener.local_addr().unwrap())
    };
    let b = node(|seen, _| {
        if seen.path.ends_with("/operations") {
            Reply::Json(
                200,
                serde_json::json!({"result": "connected", "connected": true}),
            )
        } else {
            changed()
        }
    })
    .await;
    let client = Client::builder()
        .endpoint(&dead)
        .unwrap()
        .endpoint(&b.url)
        .unwrap()
        .build()
        .unwrap();
    assert!(client.graph(id()).connected(1, 2).await.unwrap());
    // The default graph is the primary endpoint's own.
    let error = client.connected(1, 2).await.unwrap_err();
    assert!(
        matches!(&error, Error::Transport(t) if t.kind == TransportErrorKind::Connect && !t.sent),
        "{error:?}"
    );
    // A write that could not be sent applied nothing.
    let error = client.default_graph().link(1, 2).await.unwrap_err();
    assert_eq!(error.outcome(), Outcome::NotApplied);
    // A remembered owner that became unreachable is dropped.
    let only_dead = Client::builder()
        .endpoint(&b.url)
        .unwrap()
        .endpoint(&dead)
        .unwrap()
        .build()
        .unwrap();
    assert!(only_dead.graph(id()).connected(1, 2).await.unwrap());
}
