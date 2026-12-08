//! Retries after `graph_moving`, unknown outcomes and resends with the same
//! idempotency key, on scripted nodes (simulated transport: the tests
//! against a real server are in knotrel-server).

mod support;

use std::time::{Duration, Instant};

use knotrel_client::{
    Batch, Client, CreateGraph, Error, GraphId, IdempotencyKey, Operation, OperationResult, Outcome,
};
use serde_json::json;
use support::{Reply, changed, fail, node, resource};

const ID: &str = "g_1";

fn id() -> GraphId {
    GraphId::new(ID).unwrap()
}

fn keyed() -> Batch {
    Batch::new([Operation::Link {
        source: 1,
        target: 2,
    }])
    .with_idempotency_key(IdempotencyKey::new("k-1").unwrap())
}

fn moving(retry_after: &str) -> Reply {
    Reply::JsonWith(
        503,
        json!({"result": "error", "code": "graph_moving", "message": "moving"}),
        vec![("retry-after", retry_after.to_owned())],
    )
}

#[tokio::test]
async fn graph_moving_is_retried_after_retry_after() {
    let a = node(|_, n| if n < 2 { moving("0") } else { changed() }).await;
    let client = Client::new(&a.url).unwrap();
    client.graph(id()).batch(&keyed()).await.unwrap();
    let seen = a.seen();
    assert_eq!(seen.len(), 3);
    assert!(seen.iter().all(|s| s.body == seen[0].body
        && s.header("idempotency-key") == seen[0].header("idempotency-key")));
}

#[tokio::test]
async fn graph_moving_returns_when_no_retry_fits() {
    // Retry-After beyond the deadline: answered at once, nothing applied.
    let a = node(|_, _| moving("60")).await;
    let client = Client::builder()
        .endpoint(&a.url)
        .unwrap()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let started = Instant::now();
    let error = client.graph(id()).batch(&keyed()).await.unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(4));
    assert_eq!(error.code(), Some("graph_moving"));
    assert_eq!(error.retry_after(), Some(Duration::from_secs(60)));
    assert_eq!(error.outcome(), Outcome::NotApplied);
    assert_eq!(a.seen().len(), 1);

    // No Retry-After: one second is assumed, which this deadline excludes.
    let b = node(|_, _| fail(503, "graph_moving")).await;
    let short = Client::builder()
        .endpoint(&b.url)
        .unwrap()
        .timeout(Duration::from_millis(500))
        .build()
        .unwrap();
    assert_eq!(
        short.graph(id()).batch(&keyed()).await.unwrap_err().code(),
        Some("graph_moving")
    );

    // No retry at all.
    let c = node(|_, _| moving("0")).await;
    let none = Client::builder()
        .endpoint(&c.url)
        .unwrap()
        .max_moving_retries(0)
        .build()
        .unwrap();
    assert_eq!(
        none.graph(id()).batch(&keyed()).await.unwrap_err().code(),
        Some("graph_moving")
    );
    assert_eq!(c.seen().len(), 1);
}

#[tokio::test]
async fn other_503_answers_are_not_retried() {
    for code in [
        "graph_owner_unavailable",
        "busy",
        "memory_busy",
        "shutting_down",
        "unavailable",
    ] {
        let a = node(move |_, _| fail(503, code)).await;
        let client = Client::new(&a.url).unwrap();
        let error = client.graph(id()).batch(&keyed()).await.unwrap_err();
        assert_eq!(error.code(), Some(code));
        assert_eq!(error.outcome(), Outcome::NotApplied, "{code}");
        assert_eq!(a.seen().len(), 1, "{code}");
    }
    // A query is never a write, whatever the answer.
    let a = node(|_, _| fail(503, "request_timeout")).await;
    let error = Client::new(&a.url)
        .unwrap()
        .graph(id())
        .connected(1, 2)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Server(_)));
}

#[tokio::test]
async fn an_unconfirmed_commit_on_a_durable_graph_is_resent_with_the_same_key() {
    let a = node(|seen, n| match (seen.method.as_str(), n) {
        ("POST", 0) => fail(503, "commit_unconfirmed"),
        ("GET", _) => resource(ID, "durable"),
        _ => changed(),
    })
    .await;
    let client = Client::new(&a.url).unwrap();
    let graph = client.graph(id());
    assert_eq!(
        graph.batch(&keyed()).await.unwrap(),
        [OperationResult::Changed { changed: true }]
    );
    let posts: Vec<_> = a
        .seen()
        .into_iter()
        .filter(|s| s.method == "POST")
        .collect();
    assert_eq!(posts.len(), 2);
    assert_eq!(posts[0].body, posts[1].body);
    assert_eq!(posts[0].header("idempotency-key").as_deref(), Some("k-1"));
    assert_eq!(posts[1].header("idempotency-key").as_deref(), Some("k-1"));

    // Durability is remembered: the next unknown outcome needs no lookup.
    let gets = a.seen().iter().filter(|s| s.method == "GET").count();
    let b = node(|seen, n| match (seen.method.as_str(), n) {
        ("POST", 0) => Reply::Drop,
        _ => changed(),
    })
    .await;
    let again = Client::new(&b.url).unwrap();
    let error = again.graph(id()).batch(&keyed()).await;
    // A new client knows nothing, so the lookup answers `changed`, which is
    // not a resource: deduplication cannot be confirmed.
    let Err(Error::OutcomeUnknown(unknown)) = error else {
        panic!("{error:?}")
    };
    assert!(!unknown.safe_to_resend());
    assert_eq!(gets, 1);
}

#[tokio::test]
async fn a_lost_answer_without_deduplication_is_an_unknown_outcome() {
    // A standalone graph ignores the key: no resend.
    let a = node(|seen, _| match seen.method.as_str() {
        "POST" => Reply::Drop,
        _ => resource(ID, "standalone"),
    })
    .await;
    let error = Client::new(&a.url)
        .unwrap()
        .graph(id())
        .batch(&keyed())
        .await
        .unwrap_err();
    let Error::OutcomeUnknown(unknown) = &error else {
        panic!("{error:?}")
    };
    assert_eq!(error.outcome(), Outcome::Unknown);
    assert_eq!(unknown.idempotency_key.as_ref().unwrap().as_str(), "k-1");
    assert!(!unknown.deduplicated && !unknown.safe_to_resend());
    assert_eq!(a.seen().iter().filter(|s| s.method == "POST").count(), 1);

    // Without a key, nothing is looked up or resent.
    let b = node(|_, _| Reply::Drop).await;
    let unkeyed = Batch::new([Operation::Cut {
        source: 1,
        target: 2,
    }]);
    let error = Client::new(&b.url)
        .unwrap()
        .graph(id())
        .batch(&unkeyed)
        .await
        .unwrap_err();
    assert!(matches!(&error, Error::OutcomeUnknown(u) if u.idempotency_key.is_none()));
    assert_eq!(b.seen().len(), 1);

    // A failed lookup confirms nothing either.
    let c = node(|seen, _| match seen.method.as_str() {
        "POST" => Reply::Drop,
        _ => fail(503, "graph_owner_unavailable"),
    })
    .await;
    let error = Client::new(&c.url)
        .unwrap()
        .graph(id())
        .batch(&keyed())
        .await
        .unwrap_err();
    assert!(matches!(&error, Error::OutcomeUnknown(u) if !u.deduplicated));
}

#[tokio::test]
async fn resends_are_bounded_and_keep_the_outcome_unknown() {
    let a = node(|seen, _| match seen.method.as_str() {
        "POST" => Reply::Drop,
        _ => resource(ID, "durable"),
    })
    .await;
    let client = Client::builder()
        .endpoint(&a.url)
        .unwrap()
        .max_resends(2)
        .build()
        .unwrap();
    let error = client.graph(id()).batch(&keyed()).await.unwrap_err();
    let Error::OutcomeUnknown(unknown) = &error else {
        panic!("{error:?}")
    };
    assert!(unknown.safe_to_resend());
    assert_eq!(a.seen().iter().filter(|s| s.method == "POST").count(), 3);

    // A resend that applied nothing leaves the first attempt unknown.
    let b = node(|seen, n| match (seen.method.as_str(), n) {
        ("POST", 0) => Reply::Drop,
        ("GET", _) => resource(ID, "durable"),
        _ => fail(503, "graph_owner_unavailable"),
    })
    .await;
    let once = Client::builder()
        .endpoint(&b.url)
        .unwrap()
        .max_resends(1)
        .build()
        .unwrap();
    let error = once.graph(id()).batch(&keyed()).await.unwrap_err();
    assert_eq!(error.outcome(), Outcome::Unknown);
    assert_eq!(error.code(), Some("graph_owner_unavailable"));

    // Resends left to the caller.
    let c = node(|seen, _| match seen.method.as_str() {
        "POST" => fail(503, "commit_unconfirmed"),
        _ => resource(ID, "durable"),
    })
    .await;
    let manual = Client::builder()
        .endpoint(&c.url)
        .unwrap()
        .max_resends(0)
        .build()
        .unwrap();
    let error = manual.graph(id()).batch(&keyed()).await.unwrap_err();
    assert!(matches!(&error, Error::OutcomeUnknown(u) if u.safe_to_resend()));
    assert_eq!(error.code(), Some("commit_unconfirmed"));
    assert_eq!(c.seen().iter().filter(|s| s.method == "POST").count(), 1);
}

#[tokio::test]
async fn the_default_graph_is_checked_through_info() {
    for (persistence, posts) in [("wal", 2), ("none", 1)] {
        let a = node(move |seen, n| match (seen.method.as_str(), n) {
            ("POST", 0) => Reply::Drop,
            ("GET", _) => Reply::Json(
                200,
                json!({"engine": "compact-bfs", "experimental": false,
                "max_pending_jobs": 1, "max_body_bytes": 1, "max_batch_operations": 1,
                "max_nodes": null, "max_edges": null, "persistence": persistence}),
            ),
            _ => changed(),
        })
        .await;
        let client = Client::new(&a.url).unwrap();
        let result = client.default_graph().batch(&keyed()).await;
        assert_eq!(result.is_ok(), posts == 2, "{result:?}");
        assert_eq!(
            a.seen().iter().filter(|s| s.method == "POST").count(),
            posts
        );
        assert!(a.seen().iter().all(|s| !s.path.starts_with("/v1/graphs")));
    }
    let broken = node(|seen, _| match seen.method.as_str() {
        "POST" => Reply::Drop,
        _ => Reply::Drop,
    })
    .await;
    let error = Client::new(&broken.url)
        .unwrap()
        .default_graph()
        .batch(&keyed())
        .await
        .unwrap_err();
    assert!(matches!(&error, Error::OutcomeUnknown(u) if !u.deduplicated));
}

#[tokio::test]
async fn a_keyed_creation_is_resent_and_a_bare_one_is_not() {
    let a = node(|_, n| {
        if n == 0 {
            fail(503, "unavailable")
        } else {
            resource(ID, "standalone")
        }
    })
    .await;
    let client = Client::new(&a.url).unwrap();
    let request = CreateGraph::new()
        .name("billing")
        .with_idempotency_key(IdempotencyKey::new("c-1").unwrap());
    let created = client.create_graph(&request).await.unwrap();
    assert_eq!(created.id.as_str(), ID);
    let seen = a.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].body, r#"{"name":"billing"}"#);
    assert_eq!(seen[1].body, seen[0].body);
    assert_eq!(seen[1].header("idempotency-key").as_deref(), Some("c-1"));

    let b = node(|_, _| fail(503, "unavailable")).await;
    let error = Client::new(&b.url)
        .unwrap()
        .create_graph(&CreateGraph::new())
        .await
        .unwrap_err();
    assert!(matches!(&error, Error::OutcomeUnknown(u) if u.idempotency_key.is_none()));
    assert_eq!(b.seen().len(), 1);
}

#[tokio::test]
async fn a_creation_replayed_elsewhere_follows_the_hint() {
    let owner = node(|_, _| resource(ID, "durable")).await;
    let owner_url = owner.url.clone();
    let a = node(move |_, _| support::not_owned("n2", &owner_url, 1)).await;
    let client = Client::builder()
        .endpoint(&a.url)
        .unwrap()
        .trusted_endpoint(&owner.url)
        .unwrap()
        .build()
        .unwrap();
    let request = CreateGraph::new().with_idempotency_key(IdempotencyKey::new("c-2").unwrap());
    assert_eq!(client.create_graph(&request).await.unwrap().id.as_str(), ID);
    // Creations are not remembered as a graph's owner.
    client.create_graph(&request).await.unwrap();
    assert_eq!((a.seen().len(), owner.seen().len()), (2, 2));
}

#[tokio::test]
async fn unreadable_answers_are_told_apart() {
    let a = node(|_, _| Reply::Raw(200, "not json")).await;
    let client = Client::new(&a.url).unwrap();
    assert!(matches!(
        client.info().await.unwrap_err(),
        Error::Protocol(_)
    ));
    let error = client.default_graph().link(1, 2).await.unwrap_err();
    assert!(matches!(&error, Error::OutcomeUnknown(u) if matches!(*u.cause, Error::Protocol(_))));

    // A result of another shape than the operation's.
    let b = node(|_, _| Reply::Json(200, json!({"result": "connected", "connected": true}))).await;
    let graph = Client::new(&b.url).unwrap().default_graph();
    assert_eq!(
        graph.link(1, 2).await.unwrap_err().outcome(),
        Outcome::Unknown
    );
    let c = node(|_, _| Reply::Json(200, json!({"result": "changed", "changed": true}))).await;
    assert!(matches!(
        Client::new(&c.url)
            .unwrap()
            .connected(1, 2)
            .await
            .unwrap_err(),
        Error::Protocol(_)
    ));

    // An error answer that is not Knotrel's keeps its status, without a code.
    let d = node(|_, _| Reply::Raw(502, "<html>bad gateway</html>")).await;
    let error = Client::new(&d.url)
        .unwrap()
        .default_graph()
        .link(1, 2)
        .await
        .unwrap_err();
    assert_eq!(error.server_error().unwrap().status, 502);
    assert_eq!(error.outcome(), Outcome::Unknown);
}

#[tokio::test]
async fn operations_map_to_their_routes_and_results() {
    let a = node(|seen, _| {
        let body: serde_json::Value = serde_json::from_slice(&seen.body).unwrap_or_default();
        match body["op"].as_str() {
            Some("connected") => {
                Reply::Json(200, json!({"result": "connected", "connected": true}))
            }
            Some("node_state") => Reply::Json(
                200,
                json!({"result": "node_state", "registered": true, "active": true}),
            ),
            Some("unknown") => fail(404, "unknown_node"),
            Some(_) => Reply::Json(200, json!({"result": "changed", "changed": false})),
            None if seen.path == "/v1/info" => Reply::Json(
                200,
                json!({"engine": "ett", "experimental": true,
                "max_pending_jobs": 32, "max_body_bytes": 1048576, "max_batch_operations": 1024,
                "max_nodes": 100000, "max_edges": null}),
            ),
            None if seen.method == "GET" => resource(ID, "durable"),
            None => Reply::Json(
                200,
                json!({"results": [
                {"result": "changed", "changed": true},
                {"result": "error", "code": "unknown_node", "message": "unknown node: 9"}]}),
            ),
        }
    })
    .await;
    let client = Client::new(&a.url).unwrap();
    assert_eq!(client.info().await.unwrap().engine, "ett");
    assert_eq!(client.get_graph(&id()).await.unwrap().revision, 1);
    let graph = client.graph(id());
    assert_eq!(graph.id(), Some(&id()));
    assert!(client.default_graph().id().is_none());
    assert!(graph.connected(1, 2).await.unwrap());
    assert!(!graph.link(1, 2).await.unwrap());
    assert!(!graph.cut(1, 2).await.unwrap());
    assert!(!graph.add_node(3).await.unwrap());
    assert_eq!(
        graph
            .execute(Operation::NodeState { node: 3 })
            .await
            .unwrap(),
        OperationResult::NodeState {
            registered: true,
            active: true
        }
    );
    let results = graph
        .batch(&Batch::new([
            Operation::AddNode { node: 1 },
            Operation::Connected {
                source: 9,
                target: 1,
            },
        ]))
        .await
        .unwrap();
    assert!(matches!(&results[1], OperationResult::Error { code, .. } if code == "unknown_node"));
    let paths: Vec<String> = a.seen().iter().map(|s| s.path.clone()).collect();
    assert!(paths.contains(&format!("/v1/graphs/{ID}/operations")));
    assert!(paths.contains(&format!("/v1/graphs/{ID}/batch")));
    assert!(paths.contains(&format!("/v1/graphs/{ID}")));
    assert!(paths.contains(&"/v1/info".to_owned()));
}

#[tokio::test]
async fn connections_are_reused_while_fresh() {
    let a = node(|_, _| Reply::Json(200, json!({"result": "connected", "connected": true}))).await;
    let client = Client::new(&a.url).unwrap();
    for _ in 0..3 {
        client.connected(1, 2).await.unwrap();
    }
    assert_eq!(a.connections(), 1);

    let b = node(|_, _| Reply::Json(200, json!({"result": "connected", "connected": true}))).await;
    let fresh = Client::builder()
        .endpoint(&b.url)
        .unwrap()
        .pool_idle_timeout(Duration::ZERO)
        .build()
        .unwrap();
    for _ in 0..2 {
        fresh.connected(1, 2).await.unwrap();
    }
    assert_eq!(b.connections(), 2);

    let c = node(|_, _| Reply::Json(200, json!({"result": "connected", "connected": true}))).await;
    let stale = Client::builder()
        .endpoint(&c.url)
        .unwrap()
        .pool_idle_timeout(Duration::from_millis(50))
        .build()
        .unwrap();
    stale.connected(1, 2).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    stale.connected(1, 2).await.unwrap();
    assert_eq!(c.connections(), 2);
}

#[tokio::test]
async fn a_closed_pooled_connection_is_replaced_before_sending() {
    // The node closes each connection after one answer.
    let a = node(|_, _| {
        Reply::JsonWith(
            200,
            json!({"result": "connected", "connected": true}),
            vec![("connection", "close".to_owned())],
        )
    })
    .await;
    let client = Client::builder()
        .endpoint(&a.url)
        .unwrap()
        .pool_idle_timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    for _ in 0..3 {
        client.connected(1, 2).await.unwrap();
        support::settle().await;
    }
    assert_eq!(a.connections(), 3);
}

#[tokio::test]
async fn many_idle_connections_are_bounded() {
    let a = node(|_, _| Reply::Json(200, json!({"result": "connected", "connected": true}))).await;
    let client = Client::new(&a.url).unwrap();
    let calls: Vec<_> = (0..12)
        .map(|_| {
            let client = client.clone();
            tokio::spawn(async move { client.connected(1, 2).await.unwrap() })
        })
        .collect();
    for call in calls {
        assert!(call.await.unwrap());
    }
    client.connected(1, 2).await.unwrap();
}

#[tokio::test]
async fn an_oversized_answer_is_a_transport_error() {
    let big = "x".repeat(5 << 20);
    let a = node(move |_, _| Reply::Json(200, json!({"results": [], "padding": big}))).await;
    let client = Client::new(&a.url).unwrap();
    let error = client.graph(id()).connected(1, 2).await.unwrap_err();
    assert!(matches!(&error, Error::Transport(t) if t.sent), "{error:?}");
    // A write whose answer could not be read may have been applied.
    let error = client.graph(id()).link(1, 2).await.unwrap_err();
    assert_eq!(error.outcome(), Outcome::Unknown);
}
