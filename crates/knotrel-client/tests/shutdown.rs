//! `503 shutting_down` during a planned restart: the same request goes to
//! the next endpoint, each node at most once, on scripted nodes (simulated
//! transport: the tests against a real server are in knotrel-server).

mod support;

use knotrel_client::{
    Batch, Client, CreateGraph, Error, GraphId, IdempotencyKey, Operation, Outcome,
};
use support::{Node, Reply, changed, fail, node, not_owned, resource};

const ID: &str = "g_1";

fn id() -> GraphId {
    GraphId::new(ID).unwrap()
}

/// A write without an idempotency key: never resent once it may have been
/// applied.
fn unkeyed() -> Batch {
    Batch::new([Operation::Link {
        source: 1,
        target: 2,
    }])
}

fn shutting_down() -> Reply {
    fail(503, "shutting_down")
}

fn client_for(endpoints: &[&Node]) -> Client {
    let mut builder = Client::builder();
    for node in endpoints {
        builder = builder.endpoint(&node.url).unwrap();
    }
    builder.build().unwrap()
}

#[tokio::test]
async fn a_draining_node_is_replaced_by_the_next_endpoint() {
    let a = node(|_, _| shutting_down()).await;
    let b = node(|_, _| changed()).await;
    let client = client_for(&[&a, &b]);
    let graph = client.graph(id());

    // A write applies nothing on the draining node, so even one without a
    // key is sent once to the next node, with the same content.
    graph.batch(&unkeyed()).await.unwrap();
    let (on_a, on_b) = (a.seen(), b.seen());
    assert_eq!((on_a.len(), on_b.len()), (1, 1));
    assert_eq!(
        (&on_b[0].method, &on_b[0].path, &on_b[0].body),
        (&on_a[0].method, &on_a[0].path, &on_a[0].body)
    );

    // The node that answered is remembered as the graph's owner.
    graph.batch(&unkeyed()).await.unwrap();
    assert_eq!((a.seen().len(), b.seen().len()), (1, 2));

    // A creation goes to any node: the draining one is skipped too.
    let c = node(|_, _| shutting_down()).await;
    let d = node(|_, _| resource(ID, "durable")).await;
    let request = CreateGraph::new().with_idempotency_key(IdempotencyKey::new("c-1").unwrap());
    let created = client_for(&[&c, &d]).create_graph(&request).await.unwrap();
    assert_eq!(created.id.as_str(), ID);
    assert_eq!((c.seen().len(), d.seen().len()), (1, 1));
    assert_eq!(
        d.seen()[0].header("idempotency-key").as_deref(),
        Some("c-1")
    );
}

#[tokio::test]
async fn the_next_node_may_hint_at_another_owner() {
    let owner = node(|_, _| changed()).await;
    let owner_url = owner.url.clone();
    let a = node(|_, _| shutting_down()).await;
    let b = node(move |_, _| not_owned("n3", &owner_url, 2)).await;
    let client = Client::builder()
        .endpoint(&a.url)
        .unwrap()
        .endpoint(&b.url)
        .unwrap()
        .trusted_endpoint(&owner.url)
        .unwrap()
        .build()
        .unwrap();
    client.graph(id()).batch(&unkeyed()).await.unwrap();
    assert_eq!(
        (a.seen().len(), b.seen().len(), owner.seen().len()),
        (1, 1, 1)
    );
}

#[tokio::test]
async fn every_node_shutting_down_ends_with_the_answer() {
    let (a, b, c) = (
        node(|_, _| shutting_down()).await,
        node(|_, _| shutting_down()).await,
        node(|_, _| shutting_down()).await,
    );
    let error = client_for(&[&a, &b, &c])
        .graph(id())
        .batch(&unkeyed())
        .await
        .unwrap_err();
    let Error::Server(answer) = &error else {
        panic!("{error:?}")
    };
    assert_eq!(error.code(), Some("shutting_down"));
    assert_eq!(error.outcome(), Outcome::NotApplied);
    assert_eq!(answer.origin, c.url);
    // Each node was tried once.
    assert_eq!((a.seen().len(), b.seen().len(), c.seen().len()), (1, 1, 1));
}

#[tokio::test]
async fn a_hint_back_to_a_draining_owner_ends_with_its_answer() {
    // The draining node still owns the graph: the next node points back at
    // it, and the client does not send to it again.
    let a = node(|_, _| shutting_down()).await;
    let a_url = a.url.clone();
    let b = node(move |_, _| not_owned("n1", &a_url, 4)).await;
    let error = client_for(&[&a, &b])
        .graph(id())
        .batch(&unkeyed())
        .await
        .unwrap_err();
    assert!(matches!(&error, Error::Server(s) if s.status == 503 && s.origin == a.url));
    assert_eq!(error.code(), Some("shutting_down"));
    assert_eq!(error.outcome(), Outcome::NotApplied);
    assert_eq!((a.seen().len(), b.seen().len()), (1, 1));
}

#[tokio::test]
async fn a_write_that_may_have_applied_is_not_replayed_elsewhere() {
    // The second node reads the write and closes the connection: its
    // outcome is unknown, and without a key it goes nowhere else.
    let a = node(|_, _| shutting_down()).await;
    let b = node(|_, _| Reply::Drop).await;
    let c = node(|_, _| changed()).await;
    let error = client_for(&[&a, &b, &c])
        .graph(id())
        .batch(&unkeyed())
        .await
        .unwrap_err();
    let Error::OutcomeUnknown(unknown) = &error else {
        panic!("{error:?}")
    };
    assert!(!unknown.safe_to_resend());
    assert_eq!((a.seen().len(), b.seen().len(), c.seen().len()), (1, 1, 0));

    // Same with a commit the second node could not confirm.
    let (a, c) = (
        node(|_, _| shutting_down()).await,
        node(|_, _| changed()).await,
    );
    let b = node(|seen, _| match seen.method.as_str() {
        "POST" => fail(503, "commit_unconfirmed"),
        _ => resource(ID, "standalone"),
    })
    .await;
    let error = client_for(&[&a, &b, &c])
        .graph(id())
        .batch(&unkeyed())
        .await
        .unwrap_err();
    assert_eq!(error.outcome(), Outcome::Unknown);
    assert_eq!(c.seen().len(), 0);
}

#[tokio::test]
async fn the_default_graph_stays_on_the_primary_endpoint() {
    // Another node's default graph is another graph.
    let a = node(|_, _| shutting_down()).await;
    let b = node(|_, _| changed()).await;
    let error = client_for(&[&a, &b])
        .default_graph()
        .batch(&unkeyed())
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some("shutting_down"));
    assert_eq!(error.outcome(), Outcome::NotApplied);
    assert_eq!((a.seen().len(), b.connections()), (1, 0));
}
