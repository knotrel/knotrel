//! The cached owner hints of 421 answers ([`super::owners`]) on three nodes
//! sharing one in-memory control plane: a hint is served without reading
//! the catalog once the watch proves it current, and gives way to the
//! answer the catalog gives as soon as the control plane is unreachable,
//! the owner's lease ends, or the graph changes owner.

use super::*;

/// Three joined nodes; `n2` watches its owner hints.
async fn cluster(test: &str) -> (MemoryControlPlane, [Node; 3]) {
    let plane = MemoryControlPlane::new();
    let nodes = [
        node(&plane, "n1", test).await,
        node(&plane, "n2", test).await,
        node(&plane, "n3", test).await,
    ];
    nodes[1]
        .cluster()
        .watch_owners(&tokio::runtime::Handle::current());
    (plane, nodes)
}

/// Lets `node`'s watch apply every change made so far.
async fn caught_up(plane: &MemoryControlPlane, node: &Node) {
    let current = plane.connect().current_revision().await.unwrap();
    let reached = || {
        node.cluster()
            .owners()
            .applied_revision()
            .is_some_and(|applied| applied >= current)
    };
    for _ in 0..10_000 {
        if reached() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(reached(), "the watch did not reach {current:?}");
}

/// A write to `id` on `node`.
async fn write(node: &Node, id: &str) -> (StatusCode, Value) {
    let path = format!("/v1/graphs/{id}/operations");
    let (status, _, body) = send(node, "POST", &path, &[], Some(link())).await;
    (status, body)
}

/// Asserts a 421 naming `owner` at `epoch`.
fn assert_hint(answer: &(StatusCode, Value), owner: &str, epoch: &str) {
    let (status, body) = answer;
    assert_eq!(*status, StatusCode::MISDIRECTED_REQUEST, "{body}");
    assert_eq!(body["code"], "graph_not_owned");
    assert_eq!(body["owner"]["node"], owner, "{body}");
    assert_eq!(body["owner"]["epoch"], epoch, "{body}");
}

/// Asserts a 503 `graph_owner_unavailable`.
fn assert_unavailable(answer: &(StatusCode, Value)) {
    let (status, body) = answer;
    assert_eq!(*status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "graph_owner_unavailable");
}

/// Warms `n2`'s cache with the hint of `id`, owned by `n1` at epoch 1.
async fn warm(plane: &MemoryControlPlane, n2: &Node, id: &str) {
    caught_up(plane, n2).await;
    assert_hint(&write(n2, id).await, "n1", "1");
    assert_eq!(n2.cluster().owners().len(), 1);
}

#[tokio::test]
async fn a_proven_hint_is_answered_without_reading_the_catalog() {
    let (plane, [n1, n2, _n3]) = cluster("owners-hit").await;
    let id = create(&n1, json!({})).await;
    warm(&plane, &n2, &id).await;

    // The catalog reads would fail: the answer comes from the cache.
    let refused = || ControlPlaneError::Unavailable("not read".into());
    n2.script.fail("graph", refused(), 100);
    n2.script.fail("node", refused(), 100);
    for _ in 0..3 {
        assert_hint(&write(&n2, &id).await, "n1", "1");
    }

    // A graph whose hint is not cached is still read from the catalog.
    let other = create(&n1, json!({})).await;
    caught_up(&plane, &n2).await;
    assert_unavailable(&write(&n2, &other).await);
}

#[tokio::test]
async fn a_cached_hint_gives_way_when_the_control_plane_is_unreachable() {
    let (plane, [n1, n2, _n3]) = cluster("owners-unreachable").await;
    let id = create(&n1, json!({})).await;
    warm(&plane, &n2, &id).await;

    // At once, before the watch notices.
    n2.client.set_reachable(false);
    assert_unavailable(&write(&n2, &id).await);
    // The broken watch empties the cache.
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert!(!n2.cluster().owners().is_watched());
    assert_eq!(n2.cluster().owners().len(), 0);
    assert_unavailable(&write(&n2, &id).await);

    // Back, the node watches again (a second later) and reads the hint.
    n2.client.set_reachable(true);
    assert_hint(&write(&n2, &id).await, "n1", "1");
    for _ in 0..50 {
        if n2.cluster().owners().is_watched() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    caught_up(&plane, &n2).await;
    assert_hint(&write(&n2, &id).await, "n1", "1");
    assert_eq!(n2.cluster().owners().len(), 1);
}

#[tokio::test]
async fn a_cached_hint_gives_way_when_the_owner_loses_its_lease() {
    let (plane, [n1, n2, n3]) = cluster("owners-lease").await;
    let id = create(&n1, json!({})).await;
    warm(&plane, &n2, &id).await;

    plane.advance(Duration::from_secs(11));
    for node in [&n1, &n2, &n3] {
        node.cluster().renew().await.unwrap();
    }
    n2.cluster().join().await.unwrap();
    // At once, before the watch applies the expiry, and after.
    assert_unavailable(&write(&n2, &id).await);
    caught_up(&plane, &n2).await;
    assert_eq!(n2.cluster().owners().len(), 0);
    assert_unavailable(&write(&n2, &id).await);

    // The owner comes back and claims the next epoch.
    n1.cluster().join().await.unwrap();
    assert_hint(&write(&n2, &id).await, "n1", "2");
    caught_up(&plane, &n2).await;
    assert_hint(&write(&n2, &id).await, "n1", "2");
    assert_hint(&write(&n2, &id).await, "n1", "2");
}

#[tokio::test]
async fn a_cached_hint_follows_a_change_of_owner() {
    let (plane, [n1, n2, n3]) = cluster("owners-moved").await;
    let id = create(&n1, json!({})).await;
    warm(&plane, &n2, &id).await;

    let client = plane.connect();
    let record = client
        .begin_migration(NewMigration {
            graph: graph(&id),
            source: node_id("n1"),
            destination: node_id("n3"),
            token: TransferToken::generate().unwrap(),
        })
        .await
        .unwrap();
    let record = client
        .enter_cutover(graph(&id), record.revision, CutoverPosition(0))
        .await
        .unwrap();
    client
        .commit_migration(graph(&id), record.revision)
        .await
        .unwrap();
    // At once, before the watch applies the commit, and after.
    assert_hint(&write(&n2, &id).await, "n3", "1");
    caught_up(&plane, &n2).await;
    assert_hint(&write(&n2, &id).await, "n3", "1");
    assert_hint(&write(&n2, &id).await, "n3", "1");
    assert_eq!(n2.cluster().owners().len(), 1);
    drop((n1, n3));
}

#[tokio::test]
async fn the_watch_starts_once_the_control_plane_answers_and_ends_with_its_node() {
    let plane = MemoryControlPlane::new();
    let n1 = node(&plane, "n1", "owners-task").await;
    let n2 = node(&plane, "n2", "owners-task").await;
    n2.client.set_reachable(false);
    n2.cluster()
        .watch_owners(&tokio::runtime::Handle::current());
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert!(!n2.cluster().owners().is_watched());
    // It watches again a second later.
    n2.client.set_reachable(true);
    for _ in 0..50 {
        if n2.cluster().owners().is_watched() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    caught_up(&plane, &n2).await;

    // Gone with its node, at the next change.
    let cache = Arc::clone(n2.cluster().owners());
    drop(n2);
    create(&n1, json!({})).await;
    for _ in 0..1_000 {
        if Arc::strong_count(&cache) == 1 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(Arc::strong_count(&cache), 1);
    assert!(!cache.is_watched());
}
