//! The cluster contract of the HTTP API ([ADR 0027], [ADR 0030]) on three
//! nodes sharing one in-memory control plane:
//!
//! - a no-effect answer (421 `graph_not_owned`, 503
//!   `graph_owner_unavailable`, 503 `graph_moving`) changes nothing on any
//!   node: no graph state, no catalog entry, and no idempotency window (the
//!   same key applies afresh on the owner);
//! - a client that follows the owner hint reaches the owner;
//! - after 503 `commit_unconfirmed`, a retry with the same key on the owner
//!   settles the outcome, and the write applies once;
//! - a creation key is decided cluster-wide: a replay finds the graph, and
//!   the same key with another body is refused, on every node.
//!
//! [ADR 0027]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0027-owner-routing-and-no-effect-answers.md
//! [ADR 0030]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md

use super::*;

/// Three joined nodes and their control plane.
async fn cluster(test: &str) -> (MemoryControlPlane, [Node; 3]) {
    let plane = MemoryControlPlane::new();
    let nodes = [
        node(&plane, "n1", test).await,
        node(&plane, "n2", test).await,
        node(&plane, "n3", test).await,
    ];
    (plane, nodes)
}

fn name(node: &Node) -> &str {
    node.cluster().inner.node.as_str()
}

/// A durable write with `key` that adds two nodes when it applies.
async fn write(node: &Node, id: &str, key: &str) -> (StatusCode, HeaderMap, Value) {
    send(
        node,
        "POST",
        &format!("/v1/graphs/{id}/operations"),
        &[("idempotency-key", key)],
        Some(
            json!({"op": "link", "source": format!("{}", 2 * fingerprint(key)),
                    "target": format!("{}", 2 * fingerprint(key) + 1)}),
        ),
    )
    .await
}

/// A number of `key` (FNV-1a, below 10^15), so each key links its own
/// two nodes.
fn fingerprint(key: &str) -> u64 {
    let hash = key.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    });
    hash % 1_000_000_000_000_000
}

/// What every node shows of graph `id` (whether it has a local copy, and
/// the counts it serves) and the graph's catalog entry.
async fn observe(plane: &MemoryControlPlane, nodes: &[Node], id: &str) -> Value {
    let local = knotrel_runtime::GraphId::parse(id).unwrap();
    let tenant = knotrel_runtime::TenantId::local_default();
    let mut seen = serde_json::Map::new();
    for node in nodes {
        let stats = if node.cluster().serves(&local) {
            let path = format!("/v1/graphs/{id}/stats");
            let (status, _, body) = send(node, "GET", &path, &[], None).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            json!({"nodes": body["node_count"], "edges": body["edge_count"]})
        } else {
            Value::Null
        };
        let copy = node.service.runtime().get(&tenant, &local).is_ok();
        seen.insert(name(node).into(), json!({"copy": copy, "stats": stats}));
    }
    let entry = plane.connect().graph(graph(id)).await.unwrap().unwrap();
    seen.insert(
        "catalog".into(),
        json!({
            "owner": entry.value.owner.as_str(),
            "epoch": entry.value.epoch.get(),
            "revision": format!("{:?}", entry.revision),
            "state": format!("{:?}", entry.value.state),
            "record": entry.value.record,
        }),
    );
    Value::Object(seen)
}

/// The node counts `owner` serves for `id`.
async fn node_count(owner: &Node, id: &str) -> u64 {
    let (_, _, body) = send(owner, "GET", &format!("/v1/graphs/{id}/stats"), &[], None).await;
    body["node_count"]
        .as_u64()
        .or_else(|| body["node_count"].as_str().and_then(|n| n.parse().ok()))
        .unwrap()
}

/// `key` was never committed: on the owner it applies afresh (two new
/// nodes), and its retry is answered from the window without applying again.
async fn applies_afresh(owner: &Node, id: &str, key: &str) {
    let before = node_count(owner, id).await;
    let (status, _, first) = write(owner, id, key).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(
        node_count(owner, id).await,
        before + 2,
        "{key} applied once"
    );
    let (status, _, again) = write(owner, id, key).await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again, first, "{key} answered from the window");
    assert_eq!(
        node_count(owner, id).await,
        before + 2,
        "{key} not applied twice"
    );
}

#[tokio::test]
async fn a_no_effect_answer_changes_nothing_on_any_node() {
    let (plane, nodes) = cluster("contract-no-effect").await;
    let [n1, n2, n3] = &nodes;
    let id = create(n1, json!({"mode": "durable"})).await;
    let (status, _, body) = write(n1, &id, "seed").await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // 421 on a node that does not own the graph.
    let before = observe(&plane, &nodes, &id).await;
    for other in [n2, n3] {
        let (status, _, body) = write(other, &id, "k-elsewhere").await;
        assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{body}");
        assert_eq!(body["code"], "graph_not_owned");
    }
    assert_eq!(observe(&plane, &nodes, &id).await, before);
    applies_afresh(n1, &id, "k-elsewhere").await;

    // 503 when the answering node cannot read the catalog.
    let before = observe(&plane, &nodes, &id).await;
    n2.client.set_reachable(false);
    let (status, _, body) = write(n2, &id, "k-unreachable").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "graph_owner_unavailable");
    n2.client.set_reachable(true);
    assert_eq!(observe(&plane, &nodes, &id).await, before);
    applies_afresh(n1, &id, "k-unreachable").await;

    // 503 while the owner has no lease, on the owner and elsewhere.
    let served = before[name(n1)]["stats"].clone();
    let before = node_count(n1, &id).await;
    plane.advance(Duration::from_secs(11));
    for node in &nodes {
        node.cluster().renew().await.unwrap();
    }
    for node in [n2, n3] {
        node.cluster().join().await.unwrap();
    }
    for node in &nodes {
        let (status, _, body) = write(node, &id, "k-no-lease").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["code"], "graph_owner_unavailable");
    }
    let seen = observe(&plane, &nodes, &id).await;
    for node in &nodes {
        assert_eq!(seen[name(node)]["stats"], Value::Null);
    }
    // The owner comes back with the graph as it was.
    n1.cluster().join().await.unwrap();
    assert_eq!(node_count(n1, &id).await, before);
    assert_ne!(served, Value::Null);
    applies_afresh(n1, &id, "k-no-lease").await;

    // 503 graph_moving on the node a committed move goes to.
    let before = observe(&plane, &nodes, &id).await;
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
    let (status, headers, body) = write(n3, &id, "k-moving").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "graph_moving");
    assert!(headers.contains_key("retry-after"));
    let after = observe(&plane, &nodes, &id).await;
    for node in &nodes {
        assert_eq!(after[name(node)], before[name(node)], "{}", name(node));
    }
}

#[tokio::test]
async fn a_client_following_the_owner_hint_reaches_the_owner() {
    let (_plane, nodes) = cluster("contract-hint").await;
    let [n1, n2, n3] = &nodes;
    let id = create(n1, json!({"mode": "durable"})).await;
    let by_url = |url: &Value| {
        nodes
            .iter()
            .find(|node| url == &json!(format!("https://{}.example:8080", name(node))))
            .unwrap()
    };

    let (status, _, refused) = write(n2, &id, "follow").await;
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{refused}");
    assert_eq!(refused["owner"]["node"], "n1");
    assert_eq!(refused["owner"]["epoch"], "1");
    let owner = by_url(&refused["owner"]["url"]);
    let (status, _, first) = write(owner, &id, "follow").await;
    assert_eq!(status, StatusCode::OK, "{first}");

    // Another node gives the same hint; the owner answers the retry from
    // the window.
    let (status, _, again) = write(n3, &id, "follow").await;
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST);
    assert_eq!(again["owner"], refused["owner"]);
    let (status, _, replayed) = write(by_url(&again["owner"]["url"]), &id, "follow").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(replayed, first);
    assert_eq!(node_count(n1, &id).await, 2);

    // Reads follow the same hint.
    let path = format!("/v1/graphs/{id}/stats");
    let (status, _, refused) = send(n3, "GET", &path, &[], None).await;
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{refused}");
    let (status, _, stats) = send(by_url(&refused["owner"]["url"]), "GET", &path, &[], None).await;
    assert_eq!(status, StatusCode::OK, "{stats}");
}

#[tokio::test]
async fn a_retry_with_the_same_key_settles_an_unconfirmed_commit() {
    let (plane, nodes) = cluster("contract-unconfirmed").await;
    let [n1, n2, _] = &nodes;
    let id = create(n1, json!({"mode": "durable"})).await;

    // The lease deadline passes at each clock reading of a write, until one
    // is applied but not confirmed.
    let mut settled = false;
    for n in 0..64 {
        let key = format!("unconfirmed-{n}");
        let before = node_count(n1, &id).await;
        n1.clock.arm(n);
        let (status, _, body) = write(n1, &id, &key).await;
        let tripped = n1.clock.disarm();
        assert!(
            tripped,
            "the write ended before reading the clock {n} times"
        );
        n1.cluster().renew().await.unwrap();
        if body["code"] != "commit_unconfirmed" {
            continue;
        }
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        // Elsewhere the retry is sent to the owner, and changes nothing.
        let (status, _, hint) = write(n2, &id, &key).await;
        assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{hint}");
        let (status, _, retried) = write(n1, &id, &key).await;
        assert_eq!(status, StatusCode::OK, "{retried}");
        assert_eq!(node_count(n1, &id).await, before + 2, "applied once");
        settled = true;
        break;
    }
    assert!(settled, "no write was left unconfirmed");
    let entry = plane.connect().graph(graph(&id)).await.unwrap().unwrap();
    assert_eq!(entry.value.owner.as_str(), "n1");
}

#[tokio::test]
async fn a_creation_key_is_replayed_or_refused_on_every_node() {
    let (plane, nodes) = cluster("contract-creation").await;
    let [n1, n2, n3] = &nodes;
    let key = [("idempotency-key", "orders-1")];
    let body = json!({"name": "orders", "mode": "durable"});

    let (status, _, first) = send(n1, "POST", "/v1/graphs", &key, Some(body.clone())).await;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    let (status, _, replay) = send(n1, "POST", "/v1/graphs", &key, Some(body.clone())).await;
    assert_eq!(status, StatusCode::CREATED, "{replay}");
    assert_eq!(replay["id"], first["id"]);
    for other in [n2, n3] {
        let (status, _, hint) = send(other, "POST", "/v1/graphs", &key, Some(body.clone())).await;
        assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{hint}");
        assert_eq!(hint["owner"]["node"], "n1");
    }
    let other = json!({"name": "invoices", "mode": "durable"});
    for node in &nodes {
        let (status, _, reused) = send(node, "POST", "/v1/graphs", &key, Some(other.clone())).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{reused}");
        assert_eq!(reused["code"], "idempotency_key_reused");
    }
    let counts: Vec<_> = nodes.iter().map(local_graphs).collect();
    assert_eq!(counts, [1, 0, 0]);
    let page = plane
        .connect()
        .list_graphs(TenantId::local_default(), None, 10)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);

    // While its owner has no lease, a replay creates nothing anywhere.
    plane.advance(Duration::from_secs(11));
    for node in &nodes {
        node.cluster().renew().await.unwrap();
    }
    n2.cluster().join().await.unwrap();
    let (status, _, body) = send(n2, "POST", "/v1/graphs", &key, Some(body)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "graph_owner_unavailable");
    assert_eq!(
        nodes.iter().map(local_graphs).collect::<Vec<_>>(),
        [1, 0, 0]
    );
}
