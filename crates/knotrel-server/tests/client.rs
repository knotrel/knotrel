//! The Rust client (`knotrel-client`) against a real standalone server:
//! the README example, created graphs, and writes whose answer is lost
//! after the commit. The server runs in this process on a loopback socket;
//! the lost answers come from the controlled fault proxy, which delivers
//! the request and closes the client's connection instead of relaying the
//! answer.

mod common;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use common::feeder::ControlledFaultProxy;
use knotrel_client::{
    Batch, Client, CreateGraph, Error, GraphId, GraphMode, IdempotencyKey, Operation,
    OperationResult, Outcome,
};
use knotrel_server::{ServerConfig, router_with_config};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// A unique data directory, removed on drop.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "knotrel-client-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Serves `config` on a loopback socket.
async fn serve(config: ServerConfig) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = router_with_config(config);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    address
}

/// `GET path` on `address`, without the client: the JSON body.
async fn get_json(address: SocketAddr, path: &str) -> serde_json::Value {
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).await.unwrap();
    let text = String::from_utf8(answer).unwrap();
    let body = text.split_once("\r\n\r\n").unwrap().1;
    serde_json::from_str(body).unwrap()
}

/// The state version of graph `id`: it advances by one per effective
/// mutation, so it counts how often a write was applied.
async fn state_version(address: SocketAddr, id: &GraphId) -> u64 {
    let stats = get_json(address, &format!("/v1/graphs/{id}/stats")).await;
    stats["state_version"].as_str().unwrap().parse().unwrap()
}

/// Three effective mutations: applied twice, they would advance the state
/// version by six.
fn three_changes(key: Option<&str>) -> Batch {
    let batch = Batch::new([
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
    ]);
    match key {
        Some(key) => batch.with_idempotency_key(IdempotencyKey::new(key).unwrap()),
        None => batch,
    }
}

#[tokio::test]
async fn the_readme_example_runs_against_a_real_server() {
    let address = serve(ServerConfig::default()).await;
    let url = format!("http://{address}");

    // The first example of the README and of the crate documentation.
    let client = Client::new(&url).unwrap();
    let graph = client.default_graph();
    graph.link(1, 2).await.unwrap();
    assert!(graph.connected(1, 2).await.unwrap());
    assert!(client.connected(2, 1).await.unwrap());

    let info = client.info().await.unwrap();
    assert_eq!(info.engine, "compact-bfs");
    assert!(info.cluster.is_none());
    assert!(!info.default_graph_is_durable());

    let error = client.connected(1, 3).await.unwrap_err();
    let server = error.server_error().unwrap();
    assert_eq!(
        (server.status, server.code.as_deref()),
        (404, Some("unknown_node"))
    );
    assert_eq!(error.outcome(), Outcome::NotApplied);
    let error = graph.link(4, 4).await.unwrap_err();
    assert_eq!(error.code(), Some("self_loop"));
    assert_eq!(error.outcome(), Outcome::NotApplied);
}

#[tokio::test]
async fn created_graphs_keep_their_identity_and_every_u64_node() {
    let dir = TempDir::new("created");
    let address = serve(ServerConfig::default().with_data_dir(&dir.0).unwrap()).await;
    let client = Client::new(&format!("http://{address}")).unwrap();

    let request = CreateGraph::new()
        .mode(GraphMode::Durable)
        .name("billing")
        .metadata("team", "payments")
        .with_idempotency_key(IdempotencyKey::new("create-billing").unwrap());
    let created = client.create_graph(&request).await.unwrap();
    assert!(created.is_durable());
    assert_eq!(created.name.as_deref(), Some("billing"));
    // The same key and body: the same graph, not a new one.
    assert_eq!(client.create_graph(&request).await.unwrap().id, created.id);
    let found = client.get_graph(&created.id).await.unwrap();
    assert_eq!((found.id.clone(), found.revision), (created.id.clone(), 1));

    let graph = client.graph(created.id.clone());
    let results = graph
        .batch(&Batch::new([
            Operation::Link {
                source: 0,
                target: u64::MAX,
            },
            Operation::Connected {
                source: u64::MAX,
                target: 0,
            },
            Operation::Connected {
                source: 0,
                target: 7,
            },
        ]))
        .await
        .unwrap();
    assert_eq!(results[0], OperationResult::Changed { changed: true });
    assert_eq!(results[1], OperationResult::Connected { connected: true });
    assert!(matches!(&results[2], OperationResult::Error { code, .. } if code == "unknown_node"));
    assert!(graph.connected(0, u64::MAX).await.unwrap());
    client.default_graph().add_node(u64::MAX).await.unwrap();

    let missing = GraphId::new("g_00000000-0000-4000-8000-000000000000").unwrap();
    let error = client.get_graph(&missing).await.unwrap_err();
    assert_eq!(error.code(), Some("graph_not_found"));
    let error = client.graph(missing).connected(0, 1).await.unwrap_err();
    assert_eq!(error.server_error().unwrap().status, 404);
}

/// A server with a data directory behind a fault proxy, a client of the
/// proxy that opens a connection per request (the proxy acts on the first
/// request of a connection), and a graph of `mode`.
async fn behind_proxy(
    dir: &TempDir,
    mode: GraphMode,
) -> (SocketAddr, ControlledFaultProxy, Client, GraphId) {
    let address = serve(ServerConfig::default().with_data_dir(&dir.0).unwrap()).await;
    let proxy = ControlledFaultProxy::start(address).await.unwrap();
    let client = Client::builder()
        .endpoint(&format!("http://{}", proxy.listen_addr()))
        .unwrap()
        .pool_idle_timeout(Duration::ZERO)
        .build()
        .unwrap();
    let id = client
        .create_graph(&CreateGraph::new().mode(mode))
        .await
        .unwrap()
        .id;
    (address, proxy, client, id)
}

#[tokio::test]
async fn a_durable_write_whose_answer_is_lost_is_resent_and_applies_once() {
    let dir = TempDir::new("lost-durable");
    let (address, proxy, client, id) = behind_proxy(&dir, GraphMode::Durable).await;
    let before = state_version(address, &id).await;

    proxy.arm_drop_response_matching("/batch").await;
    let results = client
        .graph(id.clone())
        .batch(&three_changes(Some("order-1")))
        .await
        .unwrap();
    assert_eq!(
        proxy.dropped_response_count(),
        1,
        "the first answer was lost"
    );
    assert_eq!(results, vec![OperationResult::Changed { changed: true }; 3]);
    assert_eq!(
        state_version(address, &id).await,
        before + 3,
        "applied once"
    );

    // The caller may resend the same batch later too: the original outcome
    // again, nothing applied.
    let again = client
        .graph(id.clone())
        .batch(&three_changes(Some("order-1")))
        .await
        .unwrap();
    assert_eq!(again, results);
    assert_eq!(state_version(address, &id).await, before + 3);

    // The same key with another batch is refused, and applies nothing.
    let other = Batch::new([Operation::AddNode { node: 99 }])
        .with_idempotency_key(IdempotencyKey::new("order-1").unwrap());
    let error = client.graph(id.clone()).batch(&other).await.unwrap_err();
    assert_eq!(error.code(), Some("idempotency_key_reused"));
    assert_eq!(error.outcome(), Outcome::NotApplied);
}

#[tokio::test]
async fn a_lost_answer_without_deduplication_is_an_unknown_outcome() {
    // A standalone graph ignores the key.
    let dir = TempDir::new("lost-standalone");
    let (address, proxy, client, id) = behind_proxy(&dir, GraphMode::Standalone).await;
    let before = state_version(address, &id).await;
    proxy.arm_drop_response_matching("/batch").await;
    let error = client
        .graph(id.clone())
        .batch(&three_changes(Some("order-2")))
        .await
        .unwrap_err();
    let Error::OutcomeUnknown(unknown) = &error else {
        panic!("{error:?}")
    };
    assert_eq!(
        unknown.idempotency_key.as_ref().unwrap().as_str(),
        "order-2"
    );
    assert!(!unknown.deduplicated && !unknown.safe_to_resend());
    assert_eq!(proxy.dropped_response_count(), 1);
    assert_eq!(
        state_version(address, &id).await,
        before + 3,
        "applied, once, and not resent"
    );

    // A durable graph without a key: nothing to deduplicate with.
    let dir = TempDir::new("lost-unkeyed");
    let (address, proxy, client, id) = behind_proxy(&dir, GraphMode::Durable).await;
    let before = state_version(address, &id).await;
    proxy.arm_drop_response_matching("/batch").await;
    let error = client
        .graph(id.clone())
        .batch(&three_changes(None))
        .await
        .unwrap_err();
    assert!(matches!(&error, Error::OutcomeUnknown(u) if u.idempotency_key.is_none()));
    assert_eq!(state_version(address, &id).await, before + 3);
}
