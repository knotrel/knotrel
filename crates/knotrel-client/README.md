# knotrel-client

The official Rust client of a Knotrel server.

[![License: ELv2](https://img.shields.io/badge/License-Elastic%202.0-blue.svg)](LICENSE.md)

**Experimental, new in 1.5.** The whole public API of this crate is
classified Experimental and may change in a minor release
([stability](https://github.com/knotrel/knotrel/blob/main/docs/stability.md)).

Use this crate when your application talks to a running `knotrel-server`
over HTTP. To run a graph inside your own process instead, use
[`knotrel-core`](https://crates.io/crates/knotrel-core). The client depends
on no other Knotrel crate: no graph engine, server runtime, storage or etcd
client. The guide
[Using Knotrel from Rust](https://github.com/knotrel/knotrel/blob/main/docs/rust-client.md)
compares the two and covers configuration, retries and errors.

## Are two nodes connected?

```toml
[dependencies]
knotrel-client = "1.5"
tokio = { version = "1", features = ["macros", "rt"] }
```

With a server running on `127.0.0.1:8080` (the default address of
`knotrel-server`):

```rust
use knotrel_client::Client;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), knotrel_client::Error> {
    let client = Client::new("http://127.0.0.1:8080")?;
    let graph = client.default_graph();
    graph.link(1, 2).await?;
    println!("1 and 2 connected: {}", graph.connected(1, 2).await?);
    Ok(())
}
```

The same program is the `connected` example of the crate:

```sh
cargo run -p knotrel-client --example connected
```

It reads the server URL from `KNOTREL_URL` (default
`http://127.0.0.1:8080`).

## What it covers

- `GET /v1/info` (`Client::info`), and queries and mutations on the default
  graph (`Client::default_graph`).
- Created graphs: `Client::create_graph`, `Client::get_graph`, and
  operations and batches on a graph by its opaque `GraphId`
  (`Client::graph`). Node identifiers are `u64`, every value preserved.
- Reusable connections, one deadline per call (`ClientBuilder::timeout`),
  `http://` and `https://` endpoints (the operating system's certificate
  authorities, or your own PEM bundle), HTTP Basic or bearer credentials for
  a gateway.

## Cluster mode

In cluster mode each created graph lives on one node, and any other node
answers `421 graph_not_owned` with the owner's URL. The client sends the same
request to the owner if its origin is one you trust, follows at most three
hints, detects loops, never leaves `https://` for `http://` and never follows
an HTTP redirect:

```rust
use knotrel_client::{Client, CreateGraph, GraphMode};

async fn run() -> Result<(), knotrel_client::Error> {
    let client = Client::builder()
        .endpoint("https://n1.graphs.example.com")?
        .trusted_endpoint("https://n2.graphs.example.com")?
        .trusted_endpoint("https://n3.graphs.example.com")?
        .build()?;
    let created = client
        .create_graph(&CreateGraph::new().mode(GraphMode::Durable))
        .await?;
    let graph = client.graph(created.id);
    graph.link(1, 2).await?;
    assert!(graph.connected(1, 2).await?);
    Ok(())
}
```

An owner outside the trusted origins receives no request, credentials or
payload: the call fails with `RoutingErrorKind::UntrustedOwner`, which names
the owner, so you can add it with `trusted_endpoint`.

## Errors and retries

Every `Error` except `Error::OutcomeUnknown` means that the call applied
nothing, and keeps the HTTP status and the Knotrel error code
(`Error::server_error`, `Error::code`). The client retries on its own only
where the previous attempt applied nothing: a followed owner hint,
`503 graph_moving` after `Retry-After`, and an endpoint it could not connect
to or that answered `503 shutting_down` while draining for a restart (the
next endpoint is tried, each at most once). A write that was sent and got no clear answer is an
`Error::OutcomeUnknown`; with an `IdempotencyKey` on a durable graph, or on a
graph creation, the client resends it with the same key and content and the
server answers with the original outcome, so it applies at most once.

## License

[Elastic License 2.0](LICENSE.md).
