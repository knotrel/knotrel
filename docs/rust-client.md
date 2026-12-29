---
layout: default
title: Using Knotrel from Rust
---
# Using Knotrel from Rust

There are two ways to use Knotrel from a Rust program:

| You want | Use | What it is |
| --- | --- | --- |
| A connectivity graph inside your own process | [`knotrel-core`](https://docs.rs/knotrel-core) | The graph engines as a synchronous library: no server, no network, no async runtime. Your process owns the graph and its memory. |
| To talk to a running `knotrel-server` | [`knotrel-client`](https://docs.rs/knotrel-client) (experimental, new in 1.5) | An asynchronous HTTP client on tokio. The server owns the graphs: persistence, authentication, several created graphs, cluster mode. |

Pick `knotrel-core` when one process needs the graph and can rebuild it at
start. Pick `knotrel-client` when several processes share a graph, when the
graph must survive your process (durable graphs), or when it lives in a
cluster. The two crates are independent: `knotrel-client` does not depend on
`knotrel-core` or on any other Knotrel crate.

The whole public API of `knotrel-client` is classified Experimental and may
change in a minor release ([stability](stability.md)).

## A first program

```toml
[dependencies]
knotrel-client = "1.5"
tokio = { version = "1", features = ["macros", "rt"] }
```

With a server running on `127.0.0.1:8080`, the default address of
`knotrel-server` ([getting started](getting-started.md)):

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

`link` registers both nodes if needed and adds the edge. A `Client` is cheap
to clone and keeps its connections open between calls: create one per
application, not one per request.

The same exchange over plain HTTP, for any other language:

```sh
curl -s -X POST http://127.0.0.1:8080/v1/operations \
  -H 'content-type: application/json' \
  -d '{"op":"link","source":"1","target":"2"}'
# {"result":"changed","changed":true}
curl -s -X POST http://127.0.0.1:8080/v1/operations \
  -H 'content-type: application/json' \
  -d '{"op":"connected","source":"1","target":"2"}'
# {"result":"connected","connected":true}
```

Every route, body and error code is in the [HTTP API](http-api.md) and the
[OpenAPI specification](openapi.yaml). Node identifiers travel as decimal
strings, so every `u64` survives JSON parsers that read numbers as doubles.

## What the client covers

| Call | Route |
| --- | --- |
| `Client::info` | `GET /v1/info` |
| `Client::connected`, `Client::default_graph` | `POST /v1/operations`, `POST /v1/batch` on the default graph |
| `Client::create_graph` | `POST /v1/graphs` |
| `Client::get_graph` | `GET /v1/graphs/{graph_id}` |
| `Client::graph`, then `Graph::execute`, `Graph::batch`, `Graph::connected`, `Graph::link`, `Graph::cut`, `Graph::add_node` | `POST /v1/graphs/{graph_id}/operations` and `/batch` |

A `GraphId` is opaque: keep the value the server returned and pass it back
unchanged. Node identifiers are `u64`, and every value, up to `u64::MAX`,
reaches the server unchanged. Feeder sessions, imports, snapshots,
administration routes and the console are outside the client: use the HTTP
API for them.

### Compatibility

`knotrel-client` is released with the server and carries the same version
number. Each release is tested against `knotrel-server` of the same version,
standalone and in cluster mode. Use the client with a server of the same
minor version.

## Configuration

`Client::new(url)` uses the defaults below. `Client::builder()` sets
everything else:

```rust
use std::time::Duration;
use knotrel_client::{Client, Credentials};

fn client() -> Result<Client, knotrel_client::Error> {
    Client::builder()
        .endpoint("https://graphs.example.com")?
        .credentials(Credentials::basic("billing", "secret-from-your-vault"))
        .timeout(Duration::from_secs(10))
        .build()
}
```

| Setting | Default | Meaning |
| --- | --- | --- |
| `endpoint(url)` | none, required | A node or gateway the client sends requests to. Several endpoints: the first is the primary, the others are tried in order when a connection cannot be opened, for created graphs and graph creation. An origin only, `http://` or `https://`, without a path. |
| `trusted_endpoint(url)` | none | An origin the client may follow an owner hint to, without sending it requests first (cluster mode). |
| `timeout` | 30 s | One deadline for the whole call: every connection, hint, retry and resend. |
| `connect_timeout` | 5 s | The most time to open one connection, TLS included. |
| `pool_idle_timeout` | 2 s | How long an idle connection is kept for reuse. Keep it below the server's idle timeout (`KNOTREL_HEADER_READ_TIMEOUT_MS`, 5 s by default). |
| `credentials` | none | HTTP Basic or bearer credentials, for a gateway in front of the server. |
| `header(name, value)` | none | An extra header on every request. `X-Knotrel-Auth-*` headers are refused: the gateway sets them after it verifies the caller. |
| `max_moving_retries` | 5 | Retries of one call after `503 graph_moving`. |
| `max_resends` | 2 | Resends of one write whose outcome is unknown, when the server deduplicates it. |
| `add_root_certificates_pem` | the operating system's | Certificate authorities trusted for `https://` endpoints, instead of the operating system's. |
| `client_certificate_pem(chain, key)` | none | A certificate and its key, for a server with [`KNOTREL_AUTH=client-certificate`](http-api.md#client-certificates). Build a new client to renew it. |

The client sends credentials, headers and request bodies only to the
configured endpoints and trusted origins. The `Debug` output of the client
and of its builder hides credentials and header values, and its log events
(through `tracing`) contain neither them nor request bodies or node
identifiers.

## Cluster mode

In [cluster mode](cluster-deployment.md) each created graph lives on one
node, its owner. Any other node answers the graph's routes with
`421 graph_not_owned` and the owner's client URL. The client then sends the
same request (method, path, body, idempotency key and credentials) to the
owner, following the
[hint rules](cluster-deployment.md#following-owner-hints):

- it follows at most three hints for one call;
- it stops at a hint that names the node that gave it, or the previous
  hint's node without a higher epoch, or an earlier hint again
  (`RoutingErrorKind::Loop`): a node's advertised URL is probably wrong, or
  ownership is changing;
- it never follows an `https://` origin to `http://`
  (`RoutingErrorKind::Downgrade`);
- it contacts an owner only if its origin is one of the endpoints or trusted
  endpoints. Any other owner receives nothing: no request, no credentials,
  no payload (`RoutingErrorKind::UntrustedOwner`);
- it never follows an HTTP redirect, whatever its target.

The client remembers each graph's last owner and sends the next call there
first, and forgets it on the next `421` or `404`. The default graph has no
owner: it is the primary endpoint's own, and its routes never answer 421.

### Trusted nodes

List every node of the cluster, as its advertised URL
(`KNOTREL_CLUSTER_ADVERTISE_URL`) reads:

```rust
use knotrel_client::Client;

fn client() -> Result<Client, knotrel_client::Error> {
    Client::builder()
        .endpoint("https://n1.graphs.example.com")?
        .trusted_endpoint("https://n2.graphs.example.com")?
        .trusted_endpoint("https://n3.graphs.example.com")?
        .build()
}
```

When a node joins the cluster, add its URL to the list and rebuild the
client. Until then, a call to a graph it owns fails with
`Error::Routing` of kind `UntrustedOwner`; the error keeps the 421 answer,
whose `owner` names the node and its URL, so the failure says which origin
to add. Behind a single gateway that routes to every node, the gateway is
the only endpoint and the nodes advertise URLs under it; trust exactly
those.

## Errors

Every `Error` except `Error::OutcomeUnknown` means that the call applied
nothing.

| Variant | When | Applied? |
| --- | --- | --- |
| `Server` | The server answered with an error. `ServerError` keeps the HTTP status, the Knotrel `code`, the `message`, `Retry-After` and, for a 421, the owner. `Error::code()` returns the code. | No |
| `Routing` | A 421 hint was not followed, for the `RoutingErrorKind` given. The 421 answer is kept. | No |
| `Transport` | A connection, TLS or timeout failure. For a query, or for a write that was never sent (`TransportError::sent` is false). | No |
| `OutcomeUnknown` | A write was sent and no answer says whether it was applied: a timeout or closed connection after sending, `503 commit_unconfirmed`, an unreadable answer. | **Unknown** |
| `Protocol` | The server's answer did not match the API, for a query. | No |
| `InvalidArgument` | A URL, header, identifier or key was refused before anything was sent. | No |

`Error::outcome()` returns `Outcome::NotApplied` or `Outcome::Unknown`.

## Retries

The client retries on its own only when the previous attempt applied
nothing:

- a `421 graph_not_owned` with a trusted owner: it follows the hint;
- a `503 graph_moving`, during the write cutover of a planned move: it waits
  `Retry-After` and retries, up to `max_moving_retries`, if the wait fits in
  the deadline;
- a connection that could not be opened, for a created graph: it tries the
  next endpoint;
- a `503 shutting_down`, from a node draining for a planned restart, for a
  created graph or a graph creation: it sends the same request to the next
  endpoint that has not answered `shutting_down` during the call. Each node
  is tried at most once, and the call ends with the `shutting_down` answer
  when every endpoint drains, or when the next node points back at the
  draining owner. The default graph and `GET /v1/info` belong to the primary
  endpoint, so their `shutting_down` comes back to you. List more than one
  endpoint for this retry to help.

Every other `503` (`busy`, `graph_owner_unavailable`, ...)
and every transport failure after a request was sent goes back to you,
because the client cannot tell whether a retry is safe for your
application. `ServerError::retry_after` gives the server's advice when there
is one.

### Writes whose outcome is unknown

A write that was sent and got no answer may have been applied. The server
tells two cases apart only with an `Idempotency-Key`, and only where it
deduplicates: on a [durable graph](http-api.md#durable-graphs-experimental-new-in-14)
(the last 10 000 keys of the graph, which move with it to a new owner) and
on graph creation (24 hours). Other graphs ignore the key.

Choose the key yourself and keep it with the operation, so that a resend
carries the same key and the same content:

```rust
use knotrel_client::{Batch, Error, Graph, IdempotencyKey, Operation};

async fn record_order(graph: &Graph, order_id: &str) -> Result<(), Error> {
    let batch = Batch::new([
        Operation::Link { source: 1, target: 2 },
        Operation::Cut { source: 2, target: 3 },
    ])
    .with_idempotency_key(IdempotencyKey::new(&format!("order-{order_id}"))?);
    match graph.batch(&batch).await {
        Ok(results) => println!("applied once: {results:?}"),
        Err(Error::OutcomeUnknown(unknown)) if unknown.safe_to_resend() => {
            // Send the same `batch` again later: it applies at most once.
            return Err(Error::OutcomeUnknown(unknown));
        }
        Err(Error::OutcomeUnknown(unknown)) => {
            // Not deduplicated: read the graph before deciding.
            return Err(Error::OutcomeUnknown(unknown));
        }
        Err(error) => return Err(error), // nothing applied
    }
    Ok(())
}
```

When the write carries a key and the server deduplicates it, the client
first resends it on its own, with the same key and content, up to
`max_resends` times within the deadline; the server answers with the
original outcome, so the write applies once. Only when that does not settle
it does the call end with `OutcomeUnknown`, whose `safe_to_resend()` is then
true. Without a key, or on a graph that does not deduplicate, the client
never resends a write: it returns `OutcomeUnknown` with `safe_to_resend()`
false. A key reused with a different batch is refused with
`422 idempotency_key_reused`, and applies nothing. `IdempotencyKey::random()`
makes a fresh key when you have no natural one; store it before the first
attempt.
