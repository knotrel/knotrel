//! The official Rust client of a Knotrel server.
//!
//! **Experimental.** The whole public API of this crate is classified
//! Experimental and may change in a minor release
//! ([stability](https://github.com/knotrel/knotrel/blob/main/docs/stability.md)).
//!
//! Use this crate when your application talks to a running
//! `knotrel-server` over HTTP. To run a graph inside your own process
//! instead, use `knotrel-core`. The client depends on no other Knotrel
//! crate: no graph engine, server runtime, storage or etcd client.
//!
//! # First example: are two nodes connected?
//!
//! With a server running on `127.0.0.1:8080` (the default address of
//! `knotrel-server`):
//!
//! ```no_run
//! use knotrel_client::Client;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), knotrel_client::Error> {
//!     let client = Client::new("http://127.0.0.1:8080")?;
//!     let graph = client.default_graph();
//!     graph.link(1, 2).await?;
//!     println!("1 and 2 connected: {}", graph.connected(1, 2).await?);
//!     Ok(())
//! }
//! ```
//!
//! The same program is the crate's `connected` example
//! (`examples/connected.rs`).
//!
//! # Created graphs and cluster mode
//!
//! A graph created with [`Client::create_graph`] has an opaque [`GraphId`].
//! In cluster mode (ADR 0024) each created graph lives on one node, its
//! owner, and any other node answers its data routes with
//! `421 graph_not_owned` and the owner's client URL. The client then sends
//! the same request (method, path, body, idempotency key, credentials) to
//! the owner, if the owner's origin is trusted:
//!
//! ```no_run
//! use knotrel_client::{Client, CreateGraph, GraphMode};
//!
//! # async fn run() -> Result<(), knotrel_client::Error> {
//! let client = Client::builder()
//!     .endpoint("https://n1.graphs.example.com")?
//!     .trusted_endpoint("https://n2.graphs.example.com")?
//!     .trusted_endpoint("https://n3.graphs.example.com")?
//!     .build()?;
//! let created = client
//!     .create_graph(&CreateGraph::new().mode(GraphMode::Durable))
//!     .await?;
//! let graph = client.graph(created.id);
//! graph.link(1, 2).await?;
//! assert!(graph.connected(1, 2).await?);
//! # Ok(())
//! # }
//! ```
//!
//! Hint rules: at most three hints per request; a hint that names the node
//! that gave it, or the previous hint's node without a higher epoch, or an
//! earlier hint again, is a loop; an owner outside the trusted endpoints is
//! not contacted at all ([`RoutingErrorKind::UntrustedOwner`]); an
//! `https://` origin never leads to `http://`; and one deadline
//! ([`ClientBuilder::timeout`]) bounds every attempt of a call. The client
//! remembers each graph's last owner and forgets it on the next `421` or
//! `404`. It never follows an HTTP redirect.
//!
//! # Errors, retries and idempotency
//!
//! Every [`Error`] except [`Error::OutcomeUnknown`] means that the call
//! applied nothing. The client retries on its own only where the contract
//! guarantees that the previous attempt applied nothing:
//!
//! - `421 graph_not_owned` with a trusted owner: the hint is followed;
//! - `503 graph_moving`, during a planned move's write cutover: the client
//!   waits `Retry-After` and retries, a bounded number of times
//!   ([`ClientBuilder::max_moving_retries`]);
//! - a connection that could not be opened, for a created graph: the next
//!   endpoint is tried;
//! - `503 shutting_down`, from a node draining for a planned restart, for a
//!   created graph or a graph creation: the next endpoint that has not
//!   answered `shutting_down` is tried, each at most once, so the call ends
//!   with that answer when every endpoint drains. The default graph and
//!   `GET /v1/info` belong to the primary endpoint and are not retried.
//!
//! Every other `503`, and every transport error after the request was sent,
//! goes back to the caller. A write that was sent and got no answer saying
//! whether it was applied (a timeout, a closed connection,
//! `503 commit_unconfirmed`) is an [`Error::OutcomeUnknown`]. If the write
//! carries an [`IdempotencyKey`] that the server deduplicates (on a
//! `durable` graph, or a graph creation), the client resends it with the
//! same key and content ([`ClientBuilder::max_resends`]), and the server
//! answers with the original outcome. Otherwise the decision is yours.
//!
//! ```no_run
//! use knotrel_client::{Batch, Error, Graph, IdempotencyKey, Operation};
//!
//! # async fn run(graph: Graph) -> Result<(), Error> {
//! // Keep the key with the operation, so a resend carries the same one.
//! let batch = Batch::new([Operation::Link { source: 1, target: 2 }])
//!     .with_idempotency_key(IdempotencyKey::new("order-1234")?);
//! match graph.batch(&batch).await {
//!     Ok(results) => println!("applied: {results:?}"),
//!     Err(Error::OutcomeUnknown(unknown)) if unknown.safe_to_resend() => {
//!         // Durable graph: later, send `batch` again; it applies at most once.
//!     }
//!     Err(Error::OutcomeUnknown(_)) => {
//!         // No deduplication: read the graph before deciding.
//!     }
//!     Err(error) => {
//!         // Nothing was applied; `error.code()` has the Knotrel code.
//!         eprintln!("{error}");
//!     }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Trust and secrets
//!
//! Requests, credentials ([`Credentials`]) and payloads go only to the
//! configured endpoints and trusted origins. The `Debug` output of the
//! client and of its builder hides credentials and extra header values,
//! and the client's log events (through `tracing`) never contain them, nor
//! request bodies. The reserved `X-Knotrel-Auth-*` headers are the
//! gateway's: the client refuses to send them.

mod client;
mod config;
mod error;
mod model;
mod routing;
mod transport;

pub use client::{Client, Graph};
pub use config::{ClientBuilder, Credentials};
pub use error::{
    Error, Outcome, OutcomeUnknown, OwnerHint, RoutingError, RoutingErrorKind, ServerError,
    TransportError, TransportErrorKind,
};
pub use model::{
    Batch, ClusterInfo, CreateGraph, GraphId, GraphMode, GraphResource, IdempotencyKey, Operation,
    OperationResult, ServerInfo,
};
