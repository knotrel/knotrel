//! The client and its graph handles.

use std::sync::Arc;

use bytes::Bytes;
use http::{HeaderValue, Method};
use serde::de::DeserializeOwned;

use crate::config::{ClientBuilder, Settings};
use crate::error::{Error, OutcomeUnknown};
use crate::model::{
    Batch, BatchAnswer, BatchBody, CreateGraph, GraphId, GraphResource, IdempotencyKey, Operation,
    OperationResult, ServerInfo,
};
use crate::routing::{Call, Dedup, Router, Scope};
use crate::transport::Prepared;

/// An asynchronous client of a Knotrel server or cluster.
///
/// Cloning is cheap: clones share their connections and their memory of
/// graph owners. It needs a Tokio runtime.
///
/// ```no_run
/// use knotrel_client::Client;
///
/// # async fn run() -> Result<(), knotrel_client::Error> {
/// let client = Client::new("http://127.0.0.1:8080")?;
/// client.default_graph().link(1, 2).await?;
/// assert!(client.connected(1, 2).await?);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Client {
    pub(crate) router: Arc<Router>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("settings", &self.router.settings)
            .finish()
    }
}

impl Client {
    /// A client of the single endpoint `url` (an `http://` or `https://`
    /// origin) with the default settings.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if `url` is not an origin.
    pub fn new(url: &str) -> Result<Self, Error> {
        ClientBuilder::new().endpoint(url)?.build()
    }

    /// A builder, for several endpoints, trusted nodes, credentials or
    /// other settings.
    pub fn builder() -> ClientBuilder {
        ClientBuilder::new()
    }

    pub(crate) fn from_settings(settings: Settings) -> Result<Self, Error> {
        Ok(Self {
            router: Arc::new(Router::new(Arc::new(settings))?),
        })
    }

    /// `GET /v1/info` on the primary endpoint: that node's configuration.
    ///
    /// # Errors
    ///
    /// See [`Error`]; a read never has an unknown outcome.
    pub async fn info(&self) -> Result<ServerInfo, Error> {
        let call = read(Scope::Node, "/v1/info");
        self.json(&call).await
    }

    /// Whether nodes `source` and `target` of the primary endpoint's
    /// default graph are connected; the same as
    /// `client.default_graph().connected(source, target)`.
    ///
    /// # Errors
    ///
    /// [`Error::Server`] with code `unknown_node` if either node does not
    /// exist; see [`Error`] for the rest.
    pub async fn connected(&self, source: u64, target: u64) -> Result<bool, Error> {
        self.default_graph().connected(source, target).await
    }

    /// The primary endpoint's default graph (the single-graph routes). It
    /// belongs to that node: its requests never go to another node.
    pub fn default_graph(&self) -> Graph {
        Graph {
            client: self.clone(),
            id: None,
        }
    }

    /// The created graph `id`. In cluster mode its requests reach the
    /// graph's owner by following owner hints.
    pub fn graph(&self, id: GraphId) -> Graph {
        Graph {
            client: self.clone(),
            id: Some(id),
        }
    }

    /// `GET /v1/graphs/{graph_id}`: the graph's resource, from any node of
    /// a cluster.
    ///
    /// # Errors
    ///
    /// [`Error::Server`] with code `graph_not_found` if the graph does not
    /// exist for the caller's tenant; see [`Error`] for the rest.
    pub async fn get_graph(&self, id: &GraphId) -> Result<GraphResource, Error> {
        let call = read(Scope::Graph(id.clone()), &format!("/v1/graphs/{id}"));
        self.json(&call).await
    }

    /// `POST /v1/graphs`: creates a graph. With an idempotency key, the
    /// client resends a creation whose outcome is unknown, and the server
    /// returns the graph the first request created.
    ///
    /// # Errors
    ///
    /// [`Error::OutcomeUnknown`] if the graph may have been created; see
    /// [`Error`] for the rest.
    pub async fn create_graph(&self, request: &CreateGraph) -> Result<GraphResource, Error> {
        let body =
            serde_json::to_vec(request).map_err(|error| Error::Protocol(error.to_string()))?;
        // Any node of a cluster takes a creation; a replay of its key on a
        // node other than the owner answers 421 with the owner's hint.
        let call = write(
            Scope::Any,
            "/v1/graphs",
            body,
            request.idempotency_key().cloned(),
            Dedup::Creation,
        );
        self.json(&call).await
    }

    /// Sends `call` and decodes the successful answer. An unreadable answer
    /// to a write leaves its outcome unknown.
    async fn json<T: DeserializeOwned>(&self, call: &Call) -> Result<T, Error> {
        let answer = self.router.call(call).await?;
        serde_json::from_slice(&answer.body).map_err(|error| {
            let error = Error::Protocol(error.to_string());
            if matches!(call.dedup, Dedup::Read) {
                error
            } else {
                Error::OutcomeUnknown(OutcomeUnknown {
                    idempotency_key: call.key.clone(),
                    deduplicated: false,
                    cause: Box::new(error),
                })
            }
        })
    }
}

fn read(scope: Scope, path: &str) -> Call {
    Call {
        prepared: Prepared {
            method: Method::GET,
            path: path.to_owned(),
            body: None,
            idempotency_key: None,
        },
        scope,
        dedup: Dedup::Read,
        key: None,
    }
}

fn write(
    scope: Scope,
    path: &str,
    body: Vec<u8>,
    key: Option<IdempotencyKey>,
    dedup: Dedup,
) -> Call {
    // A key is printable ASCII, which is always a valid header value.
    let header = key
        .as_ref()
        .map(|key| HeaderValue::from_str(key.as_str()).expect("a key is printable ASCII"));
    Call {
        prepared: Prepared {
            method: Method::POST,
            path: path.to_owned(),
            body: Some(Bytes::from(body)),
            idempotency_key: header,
        },
        scope,
        dedup,
        key,
    }
}

/// A graph: the default graph of the primary endpoint, or a created graph.
///
/// ```no_run
/// use knotrel_client::{Batch, Client, GraphId, IdempotencyKey, Operation};
///
/// # async fn run(client: Client, id: GraphId) -> Result<(), knotrel_client::Error> {
/// let graph = client.graph(id);
/// let batch = Batch::new([Operation::Link { source: 1, target: 2 }])
///     .with_idempotency_key(IdempotencyKey::random());
/// graph.batch(&batch).await?;
/// assert!(graph.connected(1, 2).await?);
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct Graph {
    client: Client,
    id: Option<GraphId>,
}

impl Graph {
    /// The created graph's identifier; `None` for the default graph.
    pub fn id(&self) -> Option<&GraphId> {
        self.id.as_ref()
    }

    fn base(&self) -> String {
        match &self.id {
            Some(id) => format!("/v1/graphs/{id}"),
            None => "/v1".to_owned(),
        }
    }

    fn scope(&self) -> Scope {
        match &self.id {
            Some(id) => Scope::Graph(id.clone()),
            None => Scope::Node,
        }
    }

    fn dedup(&self, queries_only: bool) -> Dedup {
        match (&self.id, queries_only) {
            (_, true) => Dedup::Read,
            (Some(id), false) => Dedup::Graph(id.clone()),
            (None, false) => Dedup::DefaultGraph,
        }
    }

    /// Runs one operation (`POST …/operations`), without an idempotency
    /// key; use [`Self::batch`] for a keyed write.
    ///
    /// # Errors
    ///
    /// [`Error::Server`] for a failed operation (for example
    /// `unknown_node`, `self_loop`); [`Error::OutcomeUnknown`] if a
    /// mutation may have been applied; see [`Error`] for the rest.
    pub async fn execute(&self, operation: Operation) -> Result<OperationResult, Error> {
        let body = serde_json::to_vec(&operation).expect("an operation always serializes");
        let call = write(
            self.scope(),
            &format!("{}/operations", self.base()),
            body,
            None,
            self.dedup(operation.is_query()),
        );
        self.client.json(&call).await
    }

    /// Runs a batch (`POST …/batch`), with its idempotency key if any. The
    /// results correspond to the operations one to one; an operation that
    /// failed is an [`OperationResult::Error`], and later ones still ran.
    ///
    /// # Errors
    ///
    /// [`Error::OutcomeUnknown`] if the batch has a mutation and may have
    /// been applied: resend the same `Batch` if
    /// [`OutcomeUnknown::safe_to_resend`] says so. See [`Error`] for the
    /// rest.
    pub async fn batch(&self, batch: &Batch) -> Result<Vec<OperationResult>, Error> {
        let operations = batch.operations();
        let body =
            serde_json::to_vec(&BatchBody { operations }).expect("operations always serialize");
        let queries_only = batch.is_query();
        let call = write(
            self.scope(),
            &format!("{}/batch", self.base()),
            body,
            batch.idempotency_key().cloned(),
            self.dedup(queries_only),
        );
        let answer: BatchAnswer = self.client.json(&call).await?;
        Ok(answer.results)
    }

    /// Whether `source` and `target` are connected.
    ///
    /// # Errors
    ///
    /// [`Error::Server`] with code `unknown_node` if either node does not
    /// exist; see [`Error`] for the rest.
    pub async fn connected(&self, source: u64, target: u64) -> Result<bool, Error> {
        match self
            .execute(Operation::Connected { source, target })
            .await?
        {
            OperationResult::Connected { connected } => Ok(connected),
            other => Err(unexpected(&other)),
        }
    }

    /// Inserts the edge `source`–`target`; whether the graph changed.
    ///
    /// # Errors
    ///
    /// See [`Self::execute`].
    pub async fn link(&self, source: u64, target: u64) -> Result<bool, Error> {
        changed(self.execute(Operation::Link { source, target }).await?)
    }

    /// Removes the edge `source`–`target`; whether the graph changed.
    ///
    /// # Errors
    ///
    /// See [`Self::execute`].
    pub async fn cut(&self, source: u64, target: u64) -> Result<bool, Error> {
        changed(self.execute(Operation::Cut { source, target }).await?)
    }

    /// Adds the isolated node `node`; whether the graph changed.
    ///
    /// # Errors
    ///
    /// See [`Self::execute`].
    pub async fn add_node(&self, node: u64) -> Result<bool, Error> {
        changed(self.execute(Operation::AddNode { node }).await?)
    }
}

/// The `changed` flag of a mutation's result. A result of another shape
/// leaves the mutation's outcome unknown.
fn changed(result: OperationResult) -> Result<bool, Error> {
    match result {
        OperationResult::Changed { changed } => Ok(changed),
        other => Err(Error::OutcomeUnknown(OutcomeUnknown {
            idempotency_key: None,
            deduplicated: false,
            cause: Box::new(unexpected(&other)),
        })),
    }
}

/// A result of another shape than the operation's.
fn unexpected(result: &OperationResult) -> Error {
    Error::Protocol(format!("unexpected result {result:?}"))
}
