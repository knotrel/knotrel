//! Scripted HTTP nodes for the client's tests: each records the requests
//! and connections it receives and answers as a test script says, including
//! answers no real server gives on demand (a connection closed after the
//! request was read, an answer that never comes).

#![allow(dead_code, reason = "each test file uses part of the support")]

use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{HeaderMap, Request, Response};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::net::TcpListener;

/// A request a node received.
#[derive(Clone, Debug)]
pub struct Seen {
    pub method: String,
    pub path: String,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl Seen {
    pub fn header(&self, name: &str) -> Option<String> {
        self.headers
            .get(name)
            .map(|value| value.to_str().unwrap().to_owned())
    }
}

/// How a node answers one request.
pub enum Reply {
    /// A JSON answer.
    Json(u16, Value),
    /// A JSON answer with extra headers.
    JsonWith(u16, Value, Vec<(&'static str, String)>),
    /// A raw answer body.
    Raw(u16, &'static str),
    /// The connection is closed after the request was read, without an
    /// answer.
    Drop,
    /// No answer, ever.
    Hang,
}

type Handler = dyn Fn(&Seen, usize) -> Reply + Send + Sync;

/// A scripted node.
pub struct Node {
    pub url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
    connections: Arc<AtomicUsize>,
}

impl Node {
    /// The requests received so far.
    pub fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    /// The connections accepted so far.
    pub fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }
}

/// An endpoint that refuses connections for as long as the returned socket
/// lives: the socket holds the port, bound and not listening, so no other
/// test can take it while the test that refuses on it runs.
pub fn refused() -> (tokio::net::TcpSocket, String) {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let url = format!("http://{}", socket.local_addr().unwrap());
    (socket, url)
}

/// Starts a node that answers each request with `handler(request, n)`,
/// where `n` counts the node's requests from 0.
pub async fn node(handler: impl Fn(&Seen, usize) -> Reply + Send + Sync + 'static) -> Node {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let connections = Arc::new(AtomicUsize::new(0));
    let handler: Arc<Handler> = Arc::new(handler);
    let (state, count) = (Arc::clone(&seen), Arc::clone(&connections));
    tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            count.fetch_add(1, Ordering::SeqCst);
            let (state, handler) = (Arc::clone(&state), Arc::clone(&handler));
            tokio::spawn(async move {
                let service = service_fn(move |request: Request<Incoming>| {
                    let (state, handler) = (Arc::clone(&state), Arc::clone(&handler));
                    async move { answer(request, &state, &*handler).await }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(tcp), service)
                    .await;
            });
        }
    });
    Node {
        url,
        seen,
        connections,
    }
}

/// An error that makes hyper close the connection without an answer.
#[derive(Debug)]
struct Closed;

impl std::fmt::Display for Closed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("closed by the script")
    }
}

impl std::error::Error for Closed {}

async fn answer(
    request: Request<Incoming>,
    state: &Mutex<Vec<Seen>>,
    handler: &Handler,
) -> Result<Response<Full<Bytes>>, Closed> {
    let (parts, body) = request.into_parts();
    let body = body.collect().await.unwrap().to_bytes();
    let seen = Seen {
        method: parts.method.to_string(),
        path: parts.uri.to_string(),
        headers: parts.headers,
        body,
    };
    let n = {
        let mut state = state.lock().unwrap();
        state.push(seen.clone());
        state.len() - 1
    };
    let (status, body, headers) = match handler(&seen, n) {
        Reply::Json(status, value) => (status, value.to_string(), Vec::new()),
        Reply::JsonWith(status, value, headers) => (status, value.to_string(), headers),
        Reply::Raw(status, text) => (status, text.to_owned(), Vec::new()),
        Reply::Drop => return Err(Closed),
        Reply::Hang => match std::future::pending::<Infallible>().await {},
    };
    let mut response = Response::builder().status(status);
    for (name, value) in headers {
        response = response.header(name, value);
    }
    Ok(response
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body)))
        .unwrap())
}

/// A 421 naming `node` at `url` with `epoch`.
pub fn not_owned(node: &str, url: &str, epoch: u64) -> Reply {
    Reply::Json(
        421,
        json!({"result": "error", "code": "graph_not_owned", "message": "elsewhere",
               "owner": {"node": node, "url": url, "epoch": epoch.to_string()}}),
    )
}

/// An error answer.
pub fn fail(status: u16, code: &str) -> Reply {
    Reply::Json(
        status,
        json!({"result": "error", "code": code, "message": "scripted"}),
    )
}

/// A graph resource of `mode`.
pub fn resource(id: &str, mode: &str) -> Reply {
    Reply::Json(
        200,
        json!({"id": id, "object": "graph", "tenant": null,
               "created_at": "2026-12-08T00:00:00Z", "revision": "1",
               "engine": "compact-bfs", "mode": mode, "authority": "knotrel",
               "persistence": "wal", "status": "active", "name": null,
               "description": null, "environment": null, "metadata": {}}),
    )
}

/// The answer of a one-operation batch that changed the graph.
pub fn changed() -> Reply {
    Reply::Json(
        200,
        json!({"results": [{"result": "changed", "changed": true}]}),
    )
}

/// A short pause for background tasks.
pub async fn settle() {
    tokio::time::sleep(Duration::from_millis(20)).await;
}
