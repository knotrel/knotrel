//! PROTOTYPE for knotrel/knotrel#455, not a supported route:
//! `POST /v1/graphs/{graph_id}/import` loads a whole graph into an **empty**
//! durable graph and publishes it as one checkpoint.
//!
//! The body is newline-delimited JSON, parsed as it arrives and never held
//! whole: `["1"]` is a node, `["1","2"]` an edge whose endpoints are nodes.
//!
//! 1. The body is parsed into node and edge lists, off-lock.
//! 2. The canonical image is built (duplicates and unknown endpoints are
//!    refused). The engine is built from it while the checkpoint and an empty
//!    log starting at its position are written and synced in
//!    `graphs/<graph_id>.replace/`.
//! 3. Under the exclusive lock, if the graph is still at position zero, the
//!    staged directory is swapped in
//!    ([`knotrel_runtime::DataLayout::swap_replacement`]): the publication
//!    point, whose crash behavior a replace from a backup already relies on.
//!    The answer follows its directory sync.
//!
//! The position is the number of nodes and edges, what the same graph loaded
//! by operations reaches. It is never zero: the log then starts after zero,
//! and a graph whose only checkpoint is unusable is refused at recovery
//! instead of being replayed as an empty graph.

use std::sync::Arc;
use std::time::Instant;

use axum::Extension;
use axum::body::{Body, HttpBody};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use knotrel_storage::checkpoint::{CheckpointState, CheckpointStore};
use knotrel_storage::wal::{CommitPosition, IdempotencyWindow, LocalLogStore};
use knotrel_storage::{
    EdgeRecord, GraphConfig, GraphIdentity, LogicalImage, NodeRecord, SourceProgress,
};

use crate::api::WireNode;
use crate::graphs::Graphs;
use crate::service::{GraphState, Service};

type Refusal = (StatusCode, String);

fn internal(error: impl std::fmt::Display) -> Refusal {
    (StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
}

fn conflict() -> Refusal {
    (
        StatusCode::CONFLICT,
        "only an empty durable graph takes an import".into(),
    )
}

/// The parsed topology.
#[derive(Default)]
struct Lists {
    nodes: Vec<NodeRecord>,
    edges: Vec<EdgeRecord>,
}

impl Lists {
    fn line(&mut self, line: &[u8]) -> Result<(), String> {
        if line.is_empty() {
            return Ok(());
        }
        let ids: Vec<WireNode> = sonic_rs::from_slice(line).map_err(|error| error.to_string())?;
        match ids[..] {
            [WireNode(id)] => self.nodes.push(NodeRecord { id, active: true }),
            [WireNode(a), WireNode(b)] => self
                .edges
                .push(EdgeRecord::new(a, b, true).ok_or("self-loops are forbidden")?),
            _ => return Err("a line is one node or two endpoints".into()),
        }
        Ok(())
    }
}

/// Parses the body frame by frame; only an incomplete line is kept between
/// frames.
async fn read(mut body: Body) -> Result<Lists, Refusal> {
    let bad = |error: String| (StatusCode::UNPROCESSABLE_ENTITY, error);
    let mut lists = Lists::default();
    let mut rest: Vec<u8> = Vec::new();
    while let Some(frame) =
        std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx)).await
    {
        let frame = frame.map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))?;
        let Ok(data) = frame.into_data() else {
            continue;
        };
        let mut data = &data[..];
        while let Some(end) = data.iter().position(|byte| *byte == b'\n') {
            if rest.is_empty() {
                lists.line(&data[..end]).map_err(bad)?;
            } else {
                rest.extend_from_slice(&data[..end]);
                lists.line(&rest).map_err(bad)?;
                rest.clear();
            }
            data = &data[end + 1..];
        }
        rest.extend_from_slice(data);
        if rest.len() > 1024 {
            return Err(bad("a line is longer than 1 KiB".into()));
        }
    }
    lists.line(&rest).map_err(bad)?;
    Ok(lists)
}

/// `POST /v1/graphs/{graph_id}/import`.
pub(crate) async fn import(
    State(service): State<Service>,
    Extension(graphs): Extension<Arc<Graphs>>,
    Path(id): Path<String>,
    body: Body,
) -> Response {
    let started = Instant::now();
    let lists = match read(body).await {
        Ok(lists) => lists,
        Err(refusal) => return refusal.into_response(),
    };
    let read_ms = started.elapsed().as_millis();
    let worker = tokio::task::spawn_blocking(move || publish(&service, &graphs, &id, lists));
    match worker.await {
        Ok(Ok(stages)) => (
            StatusCode::CREATED,
            format!("{{\"receive_parse_ms\":{read_ms},{stages}}}"),
        )
            .into_response(),
        Ok(Err(refusal)) => refusal.into_response(),
        Err(error) => internal(error).into_response(),
    }
}

/// Steps 2 and 3; returns the stage times. Blocking.
fn publish(service: &Service, graphs: &Graphs, id: &str, lists: Lists) -> Result<String, Refusal> {
    let tenant = knotrel_runtime::TenantId::local_default();
    let id = knotrel_runtime::GraphId::parse(id).map_err(internal)?;
    let handle = service.runtime().get(&tenant, &id).map_err(internal)?;
    let layout = graphs
        .data_dir
        .as_ref()
        .ok_or_else(conflict)?
        .catalog()
        .layout();
    let empty = |state: &GraphState| state.durable_position() == Some(0);
    if !handle.read_now(empty).map_err(internal)? {
        return Err(conflict());
    }
    let clock = Instant::now();
    let position = CommitPosition::new((lists.nodes.len() + lists.edges.len()) as u64);
    let config = &graphs.config;
    let image = LogicalImage::new(
        GraphIdentity {
            store_key: id.as_str().as_bytes().to_vec(),
            tenant_id: tenant.name().map(str::to_owned),
            graph_id: id.as_str().to_owned(),
            ..GraphIdentity::default()
        },
        GraphConfig {
            engine: config.engine().as_str().to_owned(),
            authority: "knotrel".into(),
            persistence: "wal".into(),
            max_nodes: config.graph_limits().max_nodes.map(|limit| limit as u64),
            max_edges: config.graph_limits().max_edges.map(|limit| limit as u64),
            topology_lifecycle: config.topology_lifecycle(),
        },
        SourceProgress {
            revision: position.get().to_string(),
            ..SourceProgress::default()
        },
        lists.nodes,
        lists.edges,
    )
    .map_err(|error| (StatusCode::UNPROCESSABLE_ENTITY, error.to_string()))?;
    let image_ms = clock.elapsed().as_millis();
    let settings = crate::snapshot::GraphSettings {
        engine: config.engine(),
        limits: config.graph_limits(),
        lifecycle: config.topology_lifecycle(),
        inspection: config.inspection(),
    };
    let staging = layout.replace_staging(&id);
    let clock = Instant::now();
    let (built, written) = std::thread::scope(|scope| {
        let writer = scope.spawn(|| -> Result<u128, Refusal> {
            let clock = Instant::now();
            let _ = std::fs::remove_dir_all(&staging.dir);
            staging.create().map_err(internal)?;
            LocalLogStore::create(&staging.wal, id.as_str(), position, Default::default())
                .map_err(internal)?;
            let state = CheckpointState {
                position,
                window: IdempotencyWindow::new(),
            };
            crate::durable::checkpoint_store(&staging.snapshots)
                .map_err(internal)?
                .publish_checkpoint(&state, &mut image.source())
                .map_err(internal)?;
            Ok(clock.elapsed().as_millis())
        });
        let built = crate::snapshot::build_graph(&image, settings)
            .map(|graph| (graph, clock.elapsed().as_millis()));
        (built, writer.join())
    });
    drop(image);
    let discard = || std::fs::remove_dir_all(&staging.dir);
    let written_ms = written.map_err(|_| internal("the writer panicked"))??;
    let (graph, build_ms) = built.map_err(|error| {
        let _ = discard();
        (StatusCode::UNPROCESSABLE_ENTITY, error)
    })?;
    let clock = Instant::now();
    let dirs = layout.graph(&id);
    let published = handle.write_now(|state| {
        if !empty(state) || !state.close_durable() {
            return Err(conflict());
        }
        layout.swap_replacement(&id).map_err(internal)?;
        let opened =
            crate::durable::open_imported(id.as_str(), &dirs.wal, &dirs.snapshots, graph, config)
                .map_err(internal)?;
        *state = GraphState::durable(opened, id.as_str());
        Ok(())
    });
    if !matches!(published, Ok(Ok(()))) {
        let _ = discard();
    }
    published.map_err(internal)?.inspect_err(|(status, _)| {
        // The stores are closed: the graph is not served again before restart.
        if *status == StatusCode::INTERNAL_SERVER_ERROR {
            handle.fail();
        }
    })?;
    Ok(format!(
        "\"image_ms\":{image_ms},\"build_ms\":{build_ms},\"write_ms\":{written_ms},\"publish_ms\":{}",
        clock.elapsed().as_millis()
    ))
}
