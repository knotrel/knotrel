//! `POST /v1/import` and `POST /v1/graphs/{graph_id}/import` (experimental,
//! new in 1.8): loads a whole graph into an **empty** durable graph with one
//! request ([ADR 0048], #455).
//!
//! The body is newline-delimited JSON, parsed as it arrives and never held
//! whole: `["1"]` registers node 1, `["1","2"]` links nodes 1 and 2, which
//! the body lists as nodes too, in any order. Empty lines are ignored.
//!
//! 1. The request is refused before its body is read if the graph is not
//!    durable, is not at position zero or is moving, or if another import,
//!    or a backup or replace of the graph, runs.
//! 2. The body is parsed into node and edge lists, under the graph's limits
//!    and with their memory reserved before they grow.
//! 3. Outside the graph lock, the engine is built from the lists while a
//!    checkpoint of them, and an empty log that starts at its position, are
//!    written and synced in `graphs/<graph_id>.replace/`, then read back.
//! 4. Under the exclusive lock, if the graph is still at position zero, the
//!    staged directory is swapped in
//!    ([`knotrel_runtime::DataLayout::swap_replacement`]). That is the
//!    publication point: a crash leaves the graph empty before it and
//!    complete after it. The answer follows the sync of the swap.
//!
//! The position of the loaded graph is its number of nodes and edges, the
//! one the same graph loaded by operations reaches. It is never zero, so a
//! body without nodes is refused: the log then starts after zero, and a
//! graph whose only checkpoint is unusable is refused at recovery instead of
//! being replayed as an empty one.
//!
//! # Cost
//!
//! For V nodes and E edges: O((V + E) log(V + E)) time to sort them, plus
//! the engine's construction; O(V + E) space, the lists and the new graph
//! together. The graph lock is held for the swap and one more read of the
//! checkpoint, while the graph is still empty.
//!
//! [ADR 0048]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0048-bulk-import-of-durable-graphs.md

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Extension;
use axum::body::{Body, HttpBody};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header::CONTENT_TYPE};
use axum::response::{IntoResponse, Response};
use knotrel_runtime::{FencedError, GraphDirs, GraphHandle, Reservation};
use knotrel_storage::wal::CommitPosition;
use knotrel_storage::{EdgeRecord, NodeRecord};

use crate::api::{ErrorCode, WireNode, error_response, feeder_error, service_error_on};
use crate::backup::{Backups, JobMark};
use crate::graph::ServiceGraph;
use crate::graphs::Graphs;
use crate::metrics::ImportObservation;
use crate::residency::MemoryRefusal;
use crate::service::{
    ClusterRefusal, GraphState, ImportPermit, ResponseMetadata, Service, ServiceError, Target,
};
use crate::snapshot::GraphSettings;

/// The media type of the body.
const MEDIA_TYPE: &str = "application/x-ndjson";

/// The longest accepted line, without its newline: far more than two node
/// identifiers need.
const MAX_LINE_BYTES: usize = 1024;

/// A response that ends the import, boxed to keep results small.
type Refused = Box<Response>;

fn refuse(status: StatusCode, code: ErrorCode, message: impl Into<String>) -> Refused {
    Box::new(error_response(status, code, message.into()))
}

/// 422 for a body that is not the graph it must be.
fn invalid(code: ErrorCode, message: impl Into<String>) -> Refused {
    refuse(StatusCode::UNPROCESSABLE_ENTITY, code, message)
}

/// 409 `graph_already_initialized`: the graph has, or had, content.
fn not_empty() -> Refused {
    refuse(
        StatusCode::CONFLICT,
        ErrorCode::GraphAlreadyInitialized,
        "an import needs a durable graph that was never written (state version 0); nothing was \
         changed",
    )
}

/// 503 `unavailable` for an I/O or internal failure before the swap.
fn failed(reason: impl std::fmt::Display) -> Refused {
    tracing::error!(%reason, "import failed; nothing was published");
    refuse(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::Unavailable,
        "the import failed on the server and nothing was changed; retry later",
    )
}

/// Fails the graph after a swap whose files cannot be served, and answers
/// 503 `durability_failed`: a restart recovers the graph from disk, empty or
/// complete.
fn unknown(handle: &GraphHandle<GraphState>, reason: impl std::fmt::Display) -> Refused {
    handle.fail();
    tracing::error!(
        graph_id = handle.id().as_str(),
        %reason,
        "import failed while it was published; the graph is failed until it is recovered from disk"
    );
    refuse(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::DurabilityFailed,
        "the import failed while it was published; the graph is failed until it is recovered from \
         disk, empty or complete: read its state version after the recovery",
    )
}

/// `POST /v1/import`, into the durable default graph.
pub(crate) async fn import(
    State(service): State<Service>,
    Extension(graphs): Extension<Arc<Graphs>>,
    Extension(backups): Extension<Arc<Backups>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    run(service, graphs, backups, Target::Default, &headers, body).await
}

/// An import whose request was accepted, until it ends.
struct Import {
    service: Service,
    graphs: Arc<Graphs>,
    target: Target,
    settings: GraphSettings,
    permit: ImportPermit,
    /// No backup, replace or other import of the graph runs meanwhile.
    _mark: JobMark,
}

/// The answer of a published import.
#[derive(Debug, serde::Serialize)]
struct Imported {
    graph_id: String,
    node_count: usize,
    edge_count: usize,
    state_version: String,
}

/// Imports `body` into `target`, whose caller is authorized (module
/// documentation).
pub(crate) async fn run(
    service: Service,
    graphs: Arc<Graphs>,
    backups: Arc<Backups>,
    target: Target,
    headers: &HeaderMap,
    body: Body,
) -> Response {
    let stall = graphs.config.import_stall_timeout();
    let imported = async {
        let mut import = Import::accept(service, graphs, &backups, target, headers).await?;
        let lists = import.receive(body, stall).await?;
        let span = tracing::Span::current();
        let job = import.service.track_job();
        let worker = tokio::task::spawn_blocking(move || {
            let _span = span.enter();
            let _job = job;
            import.publish(lists)
        });
        // A panic before the swap changed nothing; one under the graph lock
        // failed the graph.
        worker.await.map_err(failed)?
    };
    match imported.await {
        Ok((imported, metadata)) => {
            let mut response = (StatusCode::CREATED, axum::Json(imported)).into_response();
            crate::api::inject_metadata_headers(response.headers_mut(), metadata);
            response
        }
        Err(response) => *response,
    }
}

impl Import {
    /// Step 1: every check that needs no body.
    async fn accept(
        service: Service,
        graphs: Arc<Graphs>,
        backups: &Arc<Backups>,
        target: Target,
        headers: &HeaderMap,
    ) -> Result<Self, Refused> {
        check_content_type(headers)?;
        if target.is_failed(&service) {
            return Err(Box::new(service_error_on(
                &target,
                ServiceError::Unavailable,
            )));
        }
        if !target.is_durable(&service) {
            return Err(refuse(
                StatusCode::CONFLICT,
                ErrorCode::ModeConflict,
                "only a durable graph takes this import; a source_managed graph is loaded by its \
                 feeder",
            ));
        }
        let settings = match &target {
            Target::Default => {
                crate::persistence::settings_of(&graphs.config, Some(service.info().engine))
            }
            Target::Graph(_) => crate::persistence::settings_of(
                &graphs.config,
                target.handle(&service).record().engine(),
            ),
        }
        .map_err(failed)?;
        // Only an early answer: the one that counts is taken before the
        // swap, so a long upload does not hold up a move.
        drop(admit_swap(&service, &target).await?);
        let permit = service
            .acquire_import_permit()
            .map_err(|error| Box::new(feeder_error(error)))?;
        let mark = backups
            .begin(target.handle(&service).id())
            .map_err(Box::new)?;
        let mut import = Self {
            service,
            graphs,
            target,
            settings,
            permit,
            _mark: mark,
        };
        import = tokio::task::spawn_blocking(move || import.check_empty().map(|()| import))
            .await
            .map_err(failed)??;
        Ok(import)
    }

    fn handle(&self) -> &GraphHandle<GraphState> {
        self.target.handle(&self.service)
    }

    /// Admits one job of the graph on the import permit and loads the graph
    /// if it is not resident: the job keeps it so. Blocking.
    fn admit(&self) -> Result<knotrel_runtime::Job<GraphState>, Refused> {
        let refused = |error| Box::new(service_error_on(&self.target, error));
        let admitted = self.permit.admit(self.handle()).map_err(|error| {
            refused(match error {
                knotrel_runtime::AdmitError::TenantQuota => ServiceError::TenantQuota,
                knotrel_runtime::AdmitError::Deleting => ServiceError::GraphGone,
                knotrel_runtime::AdmitError::Loading => ServiceError::Loading,
                knotrel_runtime::AdmitError::Fenced(refusal) => {
                    ServiceError::Cluster(crate::service::fenced_refusal(refusal))
                }
                _ => ServiceError::Unavailable,
            })
        })?;
        let job = tokio::runtime::Handle::current().block_on(admitted.start());
        self.service.make_resident(&job).map_err(refused)?;
        Ok(job)
    }

    /// Refuses a graph that is not at position zero. Blocking.
    fn check_empty(&self) -> Result<(), Refused> {
        let _job = self.admit()?;
        match self.handle().read_now(GraphState::durable_position) {
            Ok(Some(0)) => Ok(()),
            Ok(_) => Err(not_empty()),
            Err(_) => Err(Box::new(service_error_on(
                &self.target,
                ServiceError::Unavailable,
            ))),
        }
    }

    /// Reserves `bytes` for the graph; see [`crate::residency::reserve`].
    fn reserve(&self, bytes: u64) -> Result<Reservation, MemoryRefusal> {
        let handle = self.handle();
        crate::residency::reserve(&self.service, handle.tenant(), Some(handle.id()), bytes)
    }

    /// Step 2: parses the body frame by frame; only an incomplete line is
    /// kept between frames.
    async fn receive(&mut self, body: Body, stall: Duration) -> Result<Lists, Refused> {
        let received = self.read(body, stall).await;
        self.permit.received(received.is_ok());
        received
    }

    async fn read(&self, mut body: Body, stall: Duration) -> Result<Lists, Refused> {
        let reserve = |bytes| self.reserve(bytes);
        let mut parser = Parser::new(self.settings.limits, &reserve);
        let mut rest: Vec<u8> = Vec::new();
        loop {
            let next = std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx));
            let frame = match tokio::time::timeout(stall, next).await {
                Err(_) => return Err(stalled(stall)),
                Ok(None) => break,
                Ok(Some(Err(error))) => {
                    tracing::debug!(%error, "import body read failed before its end");
                    return Err(refuse(
                        StatusCode::BAD_REQUEST,
                        ErrorCode::InvalidRequest,
                        "the request body could not be read to its end; nothing was changed",
                    ));
                }
                Ok(Some(Ok(frame))) => frame,
            };
            let Ok(data) = frame.into_data() else {
                continue;
            };
            let mut data = &data[..];
            while let Some(end) = data.iter().position(|byte| *byte == b'\n') {
                if rest.is_empty() {
                    parser.line(&data[..end])?;
                } else {
                    rest.extend_from_slice(&data[..end]);
                    parser.line(&rest)?;
                    rest.clear();
                }
                data = &data[end + 1..];
            }
            if rest.len() + data.len() > MAX_LINE_BYTES {
                parser.lines += 1;
                return Err(parser.too_long());
            }
            rest.extend_from_slice(data);
        }
        parser.line(&rest)?;
        parser.finish()
    }

    /// Steps 3 and 4. Blocking.
    fn publish(mut self, lists: Lists) -> Result<(Imported, ResponseMetadata), Refused> {
        self.permit.observe(ImportObservation::enter_worker);
        self.permit.observe(ImportObservation::begin_prepare);
        let started = Instant::now();
        let layout = self
            .graphs
            .data_dir
            .as_ref()
            .expect("a durable graph needs a data directory")
            .catalog()
            .layout()
            .clone();
        let id = self.handle().id().clone();
        let staging = Staging::new(layout.replace_staging(&id));
        let position = CommitPosition::new((lists.nodes.len() + lists.edges.len()) as u64);
        let graph = self.stage(lists, position, &staging.0)?;
        let staged = started.elapsed();

        // Reserved before the graph is installed and held until its real
        // size is accounted (ADR 0020 decision 5).
        let _reservation = self
            .reserve(graph.allocated_bytes())
            .map_err(|refusal| Box::new(refusal.response()))?;
        // Taken only now, and held until the swap settled: a cutover waits
        // for it, and an import never publishes while a move is open.
        let _ticket =
            tokio::runtime::Handle::current().block_on(admit_swap(&self.service, &self.target))?;
        let job = self.admit()?;
        self.permit.observe(ImportObservation::begin_publish);
        let dirs = layout.graph(&id);
        let published = job.write_fenced(&(), |state| {
            self.swap(state, graph, &dirs, || layout.swap_replacement(&id))
        });
        let answer = match published {
            Ok(answer) => answer?,
            Err(FencedError::Refused(refusal)) => {
                return Err(Box::new(crate::api::cluster_refusal(
                    crate::service::fenced_refusal(refusal),
                )));
            }
            // Published, or refused by its own checks, without a confirmed
            // lease: the outcome is unknown.
            Err(FencedError::Unconfirmed(_)) => {
                return Err(Box::new(crate::api::cluster_refusal(
                    ClusterRefusal::CommitUnconfirmed,
                )));
            }
            Err(_) => {
                return Err(Box::new(service_error_on(
                    &self.target,
                    ServiceError::Unavailable,
                )));
            }
        };
        self.permit.observe(ImportObservation::published);
        drop(job);
        self.service.wake_evictor();
        tracing::info!(
            event = "graph_imported",
            graph_id = id.as_str(),
            node_count = answer.0.node_count,
            edge_count = answer.0.edge_count,
            position = position.get(),
            staging_ms = u64::try_from(staged.as_millis()).unwrap_or(u64::MAX),
            duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "durable graph published by import"
        );
        Ok(answer)
    }

    /// Step 3: builds the engine while the files are written in `staging`,
    /// then reads them back, so files that cannot be served are found before
    /// the swap.
    fn stage(
        &self,
        lists: Lists,
        position: CommitPosition,
        staging: &GraphDirs,
    ) -> Result<ServiceGraph, Refused> {
        let Lists {
            nodes, edges, held, ..
        } = lists;
        // The sorted copy of the edges, then what the engine is built from.
        let copies = list_bytes::<NodeRecord>(nodes.len()) + list_bytes::<EdgeRecord>(edges.len());
        let _copies = self
            .reserve(copies)
            .map_err(|refusal| Box::new(refusal.response()))?;
        let id = self.handle().id().as_str();
        let tenant = self.handle().tenant().name();
        let image =
            crate::durable::import_image(id, tenant, &self.settings, position, nodes, edges)
                .map_err(|error| match error {
                    knotrel_storage::StoreError::InvalidImage(reason) => invalid(
                        ErrorCode::InvalidRequest,
                        format!("the graph has a {reason}"),
                    ),
                    error => failed(error),
                })?;
        let (built, written) = std::thread::scope(|scope| {
            let writer =
                scope.spawn(|| crate::durable::stage_import(id, staging, &image, position));
            let built = crate::snapshot::build_graph(&image, self.settings);
            (built, writer.join())
        });
        written
            .map_err(|_| failed("the checkpoint writer panicked"))?
            .map_err(failed)?;
        let graph = built.map_err(|reason| invalid(ErrorCode::InvalidRequest, reason))?;
        drop(image);
        drop(held);
        // Closed again: no store may stay open across the swap.
        crate::durable::open_imported(id, staging, graph, &self.graphs.config)
            .map(|opened| opened.graph)
            .map_err(failed)
    }

    /// Step 4, under the exclusive lock: `swap` renames the staged files
    /// into `dirs`, and `state` becomes `graph` on them.
    fn swap(
        &self,
        state: &mut GraphState,
        graph: ServiceGraph,
        dirs: &GraphDirs,
        swap: impl FnOnce() -> std::io::Result<()>,
    ) -> Result<(Imported, ResponseMetadata), Refused> {
        let id = self.handle().id().as_str();
        let config = &self.graphs.config;
        let (node_count, edge_count) = (graph.node_count(), graph.edge_count());
        // Since the request was accepted, both.
        if state.is_replicated() {
            return Err(Box::new(crate::cluster::replicated()));
        }
        if state.durable_position() != Some(0) {
            return Err(not_empty());
        }
        if !state.close_durable() {
            return Err(refuse(
                StatusCode::CONFLICT,
                ErrorCode::SnapshotInProgress,
                "a checkpoint of this graph is being published; nothing was changed, retry the \
                 import",
            ));
        }
        if let Err(error) = swap() {
            // Usually renamed back. If the imported files are in place, their
            // publication may not survive a crash, so they are not served.
            return Err(
                match crate::durable::reopen(id, dirs, self.settings, config) {
                    Ok(opened) if opened.log.position() == CommitPosition::ZERO => {
                        *state = GraphState::durable(opened, id);
                        failed(error)
                    }
                    _ => unknown(self.handle(), error),
                },
            );
        }
        let opened = crate::durable::open_imported(id, dirs, graph, config)
            .map_err(|reason| unknown(self.handle(), reason))?;
        *state = GraphState::durable(opened, id);
        self.service.publish_size(&self.target, state);
        let metadata =
            state.response_metadata(crate::ServerMode::Standalone, self.service.instance_id());
        let imported = Imported {
            graph_id: id.to_owned(),
            node_count,
            edge_count,
            state_version: metadata.state_version.clone(),
        };
        Ok((imported, metadata))
    }
}

/// The write ticket under which a created graph's files are swapped in
/// cluster mode ([`crate::migration::source::admit_replace`]); `None` for
/// the default graph and without cluster mode.
async fn admit_swap(
    service: &Service,
    target: &Target,
) -> Result<Option<crate::migration::source::WriteTicket>, Refused> {
    match (service.cluster(), target) {
        (Some(cluster), Target::Graph(_)) => {
            crate::migration::source::admit_replace(cluster, target.handle(service).id())
                .await
                .map(Some)
        }
        _ => Ok(None),
    }
}

/// 415 unless the body is declared as [`MEDIA_TYPE`].
fn check_content_type(headers: &HeaderMap) -> Result<(), Refused> {
    let declared = headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<mime::Mime>().ok());
    if declared.is_some_and(|value| value.essence_str() == MEDIA_TYPE) {
        return Ok(());
    }
    Err(refuse(
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
        ErrorCode::InvalidRequest,
        "Expected request with `Content-Type: application/x-ndjson`",
    ))
}

/// 408 `import_stalled`: no byte of the body arrived for `limit`.
fn stalled(limit: Duration) -> Refused {
    tracing::warn!(
        limit_ms = limit.as_millis(),
        "import body made no progress within its limit"
    );
    let mut response = refuse(
        StatusCode::REQUEST_TIMEOUT,
        ErrorCode::ImportStalled,
        format!(
            "no part of the import body arrived for {} ms; nothing was changed",
            limit.as_millis()
        ),
    );
    crate::lifecycle::close_connection(&mut response);
    response
}

/// A staging directory, empty at first and removed when dropped. After the
/// swap it is gone already.
struct Staging(GraphDirs);

impl Staging {
    fn new(dirs: GraphDirs) -> Self {
        let staging = Self(dirs);
        staging.remove();
        staging
    }

    fn remove(&self) {
        // A leftover that cannot be removed fails the next staging, and is
        // removed at startup.
        let _ = std::fs::remove_dir_all(&self.0.dir);
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        self.remove();
    }
}

/// The bytes of a list of `len` records.
fn list_bytes<T>(len: usize) -> u64 {
    (len as u64).saturating_mul(size_of::<T>() as u64)
}

/// The parsed graph.
#[derive(Default)]
struct Lists {
    nodes: Vec<NodeRecord>,
    edges: Vec<EdgeRecord>,
    /// The reservations of the capacity of `nodes` and `edges`.
    held: [Option<Reservation>; 2],
}

/// Reserves memory for the imported graph.
type Reserve<'a> = &'a (dyn Fn(u64) -> Result<Reservation, MemoryRefusal> + Sync);

/// Parses the body's lines into [`Lists`].
struct Parser<'a> {
    lists: Lists,
    limits: knotrel_core::GraphLimits,
    reserve: Reserve<'a>,
    /// Lines read, for the messages.
    lines: u64,
}

impl<'a> Parser<'a> {
    fn new(limits: knotrel_core::GraphLimits, reserve: Reserve<'a>) -> Self {
        Self {
            lists: Lists::default(),
            limits,
            reserve,
            lines: 0,
        }
    }

    /// Adds one line, without its newline. O(1) amortized.
    fn line(&mut self, line: &[u8]) -> Result<(), Refused> {
        self.lines += 1;
        if line.len() > MAX_LINE_BYTES {
            return Err(self.too_long());
        }
        if line.trim_ascii().is_empty() {
            return Ok(());
        }
        let (first, second) = parse_line(line).map_err(|reason| self.malformed(reason))?;
        let [held_nodes, held_edges] = &mut self.lists.held;
        let reserve = self.reserve;
        let Some(second) = second else {
            let node = NodeRecord {
                id: first,
                active: true,
            };
            return push(
                &mut self.lists.nodes,
                node,
                self.limits.max_nodes,
                held_nodes,
                reserve,
                (ErrorCode::NodeLimitExceeded, "node"),
            );
        };
        let Some(edge) = EdgeRecord::new(first, second, true) else {
            return Err(invalid(
                ErrorCode::SelfLoop,
                format!("line {}: self-loops are forbidden", self.lines),
            ));
        };
        push(
            &mut self.lists.edges,
            edge,
            self.limits.max_edges,
            held_edges,
            reserve,
            (ErrorCode::EdgeLimitExceeded, "edge"),
        )
    }

    /// The lists, once the body ended.
    fn finish(self) -> Result<Lists, Refused> {
        if self.lists.nodes.is_empty() {
            return Err(invalid(
                ErrorCode::InvalidRequest,
                "the import has no node; nothing was changed",
            ));
        }
        Ok(self.lists)
    }

    fn malformed(&self, reason: &str) -> Refused {
        invalid(
            ErrorCode::InvalidRequest,
            format!("line {}: {reason}", self.lines),
        )
    }

    fn too_long(&self) -> Refused {
        self.malformed(&format!("longer than {MAX_LINE_BYTES} bytes"))
    }
}

/// Appends `item` to `list` of at most `limit` items. A full list doubles,
/// its new capacity reserved before the old one is released, as both exist
/// while it grows.
fn push<T>(
    list: &mut Vec<T>,
    item: T,
    limit: Option<usize>,
    held: &mut Option<Reservation>,
    reserve: Reserve<'_>,
    (code, name): (ErrorCode, &str),
) -> Result<(), Refused> {
    let limit = limit.unwrap_or(usize::MAX);
    if list.len() >= limit {
        return Err(invalid(code, format!("{name} limit {limit} exceeded")));
    }
    if list.len() == list.capacity() {
        let capacity = list.len().saturating_mul(2).clamp(1024, limit.max(1024));
        let grown =
            reserve(list_bytes::<T>(capacity)).map_err(|refusal| Box::new(refusal.response()))?;
        list.reserve_exact(capacity - list.len());
        *held = Some(grown);
    }
    list.push(item);
    Ok(())
}

/// Parses `["1"]` or `["1","2"]`, with optional JSON whitespace. The
/// message never quotes the line.
fn parse_line(line: &[u8]) -> Result<(u64, Option<u64>), &'static str> {
    const SHAPE: &str = "expected [\"node\"] or [\"node\",\"node\"]";
    /// The identifier at the start of `text` and what follows it.
    fn node(text: &[u8]) -> Result<(u64, &[u8]), &'static str> {
        let text = text.trim_ascii_start().strip_prefix(b"\"").ok_or(SHAPE)?;
        let end = text.iter().position(|byte| *byte == b'"').ok_or(SHAPE)?;
        let digits = std::str::from_utf8(&text[..end]).map_err(|_| SHAPE)?;
        let WireNode(id) = WireNode::parse(digits)?;
        Ok((id, text[end + 1..].trim_ascii_start()))
    }
    let list = line
        .trim_ascii()
        .strip_prefix(b"[")
        .and_then(|list| list.strip_suffix(b"]"))
        .ok_or(SHAPE)?;
    let (first, rest) = node(list)?;
    if rest.is_empty() {
        return Ok((first, None));
    }
    let (second, rest) = node(rest.strip_prefix(b",").ok_or(SHAPE)?)?;
    if !rest.is_empty() {
        return Err(SHAPE);
    }
    Ok((first, Some(second)))
}

#[cfg(test)]
mod tests;
