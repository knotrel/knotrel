//! Releasing a quarantined copy as a new graph (new in 1.9; [ADR 0053]
//! decisions 9 and 10).
//!
//! `POST /v1/cluster/copies/{graph_id}/release`, sent to the node that keeps
//! the copy, creates a graph from the copy's content under a new
//! identifier, as a restore from a backup does. The copy is read, never
//! changed: it stays quarantined until the operator deletes it. The old
//! identifier never comes back, because a missing catalog entry means the
//! graph was deleted, and any other quarantine that a newer owner exists.
//!
//! The steps, each of which leaves nothing visible when it fails:
//!
//! 1. the memory for the new graph is reserved, and its tenant's quota on
//!    this node checked;
//! 2. the whole copy is verified, then its content is written under the new
//!    identifier in directories nothing refers to yet. A disk that fills up
//!    ends here: the directories are removed;
//! 3. the new files are opened by the ordinary recovery, which replays the
//!    records and checks their outcomes;
//! 4. the graph is published on this node, then enters the cluster catalog
//!    ([`crate::graphs::enter_catalog`]), which checks the cluster-wide
//!    quota and the `Idempotency-Key`.
//!
//! [ADR 0053]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0053-rebuilding-the-catalog-and-releasing-copies.md

use std::io::{ErrorKind, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use axum::extract::{Path as UrlPath, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use knotrel_runtime::{CatalogWriteError, CataloguedGraph, GraphId, Persistence};
use knotrel_storage::backup::{
    BackupError, BackupGraphRecord, CopyReport, RestoreTarget, copy_durable_graph,
    copy_snapshot_graph,
};
use knotrel_storage::catalog::{CatalogError, CatalogGraph, GraphLifecycle};
use knotrel_storage::wal::{LocalLogOptions, WalError};
use knotrel_storage::{LocalStore, LocalStoreOptions, StoreError};
use serde::Serialize;

use super::{CopyState, no_copy, tenant_of};
use crate::api::{ErrorCode, error_response};
use crate::backup::RestorePlan;
use crate::cluster::{ClusterNode, audit};
use crate::graphs::{Entering, GraphResource, Graphs, Residence, joined, unavailable};
use crate::service::Service;

/// The answer to a release: the new graph and where its content came from.
#[derive(Serialize)]
struct ReleasedResource {
    #[serde(flatten)]
    graph: GraphResource,
    release: ReleaseSummary,
}

/// The copy a released graph was made from.
#[derive(Debug, Serialize)]
struct ReleaseSummary {
    /// The quarantined copy, still on this node.
    copy_of: String,
    /// The node that recorded the copy's newest claim, if any.
    recorded_by: Option<String>,
    /// That claim's epoch, as a decimal string.
    epoch: Option<String>,
    /// The generation of a snapshot, as a decimal string; `None` for a
    /// durable graph.
    generation: Option<String>,
    /// The last commit position of a durable graph, or the state version of
    /// a snapshot, as a decimal string.
    position: String,
    /// Bytes at the end of the copy's log that are not valid records and
    /// were left out, as every start leaves them out: usually a write a
    /// crash interrupted, which nobody was told succeeded; otherwise
    /// damage, and then acknowledged writes may be missing.
    truncated_bytes: u64,
    duration_ms: u64,
}

/// A graph made from a copy and published on this node.
struct Made {
    id: GraphId,
    residency: knotrel_runtime::Residency,
    bytes: u64,
    response: Response,
}

/// 409 `release_refused`, saying why.
fn refused(message: &str) -> Response {
    error_response(
        StatusCode::CONFLICT,
        ErrorCode::ReleaseRefused,
        message.to_owned(),
    )
}

/// 422 `copy_corrupt`: the copy does not verify, so nothing was created.
fn corrupt(id: &str, reason: &dyn std::fmt::Display) -> Response {
    tracing::warn!(graph_id = id, %reason, "a copy does not verify and was not released");
    error_response(
        StatusCode::UNPROCESSABLE_ENTITY,
        ErrorCode::CopyCorrupt,
        format!("the copy does not verify, and nothing was created: {reason}"),
    )
}

/// The answer to an I/O failure of kind `kind`: nothing was created.
fn failed(id: &str, kind: ErrorKind, reason: &dyn std::fmt::Display) -> Response {
    tracing::error!(graph_id = id, %reason, "a copy was not released; nothing was created");
    unavailable(match kind {
        ErrorKind::StorageFull | ErrorKind::QuotaExceeded => {
            "the disk has no room for a second copy of the graph; nothing was created"
        }
        _ => "the copy could not be released; nothing was created",
    })
}

/// The answer to a copy that could not be read or written.
fn copy_error(id: &str, error: &BackupError) -> Response {
    match error {
        BackupError::Io { kind, .. }
        | BackupError::Store(StoreError::Io { kind, .. })
        | BackupError::Log(WalError::Io { kind, .. }) => failed(id, *kind, error),
        BackupError::NothingToBackUp => corrupt(id, &"no snapshot verifies"),
        error => corrupt(id, error),
    }
}

/// The bytes of the files in `dir`; none if it is missing.
fn stored_bytes(dir: &Path) -> std::io::Result<u64> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error),
    };
    let mut bytes = 0;
    for entry in entries {
        let found = entry?.metadata()?;
        if found.is_file() {
            bytes += found.len();
        }
    }
    Ok(bytes)
}

/// Whether the disk refuses a small file in `dir`, a new graph's directory
/// that is about to be removed: tells a full disk from a copy that does not
/// open, whose errors carry no kind.
fn disk_is_full(dir: &Path) -> bool {
    let probe = dir.join("probe");
    let written = std::fs::File::create(&probe).and_then(|mut file| {
        file.write_all(&[1; 64 * 1024])?;
        file.sync_all()
    });
    let _ = std::fs::remove_file(&probe);
    written.is_err_and(|error| {
        matches!(
            error.kind(),
            ErrorKind::StorageFull | ErrorKind::QuotaExceeded
        )
    })
}

/// Writes the content of `source` as the files of `graph`, whose
/// directories are new. Blocking.
fn copy(source: &CataloguedGraph, graph: &CataloguedGraph) -> Result<CopyReport, BackupError> {
    let target = RestoreTarget {
        graph_id: graph.id.as_str(),
        tenant_id: graph.tenant.name(),
        position_shift: 0,
        generation: None,
    };
    let (from, to) = (&source.dirs, &graph.dirs);
    let id = source.id.as_str();
    // Read only: a copy quarantined since this node started is still open,
    // and holds its stores' locks.
    let snapshots = LocalStore::read_only(&from.snapshots, LocalStoreOptions::default());
    let new = LocalStore::open(&to.snapshots, LocalStoreOptions::default())?;
    if graph.kind.persistence() == Persistence::Wal {
        let options = LocalLogOptions::default();
        return copy_durable_graph(id, &from.wal, &snapshots, &target, &to.wal, options, &new);
    }
    copy_snapshot_graph(id, &snapshots, &target, &new)
}

/// Makes the new graph from `entry`'s copy and publishes it on this node.
/// Blocking.
fn make(
    service: &Service,
    graphs: &Graphs,
    cluster: &ClusterNode,
    entry: &CatalogGraph,
) -> Result<Made, Response> {
    let started = Instant::now();
    let copy_id = entry.graph_id.as_str();
    let catalog = cluster.data_dir().catalog();
    let source = CataloguedGraph::from_entry(catalog.layout(), entry)
        .map_err(|reason| corrupt(copy_id, &reason))?;
    let plan = RestorePlan::new(&BackupGraphRecord::from(entry), false)
        .map_err(|(response, _)| response)?;
    let graph = CataloguedGraph::new(
        catalog.layout(),
        plan.id.clone(),
        source.tenant.clone(),
        plan.kind,
        plan.residency,
        plan.record,
    )
    .expect("a catalogued kind")
    .with_ownership(cluster.first_stamp());
    let settings = crate::persistence::settings(&graphs.config, &graph)
        .map_err(|reason| refused(&format!("the copy cannot be opened here: {reason}")))?;
    let unreadable = |error: std::io::Error| failed(copy_id, error.kind(), &error);
    let stored = stored_bytes(&source.dirs.wal).map_err(unreadable)?
        + stored_bytes(&source.dirs.snapshots).map_err(unreadable)?;
    let bytes = crate::residency::restore_estimate(stored);
    let reservation = crate::residency::reserve(service, &graph.tenant, None, bytes)
        .map_err(|refusal| refusal.response())?;
    let loading = service
        .runtime()
        .register_catalogued(&graph, graphs.limits)
        .map_err(crate::graphs::creation_failure)?;

    let built = graph
        .dirs
        .create()
        .map_err(|error| failed(copy_id, error.kind(), &error))
        .and_then(|()| copy(&source, &graph).map_err(|error| copy_error(copy_id, &error)))
        .and_then(|report| {
            crate::backup::open_restored(&graph, settings, &graphs.config, plan.kind)
                .map(|state| (report, state))
                .map_err(|(response, _)| {
                    // Not the copy's fault: opening a log also writes.
                    if disk_is_full(&graph.dirs.dir) {
                        failed(copy_id, ErrorKind::StorageFull, &"the disk is full")
                    } else if response.status() == StatusCode::UNPROCESSABLE_ENTITY {
                        corrupt(copy_id, &"its records do not replay")
                    } else {
                        response
                    }
                })
        });
    let (report, state) = built.inspect_err(|_| crate::backup::discard(&graph))?;
    let mut txn = catalog.transaction();
    if let Err(error) = txn.publish_creation(&graph, None, |_| Ok(())) {
        crate::backup::discard(&graph);
        return Err(match error {
            CatalogWriteError::Full { .. } => crate::graphs::server_graph_limit(),
            CatalogWriteError::Io { kind, .. }
            | CatalogWriteError::Catalog(CatalogError::Io { kind, .. }) => {
                failed(copy_id, kind, &error)
            }
            error => failed(copy_id, ErrorKind::Other, &error),
        });
    }
    let handle = loading
        .finish(state)
        .expect("a catalogued graph is deleted only under the catalog transaction");
    drop(reservation);
    let residency = graph.residency;
    if residency == knotrel_runtime::Residency::Bounded
        && let Some(loader) = &service.loader
    {
        loader.track(graph);
    }
    drop(txn);

    let stamp = entry.ownership.as_ref();
    let snapshot = plan.kind.persistence() == Persistence::Snapshot;
    let record = handle.record();
    let body = ReleasedResource {
        release: ReleaseSummary {
            copy_of: copy_id.to_owned(),
            recorded_by: stamp.map(|stamp| stamp.node.clone()),
            epoch: stamp.map(|stamp| stamp.epoch.to_string()),
            generation: snapshot.then(|| report.generation.to_string()),
            position: report.position.to_string(),
            truncated_bytes: report.truncated_bytes,
            duration_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        },
        graph: GraphResource::new(
            &plan.id,
            &source.tenant,
            handle.status(),
            record.clone(),
            Residence::of(&handle),
        ),
    };
    let mut response = (StatusCode::CREATED, Json(body)).into_response();
    let headers = response.headers_mut();
    headers.insert(header::ETAG, crate::graphs::etag(record.revision()));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        header::LOCATION,
        HeaderValue::from_str(&format!("/v1/graphs/{}", plan.id.as_str()))
            .expect("graph identifiers are valid header text"),
    );
    Ok(Made {
        id: plan.id,
        residency,
        bytes,
        response,
    })
}

/// The release's request digest for creation idempotency (ADR 0022), in its
/// own domain so it never equals a creation's or a restore's.
fn digest(copy: &str) -> [u8; 32] {
    let mut out = b"knotrel.release.v1".to_vec();
    out.extend_from_slice(copy.as_bytes());
    knotrel_storage::sha256(&out)
}

/// Makes the graph and enters it in the cluster catalog.
async fn run(
    service: Service,
    graphs: Arc<Graphs>,
    cluster: ClusterNode,
    entry: CatalogGraph,
    key: Option<String>,
) -> Response {
    let made = {
        let (service, graphs) = (service.clone(), Arc::clone(&graphs));
        let (cluster, entry) = (cluster.clone(), entry.clone());
        joined(tokio::task::spawn_blocking(move || make(&service, &graphs, &cluster, &entry)).await)
    };
    let copy = entry.graph_id.as_str();
    let event = audit::Event::new(audit::Kind::CopyRelease, &cluster);
    let made = match made {
        Ok(made) => made,
        Err(response) => {
            event
                .graph(copy)
                .refused("the copy was not released; nothing was created");
            return response;
        }
    };
    let id = made.id.as_str().to_owned();
    let entering = Entering {
        tenant: tenant_of(&entry),
        id: made.id,
        residency: made.residency,
        key,
        digest: digest(copy),
        bytes: made.bytes,
    };
    match crate::graphs::enter_catalog(&service, &graphs, &cluster, entering).await {
        Ok(()) => {
            event.graph(&id).applied(&format!(
                "graph created from the quarantined copy of {copy}"
            ));
            made.response
        }
        // An earlier release with the same key.
        Err(replayed) if replayed.status().is_success() => replayed,
        Err(response) if response.status().is_server_error() => {
            event.graph(&id).lost(&format!(
                "whether the release of the copy of {copy} entered the catalog is not known"
            ));
            response
        }
        Err(response) => {
            event
                .graph(copy)
                .refused("the cluster catalog refused the released graph; nothing was created");
            response
        }
    }
}

/// `POST /v1/cluster/copies/{graph_id}/release`: a new graph with the
/// content of a quarantined copy on this node. The copy stays.
pub(in crate::cluster) async fn release(
    State(service): State<Service>,
    Extension(cluster): Extension<ClusterNode>,
    Extension(graphs): Extension<Arc<Graphs>>,
    UrlPath(id): UrlPath<String>,
    headers: HeaderMap,
) -> Response {
    let key = match crate::graphs::idempotency_key(&headers) {
        Ok(key) => key,
        Err(message) => return crate::graphs::invalid(message),
    };
    let Some(entry) = crate::graphs::graph_id(&id).and_then(|id| cluster.local_graph(id.as_str()))
    else {
        return no_copy();
    };
    match cluster.copy_state(&entry) {
        None => return no_copy(),
        Some(CopyState::Foreign) => {
            return refused(
                "the copy was recorded by another node and is not quarantined; adopt the graph \
                 instead",
            );
        }
        Some(CopyState::Quarantined) => {
            debug_assert_eq!(entry.lifecycle, GraphLifecycle::Quarantined);
        }
    }
    // In a task of its own, as a restore: a request that times out does not
    // stop it halfway.
    joined(tokio::spawn(run(service, graphs, cluster, entry, key)).await)
}

#[cfg(test)]
#[path = "release_tests.rs"]
mod tests;
