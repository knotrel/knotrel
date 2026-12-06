//! The in-place replace of an `external/snapshot` graph from a backup of it
//! (#293; ADR 0021, decision 6; ADR 0016, decision 5).
//!
//! 1. One shared job pins the graph and makes it resident through the
//!    residency hook ([`Service::make_resident`]), then the restored graph's
//!    estimate is reserved in the graph, tenant and global budgets
//!    (ADR 0020, decision 5; ADR 0023). A refusal changes nothing.
//! 2. Off the graph lock, while the graph keeps serving, the backup is
//!    verified completely and materialized in `graphs/<graph_id>.replace/`,
//!    and the restored engine is built from it by the ordinary snapshot
//!    load. Its progress must name a source position to resume from. A
//!    corrupt or unusable backup is refused here.
//! 3. Under the exclusive lock, so every write admitted before it has
//!    completed: a snapshot of the graph being published (it holds the
//!    snapshot store's lock) answers 409 `snapshot_in_progress` and an
//!    exhausted generation counter 409 `generation_exhausted`; then the
//!    staged directory is swapped in
//!    ([`knotrel_runtime::DataLayout::swap_replacement`], the publication
//!    point) and the built engine is installed as the next generation
//!    ([`GraphState::begin_replaced_generation`]): `catching_up` at the
//!    backup's source position, never ready before the feeder's barrier.
//!    The previous engine is dropped after the lock is released.
//!
//! # Failures
//!
//! - Before the swap, and for a swap that renamed everything back (the
//!   graph's directory and the staged one are both in place), the graph
//!   keeps its previous content, generation and files.
//! - After any other swap failure the files on disk may be either version,
//!   or the previous ones may be set aside, so the graph is failed until
//!   restart. Startup puts an interrupted swap's previous files back
//!   ([`knotrel_runtime::GraphCatalog::open`]) and restores the graph from
//!   its newest snapshot, as a new generation.
//! - The engine is installed only after a successful swap, and a new
//!   generation always starts `catching_up`: no failure leaves a ready graph
//!   with content it did not have before, an empty one included.
//!
//! A `POST /v1/graphs/{graph_id}/snapshots` that opens the store between the
//! check of step 3 and the swap writes, after the lock is released, a
//! snapshot of the restored generation: never of the previous content.
//!
//! # Cost
//!
//! Verification, materialization and the engine build are `O(backup size)`
//! and run off the lock; the reservation covers the built engine until it
//! is installed. The lock is held for the store check, two renames with
//! their directory syncs, and an `O(1)` installation.

use std::io;

use knotrel_runtime::DataLayout;

use super::*;
use crate::graph::ServiceGraph;
use crate::snapshot::{RestoredGraph, SnapshotDir};

/// Publishes the replace of an `external/snapshot` graph (module
/// documentation). Blocking; `staging` names `graphs/<graph_id>.replace/`,
/// which the caller removes afterwards.
pub(super) fn publish(
    service: &Service,
    request: &ReplaceRequest,
    source: &Source<'_>,
    staging: &CataloguedGraph,
    layout: &DataLayout,
) -> Result<RestoreReport, Refusal> {
    let id = request.handle.id();
    // The job's pin keeps the graph loaded until the swap settles; a bare
    // handle does not (ADR 0020, decision 7).
    let admitted = request
        .handle
        .admit(knotrel_runtime::Lane::Shared)
        .map_err(admission_refused)?;
    let job = tokio::runtime::Handle::current().block_on(admitted.start());
    service
        .make_resident(&job)
        .map_err(crate::api::service_error)
        .map_err(refused)?;
    // Held until the engine is installed and settled: the previous content
    // stays counted meanwhile.
    let estimate = crate::residency::restore_estimate(source.stored_bytes());
    let reservation = crate::residency::reserve(service, &request.tenant, Some(id), estimate)
        .map_err(memory_refusal)?;
    let (report, restored) = stage(source, staging)?;
    #[cfg(test)]
    faults::after_staging(id)?;
    let installed = request.handle.write_now(|state| {
        install(state, restored, layout, id).map_err(|failure| match failure {
            Failure::Unchanged(refusal) => refusal,
            Failure::Unrecoverable(reason) => unrecoverable(&request.handle, &reason),
        })
    });
    let previous = installed.map_err(graph_unavailable).map_err(refused)??;
    drop(previous);
    drop(reservation);
    drop(job);
    Ok(report)
}

/// Verifies and materializes the backup in `staging`, then builds its
/// engine through the ordinary snapshot load and checks that its progress
/// can start a generation. The staged store is closed before this
/// returns. Blocking.
fn stage(
    source: &Source<'_>,
    staging: &CataloguedGraph,
) -> Result<(RestoreReport, RestoredGraph), Refusal> {
    discard(staging);
    staging.dirs.create().map_err(failed)?;
    let limits = image_limits(source.settings);
    let report = materialize(source.dir, source.manifest, staging, &limits, 0)?;
    let dir = SnapshotDir::open_graph(
        staging.dirs.snapshots.clone(),
        staging.id.as_str(),
        staging.tenant.name(),
    )
    .map_err(failed)?;
    let restored = dir
        .load(source.settings)
        .map_err(not_replayable)?
        .ok_or_else(unusable_snapshot)?;
    resumable(&restored)?;
    Ok((report, restored))
}

/// 422 `backup_corrupt` unless `restored`'s progress can start a generation
/// (a generation, a source ID, epoch and position to resume from).
fn resumable(restored: &RestoredGraph) -> Result<(), Refusal> {
    knotrel_runtime::GraphSync::new(1)
        .begin_restored_generation(&restored.progress)
        .map(drop)
        .map_err(|error| not_replayable(error.to_string()))
}

/// Why an installation did not happen.
enum Failure {
    /// The graph, its generation and its files are unchanged.
    Unchanged(Refusal),
    /// The files may have changed but the engine was not installed: the
    /// graph must be failed.
    Unrecoverable(String),
}

/// Swaps the staged files in and installs `restored` as the next
/// generation (module documentation, step 3). Runs under the exclusive
/// lock. Returns the previous engine.
fn install(
    state: &mut GraphState,
    restored: RestoredGraph,
    layout: &DataLayout,
    id: &GraphId,
) -> Result<ServiceGraph, Failure> {
    let current = layout.graph(id);
    // A snapshot being published holds the store's lock; nothing else does
    // while this job pins the graph.
    match LocalStore::open(&current.snapshots, LocalStoreOptions::default()) {
        Ok(store) => drop(store),
        Err(StoreError::Locked) => return Err(Failure::Unchanged(snapshot_running())),
        Err(error) => return Err(Failure::Unchanged(failed(error))),
    }
    if !state.generation_can_advance() {
        return Err(Failure::Unchanged(generation_exhausted()));
    }
    match swap(layout, id) {
        Ok(()) => state
            .begin_replaced_generation(restored)
            .map_err(Failure::Unrecoverable),
        // Renamed back: the previous files match the engine still installed.
        Err(error) if current.dir.is_dir() && layout.replace_staging(id).dir.is_dir() => {
            Err(Failure::Unchanged(failed(format!(
                "the restored files could not be swapped in: {error}"
            ))))
        }
        Err(error) => Err(Failure::Unrecoverable(format!(
            "the swap of the restored files failed: {error}"
        ))),
    }
}

/// Swaps the staged directory in (the publication point).
fn swap(layout: &DataLayout, id: &GraphId) -> io::Result<()> {
    #[cfg(test)]
    if let Some(result) = faults::swap(layout, id) {
        return result;
    }
    layout.swap_replacement(id)
}

/// 409 `snapshot_in_progress`: a snapshot of the graph is being published.
fn snapshot_running() -> Refusal {
    refused(error_response(
        StatusCode::CONFLICT,
        ErrorCode::SnapshotInProgress,
        "a snapshot of this graph is being published; retry the replace".into(),
    ))
}

/// 409 `generation_exhausted`: the generation counter cannot advance.
fn generation_exhausted() -> Refusal {
    refused(error_response(
        StatusCode::CONFLICT,
        ErrorCode::GenerationExhausted,
        "the graph's generation counter cannot advance".into(),
    ))
}

/// Fault injection at the publication boundaries, for tests only: a fault
/// is planned for one graph and used by its next replace.
#[cfg(test)]
pub(crate) mod faults {
    use std::io;
    use std::sync::Mutex;

    use knotrel_runtime::{DataLayout, GraphId};

    use super::{Refusal, failed};

    /// Where a replace fails.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) enum Fault {
        /// After staging, before the exclusive lock.
        Staged,
        /// The swap fails before renaming anything.
        SwapRefused,
        /// The swap sets the previous files aside, fails, and renames them
        /// back.
        RolledBack,
        /// The swap sets the previous files aside and fails: the graph has
        /// no directory (a crash at this point leaves the same state).
        HalfSwapped,
        /// The swap completes, then fails (a directory sync, say).
        Unsynced,
    }

    /// Planned faults, by graph.
    static PLAN: Mutex<Vec<(String, Fault)>> = Mutex::new(Vec::new());

    /// Plans `fault` for the next replace of graph `id`.
    pub(crate) fn inject(id: &str, fault: Fault) {
        PLAN.lock().unwrap().push((id.to_owned(), fault));
    }

    /// Removes and returns graph `id`'s planned fault if `select` accepts it.
    fn take(id: &GraphId, select: impl Fn(Fault) -> bool) -> Option<Fault> {
        let mut plan = PLAN.lock().unwrap();
        let index = plan
            .iter()
            .position(|(graph, fault)| graph == id.as_str() && select(*fault))?;
        Some(plan.remove(index).1)
    }

    /// Fails after staging if planned.
    pub(super) fn after_staging(id: &GraphId) -> Result<(), Refusal> {
        match take(id, |fault| fault == Fault::Staged) {
            Some(_) => Err(failed("injected fault after staging")),
            None => Ok(()),
        }
    }

    /// The swap with its planned fault, or `None` for the real swap.
    pub(super) fn swap(layout: &DataLayout, id: &GraphId) -> Option<io::Result<()>> {
        let fault = take(id, |fault| fault != Fault::Staged)?;
        let current = layout.graph(id).dir;
        let replaced = current.with_file_name(format!("{}.replaced", id.as_str()));
        let injected = Err(io::Error::other("injected fault"));
        Some(match fault {
            // `Staged` is taken after staging, never here.
            Fault::Staged | Fault::SwapRefused => injected,
            Fault::RolledBack => std::fs::rename(&current, &replaced)
                .and_then(|()| std::fs::rename(&replaced, &current))
                .and(injected),
            Fault::HalfSwapped => std::fs::rename(&current, &replaced).and(injected),
            Fault::Unsynced => layout.swap_replacement(id).and(injected),
        })
    }
}

#[cfg(test)]
mod tests;
