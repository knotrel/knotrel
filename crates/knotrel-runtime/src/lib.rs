//! Several independent Knotrel graphs in one process: a registry keyed by
//! tenant and graph identifier, the graph lifecycle, pinning of in-use
//! graphs, per-graph fail-stop and admission.
//!
//! **Unreleased and Experimental.** This crate is not published yet (it is
//! planned for the next minor release), and its whole public API is
//! classified Experimental (decision Q7 of 2026-11-29): it may change in any
//! minor release. Design:
//! [ADR 0015](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0015-graph-runtime-and-registry.md).
//!
//! # Model
//!
//! - A [`Runtime`] holds the graphs of a process. Each graph belongs to one
//!   [`TenantId`] and has an opaque, immutable [`GraphId`]. Every lookup
//!   names the tenant; a graph of another tenant is reported as missing.
//! - Each graph has its own read-write lock around a caller-defined state
//!   `S`, its own admission [`Lane`]s and optional query limiter
//!   ([`AdmissionLimits`]), and its own fail-stop flag: a job that panics
//!   fails only its graph ([`GraphStatus::Failed`]); other graphs keep
//!   serving.
//! - A [`GraphHandle`] pins its graph. Admitting a job ([`GraphHandle::admit`])
//!   takes a lane permit without waiting; the [`Admitted`] value owns the
//!   permit and a pin, and is moved into the worker. A worker that continues
//!   after its caller gave up therefore keeps both until it ends.
//! - [`Runtime::delete`] refuses new work at once and removes the graph when
//!   the last pin is released; [`Deletion`] waits for that within the drain
//!   deadline.
//! - The process-wide import permit ([`Runtime::try_acquire_import`]) does
//!   not multiply with the number of graphs.
//! - Each named tenant has [`TenantQuotas`] over the total of its graphs:
//!   graphs, pending jobs (refused when full) and executing jobs (waited
//!   for). Only the default graph is exempt.
//! - Each graph carries a descriptive [`GraphRecord`] (creation time, record
//!   revision, engine and mode tokens, name, description, environment and
//!   bounded metadata), changed with [`Runtime::update_record`] and listed
//!   page by page with [`Runtime::list_page`]. It is never graph content.
//! - A source-managed graph keeps its synchronization state in a
//!   [`GraphSync`]: the [`StateVersion`], generation and source cursor, the
//!   feeder session and lease, the [`SyncStatus`] with its lock-free
//!   [`ReadinessWord`], and the bounded [`DedupWindow`]. It is a plain value
//!   inside the graph's state `S`, so each graph has its own and the graph
//!   lock serializes its operations.
//!
//! The runtime spawns no thread and does not depend on an executor: jobs are
//! synchronous closures run on the caller's thread ([`Job::write`],
//! [`Job::read`]), and the only `async` functions wait for permits. Run
//! jobs on worker threads (for example Tokio's `spawn_blocking`), never on
//! an async executor thread. The only Tokio feature used is `sync`.
//!
//! # Example
//!
//! Two graphs of two tenants use the same node identifiers independently:
//!
//! ```
//! use knotrel_runtime::{AdmissionLimits, Lane, Runtime, RuntimeConfig, TenantId};
//! use std::collections::BTreeSet;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let runtime: Runtime<BTreeSet<u64>> = Runtime::new(RuntimeConfig::default());
//! let limits = AdmissionLimits::new(32, 4, 2)?;
//! let a = runtime.create(&TenantId::new("a")?, limits, BTreeSet::new())?;
//! let b = runtime.create(&TenantId::new("b")?, limits, BTreeSet::new())?;
//!
//! let job = block_on(a.admit(Lane::Shared)?.start());
//! job.write(&(), |nodes| nodes.insert(1))?;
//!
//! assert!(a.read_now(|nodes| nodes.contains(&1))?);
//! assert!(!b.read_now(|nodes| nodes.contains(&1))?);
//! # Ok(())
//! # }
//! # fn block_on<F: std::future::Future>(f: F) -> F::Output {
//! #     tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(f)
//! # }
//! ```

mod deletion;
mod graph;
mod id;
mod record;
mod registry;
mod snapshot;
mod sync;
mod tenant;

pub use deletion::{Deletion, DrainOutcome};
pub use graph::{
    AdmissionLimits, AdmitError, Admitted, GraphHandle, GraphStatus, GraphUnavailable, Job, Lane,
    LockObserver,
};
pub use id::{GraphId, IdError, TenantId};
pub use record::{GraphRecord, RecordError, RecordPatch};
pub use registry::{
    CreateError, DeleteError, DeletedWhileLoading, GraphEntry, GraphPage, ImportBusy, ImportPermit,
    LoadingGraph, LookupError, Runtime, RuntimeConfig, UpdateError,
};
pub use snapshot::RestoreError;
#[cfg(feature = "test-support")]
pub use sync::GraphSyncFields;
pub use sync::{
    CanonicalOp, DedupEntry, DedupLookup, DedupWindow, GenerationExhausted, GraphSync,
    ReadinessWord, SessionError, StateVersion, SyncStatus,
};
pub use tenant::{TenantQuotas, TenantUsage};

/// Invalid [`AdmissionLimits`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum LimitError {
    /// A lane or the query limiter exceeds [`AdmissionLimits::MAX_PERMITS`].
    TooManyPermits,
    /// A query limiter of zero slots, which would block every query.
    ZeroQueryLimit,
    /// A tenant quota of zero executing jobs, which would block every job.
    ZeroExecutingQuota,
}

impl std::fmt::Display for LimitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::TooManyPermits => "admission limit exceeds the maximum number of permits",
            Self::ZeroQueryLimit => "query limiter needs at least one slot",
            Self::ZeroExecutingQuota => "executing-job quota needs at least one slot",
        })
    }
}

impl std::error::Error for LimitError {}
