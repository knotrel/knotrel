//! Per-tenant quotas (decision Q4 of ADR 0015).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::Semaphore;

use crate::LimitError;

/// Quotas of one tenant, over the total of all its graphs.
///
/// - `max_graphs`: registered graphs, counting loading graphs and graphs
///   being deleted until they are removed. Creating one more is refused.
/// - `max_pending_jobs`: admitted jobs not yet finished, queued or running,
///   on any lane of any of its graphs (imports included). Admitting one more
///   is refused at once, like a full lane.
/// - `max_executing_jobs`: started jobs not yet finished. A further job
///   waits (first come, first served) after admission and before it starts;
///   this bounds the tenant's share of the worker threads.
///
/// A job counts until its worker ends, also when its caller has gone (an
/// HTTP timeout). The internal [`TenantId::local_default`](crate::TenantId::local_default)
/// tenant, which owns the default graph of the single-graph routes, has no
/// quotas: those routes keep exactly their per-graph lanes.
///
/// # Examples
///
/// ```
/// use knotrel_runtime::TenantQuotas;
///
/// let quotas = TenantQuotas::new(4, 16, 2)?;
/// assert_eq!(quotas.max_graphs(), 4);
/// assert_eq!(TenantQuotas::default().max_graphs(), TenantQuotas::DEFAULT_MAX_GRAPHS);
/// assert!(TenantQuotas::new(4, 16, 0).is_err());
/// # Ok::<(), knotrel_runtime::LimitError>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TenantQuotas {
    max_graphs: usize,
    max_pending_jobs: usize,
    max_executing_jobs: usize,
}

impl TenantQuotas {
    /// Default graph quota (maintainer decision of 2026-11-29 on #156).
    pub const DEFAULT_MAX_GRAPHS: usize = 16;
    /// Default pending-job quota: twice the server's default shared lane
    /// (maintainer decision of 2026-11-29 on #156).
    pub const DEFAULT_MAX_PENDING_JOBS: usize = 64;

    /// Quotas with explicit values.
    ///
    /// # Errors
    ///
    /// [`LimitError::ZeroExecutingQuota`] for `max_executing_jobs == 0`,
    /// which would block every job; [`LimitError::TooManyPermits`] if a job
    /// quota exceeds [`AdmissionLimits::MAX_PERMITS`](crate::AdmissionLimits::MAX_PERMITS).
    /// Zero graphs or zero pending jobs are allowed and refuse everything.
    pub fn new(
        max_graphs: usize,
        max_pending_jobs: usize,
        max_executing_jobs: usize,
    ) -> Result<Self, LimitError> {
        if max_executing_jobs == 0 {
            return Err(LimitError::ZeroExecutingQuota);
        }
        if max_pending_jobs.max(max_executing_jobs) > Semaphore::MAX_PERMITS {
            return Err(LimitError::TooManyPermits);
        }
        Ok(Self {
            max_graphs,
            max_pending_jobs,
            max_executing_jobs,
        })
    }

    /// The graph quota.
    pub fn max_graphs(&self) -> usize {
        self.max_graphs
    }

    /// The pending-job quota.
    pub fn max_pending_jobs(&self) -> usize {
        self.max_pending_jobs
    }

    /// The executing-job quota.
    pub fn max_executing_jobs(&self) -> usize {
        self.max_executing_jobs
    }
}

impl Default for TenantQuotas {
    /// 16 graphs, 64 pending jobs, and as many executing jobs as the CPUs
    /// available to the process (`std::thread::available_parallelism`, 1 if
    /// unknown); maintainer decision of 2026-11-29 on #156.
    fn default() -> Self {
        let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
        Self {
            max_graphs: Self::DEFAULT_MAX_GRAPHS,
            max_pending_jobs: Self::DEFAULT_MAX_PENDING_JOBS,
            max_executing_jobs: cpus.min(Semaphore::MAX_PERMITS),
        }
    }
}

/// A snapshot of one tenant's usage against its quotas.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TenantUsage {
    /// Registered graphs (loading and deleting ones included).
    pub graphs: usize,
    /// Admitted jobs not yet finished.
    pub pending_jobs: usize,
    /// Started jobs not yet finished.
    pub executing_jobs: usize,
    /// The quotas the usage is measured against.
    pub quotas: TenantQuotas,
}

/// The live account of one tenant with quotas.
///
/// Created with the tenant's first graph and dropped from the registry with
/// its last one; every graph cell of the tenant holds it, so admission never
/// touches the registry. A tenant's account can be dropped only once all its
/// graphs are removed, which requires every worker of those graphs to have
/// ended, so no job is ever counted against a stale account.
pub(crate) struct TenantAccount {
    quotas: TenantQuotas,
    /// Changed only under the registry's write lock.
    graphs: AtomicUsize,
    pub(crate) pending: Arc<Semaphore>,
    pub(crate) executing: Arc<Semaphore>,
}

impl TenantAccount {
    pub(crate) fn new(quotas: TenantQuotas) -> Self {
        Self {
            quotas,
            graphs: AtomicUsize::new(0),
            pending: Arc::new(Semaphore::new(quotas.max_pending_jobs)),
            executing: Arc::new(Semaphore::new(quotas.max_executing_jobs)),
        }
    }

    /// Counts one more graph if the quota allows it. Registry write lock held.
    pub(crate) fn try_add_graph(&self) -> bool {
        let graphs = self.graphs.load(Ordering::Relaxed);
        if graphs >= self.quotas.max_graphs {
            return false;
        }
        self.graphs.store(graphs + 1, Ordering::Relaxed);
        true
    }

    /// Counts one graph fewer; returns the remaining count. Registry write
    /// lock held.
    pub(crate) fn remove_graph(&self) -> usize {
        let graphs = self.graphs.load(Ordering::Relaxed).saturating_sub(1);
        self.graphs.store(graphs, Ordering::Relaxed);
        graphs
    }

    pub(crate) fn usage(&self) -> TenantUsage {
        let quotas = self.quotas;
        TenantUsage {
            graphs: self.graphs.load(Ordering::Relaxed),
            pending_jobs: quotas
                .max_pending_jobs
                .saturating_sub(self.pending.available_permits()),
            executing_jobs: quotas
                .max_executing_jobs
                .saturating_sub(self.executing.available_permits()),
            quotas,
        }
    }
}
