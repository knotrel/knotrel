//! Process lifecycle phase shared by the accept loop and the HTTP router.

use crate::{
    api::{self, ErrorCode, Route},
    metrics::{self, Rejection, ServiceTelemetry},
    service::Service,
};
use axum::{
    Json,
    extract::{Request, State},
    http::{HeaderValue, Method, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, futures::Notified};

/// Externally visible server phase.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
#[non_exhaustive]
pub enum Phase {
    /// The server exists but is not yet accepting connections.
    Starting = 0,
    /// The server is accepting connections and serving requests.
    Ready = 1,
    /// Shutdown has begun: admitted work finishes, everything else is rejected.
    Draining = 2,
}

impl Phase {
    const fn from_code(code: u8) -> Self {
        match code {
            code if code == Self::Starting as u8 => Self::Starting,
            code if code == Self::Ready as u8 => Self::Ready,
            _ => Self::Draining,
        }
    }
}

#[cfg(feature = "test-support")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerAction {
    Proceed,
    Panic,
}

#[cfg(feature = "test-support")]
struct WorkerHook {
    started_tx: tokio::sync::oneshot::Sender<()>,
    release_rx: std::sync::mpsc::Receiver<WorkerAction>,
}

#[cfg(feature = "test-support")]
impl std::fmt::Debug for WorkerHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerHook").finish_non_exhaustive()
    }
}

/// Handle allowing test callers to pause or panic the next worker deterministically.
///
/// Only available when the `test-support` feature is enabled. Not supported for production use.
#[cfg(feature = "test-support")]
pub struct WorkerPauseHandle {
    started_rx: tokio::sync::oneshot::Receiver<()>,
    release_tx: std::sync::mpsc::Sender<WorkerAction>,
}

#[cfg(feature = "test-support")]
impl WorkerPauseHandle {
    /// Awaits until the worker has reached the controlled blocking point.
    pub async fn wait_started(&mut self) {
        let _ = (&mut self.started_rx).await;
    }

    /// Releases the worker so it proceeds normally.
    pub fn release(self) {
        let _ = self.release_tx.send(WorkerAction::Proceed);
    }

    /// Releases the worker and instructs it to panic immediately.
    pub fn panic_on_release(self) {
        let _ = self.release_tx.send(WorkerAction::Panic);
    }
}

#[cfg(feature = "test-support")]
type DrainLoopCallback = Box<dyn FnMut(bool, bool, usize) + Send + 'static>;

#[cfg(feature = "test-support")]
struct DrainLoopHook(DrainLoopCallback);

#[cfg(feature = "test-support")]
impl std::fmt::Debug for DrainLoopHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DrainLoopHook").finish_non_exhaustive()
    }
}

/// Decision made by `shutdown_gate` for an incoming request.
///
/// Only available when `test-support` feature is enabled.
#[cfg(feature = "test-support")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GateDecision {
    /// Request was admitted before draining began.
    Admitted,
    /// Request reached the gate while draining and was rejected with 503 `shutting_down`.
    RejectedShuttingDown,
    /// Request is a probe route (/health, /ready) allowed during drain.
    Probe,
}

#[cfg(feature = "test-support")]
type GateCallback = Box<dyn FnMut(&str, GateDecision) + Send + 'static>;

#[cfg(feature = "test-support")]
struct GateHook(GateCallback);

#[cfg(feature = "test-support")]
impl std::fmt::Debug for GateHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GateHook").finish_non_exhaustive()
    }
}

#[cfg(feature = "test-support")]
struct ReadyProbeHook {
    started_tx: tokio::sync::oneshot::Sender<()>,
    release_rx: tokio::sync::oneshot::Receiver<()>,
}

#[cfg(feature = "test-support")]
impl std::fmt::Debug for ReadyProbeHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadyProbeHook").finish_non_exhaustive()
    }
}

/// Handle allowing test callers to pause the next `/ready` probe after lease expiry observation.
///
/// Only available when the `test-support` feature is enabled. Not supported for production use.
#[cfg(feature = "test-support")]
pub struct ProbePauseHandle {
    started_rx: tokio::sync::oneshot::Receiver<()>,
    release_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

#[cfg(feature = "test-support")]
impl ProbePauseHandle {
    /// Awaits until the readiness probe has reached the controlled pause point.
    pub async fn wait_started(&mut self) {
        let _ = (&mut self.started_rx).await;
    }

    /// Releases the readiness probe so it proceeds with publishing.
    pub fn release(mut self) {
        if let Some(tx) = self.release_tx.take() {
            let _ = tx.send(());
        }
    }
}

#[derive(Debug)]
struct LifecycleInner {
    phase: AtomicU8,
    // Outstanding graph jobs, queued or running. Every request touches this
    // count twice, so it is a plain atomic: a `watch` channel took a write
    // lock and eight notifier mutexes per update.
    jobs: AtomicUsize,
    // Woken each time `jobs` drops to zero; the drain loop waits on it.
    jobs_idle: Notify,
    // The cluster node that leaves the cluster once a graceful shutdown
    // drained (cluster mode).
    cluster: std::sync::OnceLock<crate::cluster::WeakClusterNode>,
    // Lets unit tests hold job releases at the decrement boundary.
    #[cfg(all(test, feature = "test-support"))]
    job_release_gate: parking_lot::Mutex<()>,
    #[cfg(feature = "test-support")]
    worker_hook: parking_lot::Mutex<Option<WorkerHook>>,
    #[cfg(feature = "test-support")]
    worker_post_lock_hook: parking_lot::Mutex<Option<WorkerHook>>,
    #[cfg(feature = "test-support")]
    lock_request_hook: parking_lot::Mutex<Option<WorkerHook>>,
    #[cfg(feature = "test-support")]
    drain_loop_hook: parking_lot::Mutex<Option<DrainLoopHook>>,
    #[cfg(feature = "test-support")]
    gate_hook: parking_lot::Mutex<Option<GateHook>>,
    #[cfg(feature = "test-support")]
    ready_probe_hook: parking_lot::Mutex<Option<ReadyProbeHook>>,
}

/// Token tracking an active graph worker job.
///
/// Dropping this token decrements the active worker count on every path,
/// including normal return, early error, or unwinding from a panic.
pub(crate) struct JobGuard {
    lifecycle: Lifecycle,
}

impl Drop for JobGuard {
    fn drop(&mut self) {
        let inner = &self.lifecycle.0;
        #[cfg(all(test, feature = "test-support"))]
        let _gate = inner.job_release_gate.lock();
        let previous = inner.jobs.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous > 0, "job count underflow");
        if previous == 1 {
            inner.jobs_idle.notify_waiters();
        }
    }
}

/// Shared handle for the lifecycle phase and worker tracking.
///
/// Phases only move forward: `Starting`, then `Ready`, then `Draining`.
/// Cloned handles observe the same phase and job count.
#[derive(Clone, Debug)]
pub struct Lifecycle(Arc<LifecycleInner>);

impl Lifecycle {
    /// Creates a handle in [`Phase::Starting`].
    pub fn new() -> Self {
        Self::with_phase(Phase::Starting)
    }

    /// Creates a handle that already reports [`Phase::Ready`].
    pub(crate) fn ready() -> Self {
        Self::with_phase(Phase::Ready)
    }

    fn with_phase(phase: Phase) -> Self {
        Self(Arc::new(LifecycleInner {
            phase: AtomicU8::new(phase as u8),
            jobs: AtomicUsize::new(0),
            jobs_idle: Notify::new(),
            cluster: std::sync::OnceLock::new(),
            #[cfg(all(test, feature = "test-support"))]
            job_release_gate: parking_lot::Mutex::new(()),
            #[cfg(feature = "test-support")]
            worker_hook: parking_lot::Mutex::new(None),
            #[cfg(feature = "test-support")]
            worker_post_lock_hook: parking_lot::Mutex::new(None),
            #[cfg(feature = "test-support")]
            lock_request_hook: parking_lot::Mutex::new(None),
            #[cfg(feature = "test-support")]
            drain_loop_hook: parking_lot::Mutex::new(None),
            #[cfg(feature = "test-support")]
            gate_hook: parking_lot::Mutex::new(None),
            #[cfg(feature = "test-support")]
            ready_probe_hook: parking_lot::Mutex::new(None),
        }))
    }

    /// Returns the current phase.
    pub fn phase(&self) -> Phase {
        Phase::from_code(self.0.phase.load(Ordering::Acquire))
    }

    /// Moves `Starting` to `Ready`; has no effect once draining has begun.
    pub fn mark_ready(&self) {
        let _ = self.0.phase.compare_exchange(
            Phase::Starting as u8,
            Phase::Ready as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    /// Moves any phase to `Draining`; this is irreversible.
    pub fn begin_draining(&self) {
        self.0.phase.store(Phase::Draining as u8, Ordering::Release);
    }

    /// Has `node` leave its cluster once a graceful shutdown drained
    /// ([`Self::drained`]). Only the first node given is kept: one
    /// lifecycle serves one node.
    pub(crate) fn leave_cluster_when_drained(&self, node: crate::cluster::WeakClusterNode) {
        let _ = self.0.cluster.set(node);
    }

    /// Called once a graceful shutdown drained, with no connection or
    /// graph job left: the cluster node, if any, leaves its cluster, which
    /// releases its claims ([`crate::cluster::ClusterNode::leave`]).
    pub(crate) async fn drained(&self) {
        let node = self
            .0
            .cluster
            .get()
            .and_then(crate::cluster::WeakClusterNode::upgrade);
        if let Some(node) = node {
            node.leave().await;
        }
    }

    /// Tracks an outstanding graph worker job.
    pub(crate) fn track_job(&self) -> JobGuard {
        self.0.jobs.fetch_add(1, Ordering::AcqRel);
        JobGuard {
            lifecycle: self.clone(),
        }
    }

    /// Number of outstanding graph jobs currently queued or running.
    pub fn outstanding_jobs(&self) -> usize {
        self.0.jobs.load(Ordering::Acquire)
    }

    /// Completes once the outstanding job count next drops to zero.
    ///
    /// The future observes every drop to zero that happens after it is
    /// created, even before it is first polled, so callers create it before
    /// reading [`Self::outstanding_jobs`] to avoid a lost wakeup.
    pub(crate) fn jobs_idle(&self) -> Notified<'_> {
        self.0.jobs_idle.notified()
    }

    /// Blocks every job release until the guard is dropped (unit tests only).
    #[cfg(all(test, feature = "test-support"))]
    pub(crate) fn hold_job_releases(&self) -> parking_lot::MutexGuard<'_, ()> {
        self.0.job_release_gate.lock()
    }

    /// Installs a pause point for the next worker job to facilitate deterministic testing.
    ///
    /// Only available when the `test-support` feature is enabled.
    #[cfg(feature = "test-support")]
    pub fn pause_next_worker(&self) -> WorkerPauseHandle {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let mut hook = self.0.worker_hook.lock();
        *hook = Some(WorkerHook {
            started_tx,
            release_rx,
        });
        WorkerPauseHandle {
            started_rx,
            release_tx,
        }
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn check_worker_hook(&self) {
        let hook = {
            let mut guard = self.0.worker_hook.lock();
            guard.take()
        };
        if let Some(hook) = hook {
            let _ = hook.started_tx.send(());
            if let Ok(WorkerAction::Panic) = hook.release_rx.recv() {
                panic!("worker paused by test hook instructed to panic");
            }
        }
    }

    #[cfg(not(feature = "test-support"))]
    #[inline(always)]
    pub(crate) fn check_worker_hook(&self) {}

    /// Installs a pause point for the next worker job immediately after releasing the graph lock.
    ///
    /// Only available when the `test-support` feature is enabled.
    #[cfg(feature = "test-support")]
    pub fn pause_next_worker_after_lock(&self) -> WorkerPauseHandle {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let mut hook = self.0.worker_post_lock_hook.lock();
        *hook = Some(WorkerHook {
            started_tx,
            release_rx,
        });
        WorkerPauseHandle {
            started_rx,
            release_tx,
        }
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn check_worker_post_lock_hook(&self) {
        let hook = {
            let mut guard = self.0.worker_post_lock_hook.lock();
            guard.take()
        };
        if let Some(hook) = hook {
            let _ = hook.started_tx.send(());
            if let Ok(WorkerAction::Panic) = hook.release_rx.recv() {
                panic!("worker paused by post-lock test hook instructed to panic");
            }
        }
    }

    #[cfg(not(feature = "test-support"))]
    #[inline(always)]
    pub(crate) fn check_worker_post_lock_hook(&self) {}

    /// Installs a pause point for the next worker job immediately before it
    /// requests the graph lock, after its lock-wait timing has started.
    ///
    /// Only available when the `test-support` feature is enabled.
    #[cfg(feature = "test-support")]
    pub fn pause_next_lock_request(&self) -> WorkerPauseHandle {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let mut hook = self.0.lock_request_hook.lock();
        *hook = Some(WorkerHook {
            started_tx,
            release_rx,
        });
        WorkerPauseHandle {
            started_rx,
            release_tx,
        }
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn check_lock_request_hook(&self) {
        let hook = {
            let mut guard = self.0.lock_request_hook.lock();
            guard.take()
        };
        if let Some(hook) = hook {
            let _ = hook.started_tx.send(());
            if let Ok(WorkerAction::Panic) = hook.release_rx.recv() {
                panic!("worker paused by lock-request test hook instructed to panic");
            }
        }
    }

    #[cfg(not(feature = "test-support"))]
    #[inline(always)]
    pub(crate) fn check_lock_request_hook(&self) {}

    /// Installs a callback hook triggered at the drain observation boundary.
    ///
    /// Parameters passed to the callback:
    /// - `draining`: whether `Phase::Draining` has begun.
    /// - `tasks_empty`: whether `tasks.is_empty()` in `serve()`.
    /// - `active_jobs`: the outstanding job count read by `borrow_and_update()`.
    ///
    /// Only available when the `test-support` feature is enabled.
    #[cfg(feature = "test-support")]
    pub fn on_drain_loop<F>(&self, f: F)
    where
        F: FnMut(bool, bool, usize) + Send + 'static,
    {
        *self.0.drain_loop_hook.lock() = Some(DrainLoopHook(Box::new(f)));
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn check_drain_loop_hook(
        &self,
        draining: bool,
        tasks_empty: bool,
        active_jobs: usize,
    ) {
        let mut hook = self.0.drain_loop_hook.lock();
        if let Some(hook) = hook.as_mut() {
            (hook.0)(draining, tasks_empty, active_jobs);
        }
    }

    /// Installs a callback hook triggered at the shutdown gate admission boundary.
    ///
    /// Only available when the `test-support` feature is enabled.
    #[cfg(feature = "test-support")]
    pub fn on_gate<F>(&self, f: F)
    where
        F: FnMut(&str, GateDecision) + Send + 'static,
    {
        *self.0.gate_hook.lock() = Some(GateHook(Box::new(f)));
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn record_gate_decision(&self, path: &str, decision: GateDecision) {
        let mut hook = self.0.gate_hook.lock();
        if let Some(hook) = hook.as_mut() {
            (hook.0)(path, decision);
        }
    }

    /// Installs a pause point for the next readiness probe after observing lease expiry.
    ///
    /// Only available when the `test-support` feature is enabled.
    #[cfg(feature = "test-support")]
    pub fn pause_next_ready_probe(&self) -> ProbePauseHandle {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let mut hook = self.0.ready_probe_hook.lock();
        *hook = Some(ReadyProbeHook {
            started_tx,
            release_rx,
        });
        ProbePauseHandle {
            started_rx,
            release_tx: Some(release_tx),
        }
    }

    #[cfg(feature = "test-support")]
    pub(crate) async fn check_ready_probe_hook(&self) {
        let hook = {
            let mut guard = self.0.ready_probe_hook.lock();
            guard.take()
        };
        if let Some(hook) = hook {
            let _ = hook.started_tx.send(());
            let _ = hook.release_rx.await;
        }
    }

    #[cfg(not(feature = "test-support"))]
    #[inline(always)]
    pub(crate) async fn check_ready_probe_hook(&self) {}
}

impl Default for Lifecycle {
    fn default() -> Self {
        Self::new()
    }
}

/// State reported by readiness probes and their Prometheus mirror.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ReadinessState {
    Unavailable,
    Draining,
    Starting,
    Ready,
    Uninitialized,
    Loading,
    CatchingUp,
    Stale,
    Desynchronized,
}

impl ReadinessState {
    pub(crate) const STANDALONE: [Self; 4] = [
        Self::Unavailable,
        Self::Draining,
        Self::Starting,
        Self::Ready,
    ];

    pub(crate) const SOURCE_MANAGED: [Self; 9] = [
        Self::Unavailable,
        Self::Draining,
        Self::Starting,
        Self::Ready,
        Self::Uninitialized,
        Self::Loading,
        Self::CatchingUp,
        Self::Stale,
        Self::Desynchronized,
    ];

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Unavailable => "unavailable",
            Self::Draining => "draining",
            Self::Starting => "starting",
            Self::Ready => crate::service::SyncStatus::Ready.as_str(),
            Self::Uninitialized => crate::service::SyncStatus::Uninitialized.as_str(),
            Self::Loading => crate::service::SyncStatus::Loading.as_str(),
            Self::CatchingUp => crate::service::SyncStatus::CatchingUp.as_str(),
            Self::Stale => crate::service::SyncStatus::Stale.as_str(),
            Self::Desynchronized => crate::service::SyncStatus::Desynchronized.as_str(),
        }
    }

    const fn from_sync_status(status: crate::service::SyncStatus) -> Self {
        match status {
            crate::service::SyncStatus::Uninitialized => Self::Uninitialized,
            crate::service::SyncStatus::Loading => Self::Loading,
            crate::service::SyncStatus::CatchingUp => Self::CatchingUp,
            crate::service::SyncStatus::Ready => Self::Ready,
            crate::service::SyncStatus::Stale => Self::Stale,
            crate::service::SyncStatus::Desynchronized => Self::Desynchronized,
        }
    }
}

#[derive(serde::Serialize)]
struct Status {
    status: ReadinessState,
}

/// Reports whether the server can currently accept graph work.
///
/// A failed graph worker, or a cluster node stopped because etcd
/// authentication was turned off unexpectedly, wins over every other state,
/// then draining, then starting. It never takes the graph lock or a worker permit.
pub(crate) async fn readiness(lifecycle: &Lifecycle, service: &Service) -> Response {
    let (status, state) = readiness_answer(lifecycle, service).await;
    no_store((status, Json(Status { status: state })).into_response())
}

/// The body of `GET /ready/cluster`.
#[derive(serde::Serialize)]
struct ClusterStatus {
    /// `/ready`'s state when it is not ready, else the first cluster cause,
    /// else `ready`.
    status: &'static str,
    /// Every cluster cause that holds, in reporting order; empty outside
    /// cluster mode.
    reasons: Vec<crate::cluster::readiness::Cause>,
}

/// Reports whether this node serves its graphs (`GET /ready/cluster`,
/// [`crate::cluster::readiness`]): 200 only when [`readiness`] answers 200
/// and, in cluster mode, no cluster cause holds. A state of `/ready` that is
/// not ready wins over the causes, which are listed in `reasons` either way.
/// Outside cluster mode it answers as `/ready`, with no reasons. Like
/// `/ready`, it never takes the graph lock or a worker permit, and never
/// calls the control plane.
pub(crate) async fn cluster_readiness(lifecycle: &Lifecycle, service: &Service) -> Response {
    let (status, state) = readiness_answer(lifecycle, service).await;
    let reasons = service
        .cluster()
        .map_or_else(Vec::new, crate::cluster::ClusterNode::readiness_causes);
    let (status, word) = match reasons.first() {
        Some(cause) if status == StatusCode::OK => {
            (StatusCode::SERVICE_UNAVAILABLE, cause.as_str())
        }
        _ => (status, state.as_str()),
    };
    no_store(
        (
            status,
            Json(ClusterStatus {
                status: word,
                reasons,
            }),
        )
            .into_response(),
    )
}

/// Marks a probe answer as never cacheable.
fn no_store(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// The status code and state [`readiness`] answers.
async fn readiness_answer(
    lifecycle: &Lifecycle,
    service: &Service,
) -> (StatusCode, ReadinessState) {
    if service.is_unavailable() || cluster_fenced(service) {
        (StatusCode::SERVICE_UNAVAILABLE, ReadinessState::Unavailable)
    } else {
        match lifecycle.phase() {
            Phase::Draining => (StatusCode::SERVICE_UNAVAILABLE, ReadinessState::Draining),
            Phase::Starting => (StatusCode::SERVICE_UNAVAILABLE, ReadinessState::Starting),
            Phase::Ready => {
                if service.mode() == crate::ServerMode::Standalone {
                    (StatusCode::OK, ReadinessState::Ready)
                } else {
                    let word = service.published_readiness_word();
                    let published = crate::service::PublishedReadiness::unpack(word);
                    let is_expired = published.deadline_millis != 0
                        && crate::service::now_to_millis() > published.deadline_millis;

                    match published.status {
                        crate::service::SyncStatus::Uninitialized => (
                            StatusCode::SERVICE_UNAVAILABLE,
                            ReadinessState::Uninitialized,
                        ),
                        crate::service::SyncStatus::Loading => {
                            (StatusCode::SERVICE_UNAVAILABLE, ReadinessState::Loading)
                        }
                        crate::service::SyncStatus::Desynchronized => (
                            StatusCode::SERVICE_UNAVAILABLE,
                            ReadinessState::Desynchronized,
                        ),
                        crate::service::SyncStatus::Stale => {
                            (StatusCode::SERVICE_UNAVAILABLE, ReadinessState::Stale)
                        }
                        crate::service::SyncStatus::CatchingUp => {
                            if is_expired {
                                (StatusCode::SERVICE_UNAVAILABLE, ReadinessState::Stale)
                            } else {
                                (StatusCode::SERVICE_UNAVAILABLE, ReadinessState::CatchingUp)
                            }
                        }
                        crate::service::SyncStatus::Ready => {
                            if is_expired {
                                lifecycle.check_ready_probe_hook().await;

                                if service.try_mark_stale_from_expired_lease(word) {
                                    (StatusCode::SERVICE_UNAVAILABLE, ReadinessState::Stale)
                                } else {
                                    let fresh = service.published_readiness();
                                    let fresh_expired = fresh.deadline_millis != 0
                                        && crate::service::now_to_millis() > fresh.deadline_millis;
                                    if fresh.status == crate::service::SyncStatus::Ready
                                        && !fresh_expired
                                    {
                                        (StatusCode::OK, ReadinessState::Ready)
                                    } else if fresh.status == crate::service::SyncStatus::Ready
                                        && fresh_expired
                                    {
                                        (StatusCode::SERVICE_UNAVAILABLE, ReadinessState::Stale)
                                    } else {
                                        (
                                            StatusCode::SERVICE_UNAVAILABLE,
                                            ReadinessState::from_sync_status(fresh.status),
                                        )
                                    }
                                }
                            } else {
                                (StatusCode::OK, ReadinessState::Ready)
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Whether this cluster node stopped serving because etcd authentication
/// was turned off without a rollback record (ADR 0035), or because the
/// operator excluded it from control-plane layout 2 (ADR 0037 decision 9):
/// `/ready` answers 503 `unavailable` until a probe finds authentication on
/// again, and for good after an exclusion.
fn cluster_fenced(service: &Service) -> bool {
    service
        .cluster()
        .is_some_and(|cluster| cluster.auth_fenced() || cluster.excluded())
}

/// Returns the label `/ready` would report, without changing any state.
///
/// Precedence matches [`readiness`]: unavailable, draining, starting, then
/// (in source-managed mode) the published synchronization status. An
/// expired lease on `ready` or `catching_up` is reported as `stale`, but the
/// published word is never modified: lease expiry stays lazily recorded by
/// `/ready` and feeder calls, so telemetry observation cannot change what
/// other callers see. Lock-free; reads two atomics and the clock.
pub(crate) fn readiness_state(lifecycle: &Lifecycle, service: &Service) -> ReadinessState {
    use crate::service::{PublishedReadiness, SyncStatus, now_to_millis};

    if service.is_unavailable() || cluster_fenced(service) {
        return ReadinessState::Unavailable;
    }
    match lifecycle.phase() {
        Phase::Draining => ReadinessState::Draining,
        Phase::Starting => ReadinessState::Starting,
        Phase::Ready if service.mode() == crate::ServerMode::Standalone => ReadinessState::Ready,
        Phase::Ready => {
            let published = PublishedReadiness::unpack(service.published_readiness_word());
            let expired =
                published.deadline_millis != 0 && now_to_millis() > published.deadline_millis;
            match published.status {
                SyncStatus::Ready | SyncStatus::CatchingUp if expired => ReadinessState::Stale,
                status => ReadinessState::from_sync_status(status),
            }
        }
    }
}

/// True for a `GET` or `HEAD` request on `/health` or `/ready`. Any other
/// method on those paths is new work and gets `503 shutting_down` while
/// draining, like every other non-probe request.
fn is_probe(method: &Method, path: &str) -> bool {
    is_read_method(method)
        && (path == Route::Health.as_str()
            || path == Route::Ready.as_str()
            || path == Route::ClusterReady.as_str())
}

/// True for the methods a probe or scrape may use: `GET` and `HEAD`.
fn is_read_method(method: &Method) -> bool {
    *method == Method::GET || *method == Method::HEAD
}

/// True only for a `GET` or `HEAD` request on the registered `/metrics`
/// route; when metrics are disabled the path is unmatched and draining
/// rejects it like any other request.
pub(crate) fn is_metrics_scrape(request: &Request) -> bool {
    is_read_method(request.method())
        && request
            .extensions()
            .get::<axum::extract::MatchedPath>()
            .is_some_and(|matched| matched.as_str() == Route::Metrics.as_str())
}

/// Whether the request matched a bulk import route.
fn is_bulk_import(request: &Request) -> bool {
    request
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .is_some_and(|matched| {
            [
                Route::Import.as_str(),
                crate::api::GraphRoute::Import.as_str(),
            ]
            .contains(&matched.as_str())
        })
}

pub(crate) fn close_connection(response: &mut Response) {
    response
        .headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
}

/// State of [`shutdown_gate`]: the lifecycle and, when metrics are enabled,
/// the service's rejection counters.
#[derive(Clone)]
pub(crate) struct GateState {
    pub(crate) lifecycle: Lifecycle,
    pub(crate) telemetry: Option<Arc<ServiceTelemetry>>,
}

/// Rejects new work while draining and asks clients to close the connection.
///
/// Probes, and `/metrics` when enabled, stay answerable so orchestrators
/// can observe the drain. A request
/// that passed this gate before draining began runs to completion.
pub(crate) async fn shutdown_gate(
    State(GateState {
        lifecycle,
        telemetry,
    }): State<GateState>,
    request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path();
    let is_draining = lifecycle.phase() == Phase::Draining;
    let probe = is_probe(request.method(), path) || is_metrics_scrape(&request);

    #[cfg(feature = "test-support")]
    {
        let decision = if !is_draining {
            GateDecision::Admitted
        } else if probe {
            GateDecision::Probe
        } else {
            GateDecision::RejectedShuttingDown
        };
        lifecycle.record_gate_decision(path, decision);
    }

    if !is_draining {
        return next.run(request).await;
    }
    let mut response = if probe {
        next.run(request).await
    } else {
        if let Some(telemetry) = &telemetry {
            telemetry.reject(Rejection::ShuttingDown);
        }
        api::error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::ShuttingDown,
            "server is shutting down; retry against another instance".into(),
        )
    };
    close_connection(&mut response);
    response
}

/// State of [`request_timeout`].
#[derive(Clone, Copy)]
pub(crate) struct TimeoutPolicy {
    pub(crate) limit: Duration,
    /// Set when metrics are enabled, so an abandoned graph job can tell a
    /// timeout from any other cancellation.
    pub(crate) mark_timeouts: bool,
}

/// Bounds body receipt plus handling of one request.
///
/// Dropping the handler future cancels body reads and queued admission, but a
/// graph job already handed to a worker still completes: after a timeout the
/// client cannot tell whether its mutation was applied.
///
/// A bulk import is exempt (ADR 0048 decision 5): its body has its own limit
/// on making no progress ([`crate::bulk`]).
pub(crate) async fn request_timeout(
    State(policy): State<TimeoutPolicy>,
    request: Request,
    next: Next,
) -> Response {
    if is_bulk_import(&request) {
        return next.run(request).await;
    }
    let completed = if policy.mark_timeouts {
        let flag = Arc::new(AtomicBool::new(false));
        // Pinned in this frame rather than boxed. The handler is dropped at
        // the end of this block, after the flag is set, so its drop guards
        // see a timeout.
        let handler = std::pin::pin!(metrics::mark_timeouts(flag.clone(), next.run(request)));
        let result = tokio::time::timeout(policy.limit, handler).await;
        if result.is_err() {
            flag.store(true, Ordering::Release);
        }
        result
    } else {
        tokio::time::timeout(policy.limit, next.run(request)).await
    };
    match completed {
        Ok(response) => response,
        Err(_) => {
            tracing::warn!(
                limit_ms = policy.limit.as_millis(),
                "request exceeded its time limit"
            );
            let mut response = api::error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::RequestTimeout,
                "request exceeded the server time limit; its effect is unknown".into(),
            );
            close_connection(&mut response);
            response
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readiness_domains_match_the_http_and_metrics_contract() {
        assert_eq!(
            ReadinessState::STANDALONE.map(ReadinessState::as_str),
            ["unavailable", "draining", "starting", "ready"]
        );
        assert_eq!(
            ReadinessState::SOURCE_MANAGED.map(ReadinessState::as_str),
            [
                "unavailable",
                "draining",
                "starting",
                "ready",
                "uninitialized",
                "loading",
                "catching_up",
                "stale",
                "desynchronized",
            ]
        );
        assert_eq!(crate::ServerMode::Standalone.as_str(), "standalone");
        assert_eq!(crate::ServerMode::SourceManaged.as_str(), "source_managed");
    }

    #[test]
    fn phases_only_move_forward() {
        let lifecycle = Lifecycle::new();
        assert_eq!(lifecycle.phase(), Phase::Starting);
        lifecycle.mark_ready();
        assert_eq!(lifecycle.phase(), Phase::Ready);
        let clone = lifecycle.clone();
        clone.begin_draining();
        assert_eq!(lifecycle.phase(), Phase::Draining);
        lifecycle.mark_ready();
        assert_eq!(lifecycle.phase(), Phase::Draining);
        let early = Lifecycle::new();
        early.begin_draining();
        early.mark_ready();
        assert_eq!(early.phase(), Phase::Draining);
    }

    #[test]
    fn test_lifecycle_default_and_debug_impls() {
        let lifecycle = Lifecycle::default();
        assert_eq!(lifecycle.phase(), Phase::Starting);
        assert!(!is_probe(&Method::GET, "/v1/stats"));
        assert!(is_probe(&Method::GET, "/health"));
        assert!(is_probe(&Method::HEAD, "/ready"));
        assert!(!is_probe(&Method::POST, "/ready"));
        assert!(!is_probe(&Method::POST, "/health"));

        #[cfg(feature = "test-support")]
        {
            let (started_tx, _) = tokio::sync::oneshot::channel();
            let (_release_tx, release_rx) = std::sync::mpsc::channel();
            let worker_hook = WorkerHook {
                started_tx,
                release_rx,
            };
            assert!(format!("{worker_hook:?}").contains("WorkerHook"));

            let drain_hook = DrainLoopHook(Box::new(|_, _, _| {}));
            assert!(format!("{drain_hook:?}").contains("DrainLoopHook"));

            let gate_hook = GateHook(Box::new(|_, _| {}));
            assert!(format!("{gate_hook:?}").contains("GateHook"));

            let (p_tx, _) = tokio::sync::oneshot::channel();
            let (_, p_rx) = tokio::sync::oneshot::channel();
            let probe_hook = ReadyProbeHook {
                started_tx: p_tx,
                release_rx: p_rx,
            };
            assert!(format!("{probe_hook:?}").contains("ReadyProbeHook"));

            assert_eq!(format!("{:?}", GateDecision::Admitted), "Admitted");
            assert_eq!(
                format!("{:?}", GateDecision::RejectedShuttingDown),
                "RejectedShuttingDown"
            );
            assert_eq!(format!("{:?}", GateDecision::Probe), "Probe");
        }
    }

    #[tokio::test]
    async fn test_readiness_branches() {
        use crate::service::{Service, SyncStatus};
        use knotrel_core::ConnectivityGraph;

        let _clock_guard = crate::service::lock_clock_for_test().await;

        let lifecycle = Lifecycle::ready();
        let config = crate::ServerConfig::default().with_mode(crate::ServerMode::SourceManaged);
        let service =
            Service::with_config(ConnectivityGraph::default(), 2, lifecycle.clone(), &config);

        // 1. Uninitialized
        let resp = readiness(&lifecycle, &service).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        // 2. Loading
        service.set_sync_status_for_test(SyncStatus::Loading);
        let resp = readiness(&lifecycle, &service).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        // 3. Desynchronized
        service.set_sync_status_for_test(SyncStatus::Desynchronized);
        let resp = readiness(&lifecycle, &service).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        // 4. Stale
        service.set_sync_status_for_test(SyncStatus::Stale);
        let resp = readiness(&lifecycle, &service).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        // 5. CatchingUp (non-expired deadline)
        let far_future = crate::service::now_to_millis() + 60_000;
        service.set_published_readiness_for_test(SyncStatus::CatchingUp, far_future);
        let resp = readiness(&lifecycle, &service).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        // Advance clock to ensure expiration
        crate::service::advance_clock(std::time::Duration::from_secs(10));

        // 6. CatchingUp (expired deadline -> stale)
        service.set_published_readiness_for_test(SyncStatus::CatchingUp, 1);
        let resp = readiness(&lifecycle, &service).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        // 7. Ready (non-expired deadline -> OK 200)
        let far_future2 = crate::service::now_to_millis() + 60_000;
        service.set_published_readiness_for_test(SyncStatus::Ready, far_future2);
        let resp = readiness(&lifecycle, &service).await;
        assert_eq!(resp.status(), StatusCode::OK);

        // 8. Ready (expired deadline -> try_mark_stale succeeds -> 503 stale)
        service.set_published_readiness_for_test(SyncStatus::Ready, 1);
        let resp = readiness(&lifecycle, &service).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        crate::service::reset_clock();

        // 9. When service is unavailable
        service.mark_unavailable_for_test();
        let resp = readiness(&lifecycle, &service).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    /// Outside cluster mode, `/ready/cluster` answers as `/ready`, with no
    /// reasons.
    #[tokio::test]
    async fn cluster_readiness_outside_cluster_mode_answers_as_ready() {
        use crate::service::Service;
        use knotrel_core::ConnectivityGraph;

        async fn answer(response: Response) -> (StatusCode, serde_json::Value) {
            let status = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap();
            (status, serde_json::from_slice(&bytes).unwrap())
        }
        let lifecycle = Lifecycle::new();
        let config = crate::ServerConfig::default();
        let service =
            Service::with_config(ConnectivityGraph::default(), 2, lifecycle.clone(), &config);
        for (step, word) in [(0, "starting"), (1, "ready"), (2, "draining")] {
            match step {
                1 => lifecycle.mark_ready(),
                2 => lifecycle.begin_draining(),
                _ => {}
            }
            let ready = answer(readiness(&lifecycle, &service).await).await;
            let cluster = cluster_readiness(&lifecycle, &service).await;
            assert_eq!(cluster.headers()[header::CACHE_CONTROL], "no-store");
            let cluster = answer(cluster).await;
            assert_eq!(cluster.0, ready.0);
            assert_eq!(ready.1, serde_json::json!({"status": word}));
            assert_eq!(
                cluster.1,
                serde_json::json!({"status": word, "reasons": []})
            );
        }
        assert!(is_probe(&Method::GET, "/ready/cluster"));
        assert!(!is_probe(&Method::POST, "/ready/cluster"));
    }

    async fn probe_label(lifecycle: &Lifecycle, service: &Service) -> String {
        let body = readiness(lifecycle, service).await.into_body();
        let bytes = axum::body::to_bytes(body, 1024).await.unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        text.trim_start_matches(r#"{"status":""#)
            .trim_end_matches(r#""}"#)
            .to_owned()
    }

    /// Telemetry must report what `/ready` would report, by the same
    /// precedence, without itself recording an expired lease as `stale`.
    #[tokio::test]
    async fn observed_readiness_matches_probe_without_transitioning() {
        use crate::service::{Service, SyncStatus};
        use knotrel_core::ConnectivityGraph;

        let _clock_guard = crate::service::lock_clock_for_test().await;
        crate::service::advance_clock(std::time::Duration::from_secs(10));
        let future = || crate::service::now_to_millis() + 60_000;

        let standalone = crate::ServerConfig::default();
        let managed = standalone
            .clone()
            .with_mode(crate::ServerMode::SourceManaged);
        let draining = Lifecycle::ready();
        draining.begin_draining();
        let phases = [
            ("starting", Lifecycle::new()),
            ("ready", Lifecycle::ready()),
            ("draining", draining),
        ];
        let statuses: [(SyncStatus, bool, &str); 8] = [
            (SyncStatus::Uninitialized, false, "uninitialized"),
            (SyncStatus::Loading, false, "loading"),
            (SyncStatus::Desynchronized, false, "desynchronized"),
            (SyncStatus::Stale, false, "stale"),
            (SyncStatus::CatchingUp, false, "catching_up"),
            (SyncStatus::CatchingUp, true, "stale"),
            (SyncStatus::Ready, false, "ready"),
            (SyncStatus::Ready, true, "stale"),
        ];

        for (phase, lifecycle) in phases {
            let service = Service::with_config(
                ConnectivityGraph::default(),
                2,
                lifecycle.clone(),
                &standalone,
            );
            assert_eq!(readiness_state(&lifecycle, &service).as_str(), phase);
            assert_eq!(probe_label(&lifecycle, &service).await, phase);

            for (status, expired, label) in statuses {
                let service = Service::with_config(
                    ConnectivityGraph::default(),
                    2,
                    lifecycle.clone(),
                    &managed,
                );
                let deadline = if expired { 1 } else { future() };
                service.set_published_readiness_for_test(status, deadline);
                let expected = if phase == "ready" { label } else { phase };
                let word = service.published_readiness_word();
                for _ in 0..2 {
                    assert_eq!(readiness_state(&lifecycle, &service).as_str(), expected);
                    assert_eq!(service.published_readiness_word(), word, "{status:?}");
                }
                assert_eq!(probe_label(&lifecycle, &service).await, expected);
                assert_eq!(readiness_state(&lifecycle, &service).as_str(), expected);

                service.mark_unavailable_for_test();
                assert_eq!(
                    readiness_state(&lifecycle, &service).as_str(),
                    "unavailable"
                );
                assert_eq!(probe_label(&lifecycle, &service).await, "unavailable");
            }
        }
        crate::service::reset_clock();
    }

    #[cfg(feature = "test-support")]
    #[tokio::test]
    async fn test_readiness_probe_race_branches() {
        use crate::service::{Service, SyncStatus};
        use knotrel_core::ConnectivityGraph;

        let _clock_guard = crate::service::lock_clock_for_test().await;
        crate::service::advance_clock(std::time::Duration::from_secs(10));

        let lifecycle = Lifecycle::ready();
        let config = crate::ServerConfig::default().with_mode(crate::ServerMode::SourceManaged);
        let service =
            Service::with_config(ConnectivityGraph::default(), 2, lifecycle.clone(), &config);

        // Branch 1: Probe pauses after observing expired lease; concurrent update sets Ready with fresh future deadline
        service.set_published_readiness_for_test(SyncStatus::Ready, 1);
        let mut handle = lifecycle.pause_next_ready_probe();
        let l_clone = lifecycle.clone();
        let s_clone = service.clone();
        let task = tokio::spawn(async move { readiness(&l_clone, &s_clone).await });
        tokio::time::timeout(std::time::Duration::from_secs(5), handle.wait_started())
            .await
            .expect("probe pause wait_started timed out");
        let far_future = crate::service::now_to_millis() + 60_000;
        service.set_published_readiness_for_test(SyncStatus::Ready, far_future);
        handle.release();
        let resp = task.await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // Branch 2: Probe pauses after observing expired lease; concurrent update changes status to Desynchronized
        service.set_published_readiness_for_test(SyncStatus::Ready, 1);
        let mut handle = lifecycle.pause_next_ready_probe();
        let l_clone = lifecycle.clone();
        let s_clone = service.clone();
        let task = tokio::spawn(async move { readiness(&l_clone, &s_clone).await });
        tokio::time::timeout(std::time::Duration::from_secs(5), handle.wait_started())
            .await
            .expect("probe pause wait_started timed out");
        service.set_published_readiness_for_test(SyncStatus::Desynchronized, 0);
        handle.release();
        let resp = task.await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        // Branch 3: Probe pauses after observing expired lease; concurrent update sets Ready with still expired deadline
        service.set_published_readiness_for_test(SyncStatus::Ready, 1);
        let mut handle = lifecycle.pause_next_ready_probe();
        let l_clone = lifecycle.clone();
        let s_clone = service.clone();
        let task = tokio::spawn(async move { readiness(&l_clone, &s_clone).await });
        tokio::time::timeout(std::time::Duration::from_secs(5), handle.wait_started())
            .await
            .expect("probe pause wait_started timed out");
        service.set_published_readiness_for_test(SyncStatus::Ready, 1);
        handle.release();
        let resp = task.await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        crate::service::reset_clock();
    }
}
