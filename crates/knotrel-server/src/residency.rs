//! Memory budgets in the server (experimental, new in 1.4; ADR 0020 and
//! ADR 0023, #159).
//!
//! With `KNOTREL_MEMORY_BUDGET` the router's runtime accounts every graph:
//! its engine's report of the containers it owns plus the inspection node
//! index ([`crate::graph::ServiceGraph::allocated_bytes`]), and a fixed
//! amount per graph for the runtime's own structures. Work that adds memory
//! reserves it first, atomically over the graph, tenant and global budgets:
//!
//! - a batch reserves the growth its engine can bound beforehand
//!   ([`crate::graph::ServiceGraph::growth_bound`]) under the graph lock;
//!   after it, the graph's accounted bytes are reconciled with the engine's
//!   report, growth beyond the bound included (ADR 0023 decisions 2 and 3);
//! - a creation reserves the empty graph's bytes, and an import the bytes
//!   of the graph it builds, before anything changes ([`reserve`]); a
//!   restore (#160) does the same.
//!
//! While a graph, its tenant or the process is over budget, reads and
//! batches that cannot grow a graph are served and growing batches are
//! refused (ADR 0023 decision 4). This module maps the runtime's refusals
//! to the HTTP error codes and counts them for `/metrics`.
//!
//! Without a budget nothing here runs: no reservation is taken and no
//! request is refused for memory (ADR 0020 decision 9).

use std::sync::atomic::{AtomicU64, Ordering};

use axum::{
    http::{HeaderValue, StatusCode, header::RETRY_AFTER},
    response::{IntoResponse, Response},
};
use knotrel_runtime::{BudgetScope, GraphId, MemoryError, Reservation, TenantId};

use crate::api::{ErrorCode, error_response};
use crate::service::Service;

/// The `Retry-After` of a `memory_busy` answer, in seconds: a hint, not a
/// promise. Room comes back when eviction or finishing work frees it, and
/// no recovery time is promised (ADR 0023 decision 4).
const RETRY_AFTER_SECONDS: u64 = 1;

/// A request refused for memory, with its HTTP error code. Nothing ran:
/// data and revision are unchanged, and reads are still served.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MemoryRefusal {
    /// 503 `memory_busy`, retryable: only the global budget has no room
    /// now.
    Busy,
    /// 409 `memory_budget_exceeded`: the graph's or the tenant's budget has
    /// no room, or is already exceeded.
    BudgetExceeded,
    /// 409 `graph_too_large`: the reservation alone exceeds a budget.
    TooLarge,
}

impl MemoryRefusal {
    /// Every refusal, in the order of the `code` label of
    /// `knotrel_memory_refusals_total`.
    pub(crate) const ALL: [Self; 3] = [Self::Busy, Self::BudgetExceeded, Self::TooLarge];

    /// The refusal of a growing batch (ADR 0020 decision 7, ADR 0023
    /// decision 4): `memory_budget_exceeded` when the graph or tenant
    /// budget is the limit, `memory_busy` when only the global one is.
    pub(crate) fn of_write(error: MemoryError) -> Self {
        match error {
            MemoryError::Busy | MemoryError::TooLarge(BudgetScope::Global) => Self::Busy,
            _ => Self::BudgetExceeded,
        }
    }

    /// The refusal of a creation, import or restore that could not reserve
    /// its peak (ADR 0020 decision 7).
    pub(crate) fn of_peak(error: MemoryError) -> Self {
        match error {
            MemoryError::TooLarge(_) => Self::TooLarge,
            MemoryError::BudgetExceeded(_) => Self::BudgetExceeded,
            _ => Self::Busy,
        }
    }

    /// The error code.
    pub(crate) fn code(self) -> ErrorCode {
        match self {
            Self::Busy => ErrorCode::MemoryBusy,
            Self::BudgetExceeded => ErrorCode::MemoryBudgetExceeded,
            Self::TooLarge => ErrorCode::GraphTooLarge,
        }
    }

    /// The HTTP status.
    pub(crate) fn status(self) -> StatusCode {
        match self {
            Self::Busy => StatusCode::SERVICE_UNAVAILABLE,
            Self::BudgetExceeded | Self::TooLarge => StatusCode::CONFLICT,
        }
    }

    /// The error message.
    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::Busy => {
                "the global memory budget has no room now; nothing was applied, retry later"
            }
            Self::BudgetExceeded => {
                "the graph's or the tenant's memory budget has no room; nothing was applied and \
                 reads are still served"
            }
            Self::TooLarge => "the graph alone exceeds a memory budget; nothing was changed",
        }
    }

    /// The error response; `memory_busy` carries `Retry-After`.
    pub(crate) fn response(self) -> Response {
        let mut response = error_response(self.status(), self.code(), self.message().into());
        if self == Self::Busy {
            response
                .headers_mut()
                .insert(RETRY_AFTER, HeaderValue::from(RETRY_AFTER_SECONDS));
        }
        response
    }
}

impl IntoResponse for MemoryRefusal {
    fn into_response(self) -> Response {
        self.response()
    }
}

/// Counts of memory refusals by code, for `knotrel_memory_refusals_total`.
/// Kept whether or not metrics are enabled: three relaxed counters.
#[derive(Debug, Default)]
pub(crate) struct Refusals([AtomicU64; 3]);

impl Refusals {
    /// Counts `refusal`.
    pub(crate) fn count(&self, refusal: MemoryRefusal) {
        self.0[refusal as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// The count of `refusal`.
    pub(crate) fn get(&self, refusal: MemoryRefusal) -> u64 {
        self.0[refusal as usize].load(Ordering::Relaxed)
    }
}

/// Reserves `bytes` for work that adds memory before it changes any state
/// (ADR 0020 decisions 5 and 7): a creation or a restore into a new graph
/// (`graph` is `None`), or an import or a replacing restore into `graph`,
/// whose current bytes stay counted until it is replaced. Hold the
/// reservation until the new state is installed, then drop it: the graph's
/// real size is accounted from then on. Never waits and never evicts.
/// Always succeeds, holding nothing, without a budget.
///
/// # Errors
///
/// The refusal, counted: `graph_too_large` if `bytes` alone exceed a
/// budget, `memory_budget_exceeded` if the graph or tenant budget has no
/// room, `memory_busy` if only the global one has none.
pub(crate) fn reserve(
    service: &Service,
    tenant: &TenantId,
    graph: Option<&GraphId>,
    bytes: u64,
) -> Result<Reservation, MemoryRefusal> {
    service
        .runtime()
        .try_reserve(tenant, graph, bytes)
        .map_err(|error| {
            let refusal = MemoryRefusal::of_peak(error);
            service.count_memory_refusal(refusal);
            tracing::warn!(
                code = refusal.code().as_str(),
                bytes,
                "memory reservation refused"
            );
            refusal
        })
}

/// The accounted bytes of a new, empty graph of `engine` under `config`:
/// what a creation reserves before anything changes. The runtime's fixed
/// amount per graph is included, because the reservation stands for the
/// whole settled size the graph will have.
pub(crate) fn creation_bytes(
    config: &crate::ServerConfig,
    engine: knotrel_core::EngineConfig,
) -> u64 {
    crate::graph::ServiceGraph::empty(
        engine,
        config.graph_limits(),
        config.topology_lifecycle(),
        config.inspection(),
    )
    .allocated_bytes()
    .saturating_add(config.residency_config().graph_overhead())
}

/// The expected peak accounted bytes of a graph rebuilt from `stored_bytes`
/// of checkpoint or snapshot and log on disk, without reading them: the
/// stored bytes themselves. The fixed amount per graph is added by the
/// runtime. The real size is accounted once the graph is installed; an
/// underestimate is handled like growth beyond a bound (ADR 0023
/// decision 4). For restores (#160) and loads of graphs not resident since
/// startup.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "called by the restore of #160 (WP-B2)")
)]
pub(crate) fn restore_estimate(stored_bytes: u64) -> u64 {
    stored_bytes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_and_peaks_map_to_their_codes() {
        use BudgetScope::{Global, Graph, Tenant};
        for (error, write, peak) in [
            (MemoryError::Busy, MemoryRefusal::Busy, MemoryRefusal::Busy),
            (
                MemoryError::BudgetExceeded(Graph),
                MemoryRefusal::BudgetExceeded,
                MemoryRefusal::BudgetExceeded,
            ),
            (
                MemoryError::BudgetExceeded(Tenant),
                MemoryRefusal::BudgetExceeded,
                MemoryRefusal::BudgetExceeded,
            ),
            (
                MemoryError::TooLarge(Graph),
                MemoryRefusal::BudgetExceeded,
                MemoryRefusal::TooLarge,
            ),
            (
                MemoryError::TooLarge(Global),
                MemoryRefusal::Busy,
                MemoryRefusal::TooLarge,
            ),
        ] {
            assert_eq!(MemoryRefusal::of_write(error), write, "{error:?}");
            assert_eq!(MemoryRefusal::of_peak(error), peak, "{error:?}");
        }
    }

    #[test]
    fn responses_carry_status_code_and_retry_after() {
        let busy = MemoryRefusal::Busy.response();
        assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(busy.headers()[RETRY_AFTER], "1");
        for refusal in [MemoryRefusal::BudgetExceeded, MemoryRefusal::TooLarge] {
            let response = refusal.into_response();
            assert_eq!(response.status(), StatusCode::CONFLICT);
            assert!(response.headers().get(RETRY_AFTER).is_none());
        }
        let refusals = Refusals::default();
        refusals.count(MemoryRefusal::TooLarge);
        assert_eq!(
            MemoryRefusal::ALL.map(|refusal| refusals.get(refusal)),
            [0, 0, 1]
        );
        assert_eq!(restore_estimate(42), 42);
    }
}
