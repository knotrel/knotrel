//! The memory of this node's replicas ([ADR 0041] decision 5). A replica's
//! graph counts under the same budgets as the graphs that the node leads. The
//! copy on disk does not depend on it: without room for the graph, a replica
//! goes on storing and confirming the log.
//!
//! [ADR 0041]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0041-replica-lifecycle-and-placement.md

use std::collections::HashMap;
use std::sync::{Arc, Weak};

use knotrel_cluster::GraphId;
use knotrel_runtime::{Reservation, Runtime, TenantId};
use parking_lot::Mutex;

use super::follower::Hot;
use crate::service::{GraphState, WeakService};

/// A replica's graph in memory; `None` while the replica only stores its log.
pub(crate) type Shared = Arc<Mutex<Option<Hot>>>;

/// Gives a reservation of so many bytes, or `None` if there is no room now.
type Reserve = Box<dyn Fn(u64) -> Option<Reservation> + Send>;

/// Where a replica's graph takes its room.
pub(crate) struct Memory {
    reserve: Reserve,
    /// The fixed amount counted for each graph.
    pub(super) overhead: u64,
}

impl Memory {
    /// The room for `graph` of `tenant` under the budgets of `service`. The
    /// graph of a `bounded` replica is kept only while the node is below its
    /// low watermark, so that it is not evicted again at once.
    pub(super) fn new(
        service: WeakService,
        tenant: TenantId,
        graph: &GraphId,
        bounded: bool,
    ) -> Self {
        let id = crate::graphs::graph_id(graph.as_str());
        let overhead = service
            .upgrade()
            .and_then(|service| service.runtime().residency_config())
            .map_or(0, |config| config.graph_overhead());
        let reserve = move |bytes: u64| {
            let service = service.upgrade()?;
            let runtime = service.runtime();
            let low = !bounded || below_low(runtime, bytes);
            let reserved = low.then(|| runtime.try_reserve(&tenant, id.as_ref(), bytes));
            reserved?.ok()
        };
        Self {
            reserve: Box::new(reserve),
            overhead,
        }
    }

    pub(super) fn reserve(&self, bytes: u64) -> Option<Reservation> {
        (self.reserve)(bytes)
    }

    /// Room from `runtime` for the default graph.
    #[cfg(test)]
    pub(crate) fn for_test(runtime: Runtime<GraphState>) -> Self {
        let tenant = TenantId::local_default();
        let graph = knotrel_runtime::GraphId::generate().unwrap();
        let reserve = move |bytes| runtime.try_reserve(&tenant, Some(&graph), bytes).ok();
        Self {
            reserve: Box::new(reserve),
            overhead: 0,
        }
    }
}

/// `percent` of the global budget, and the bytes in use.
fn mark(runtime: &Runtime<GraphState>, high: bool) -> Option<(u64, u64)> {
    let (usage, config) = (runtime.memory_usage()?, runtime.residency_config()?);
    let marks = config.watermarks();
    let percent = if high { marks.0 } else { marks.1 };
    let at = usage.budgets.global() / 100 * u64::from(percent);
    Some((at, usage.accounted_bytes))
}

fn below_low(runtime: &Runtime<GraphState>, bytes: u64) -> bool {
    mark(runtime, false).is_none_or(|(low, used)| used.saturating_add(bytes) <= low)
}

/// The replicas of `bounded` graphs on this node: what can be evicted.
#[derive(Default)]
pub(crate) struct Evictable(Mutex<HashMap<GraphId, Known>>);

/// A replica's tenant, and its graph while it is followed.
type Known = (TenantId, Weak<Mutex<Option<Hot>>>);

impl std::fmt::Debug for Evictable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.0.lock().keys()).finish()
    }
}

impl Evictable {
    pub(crate) fn add(&self, graph: GraphId, tenant: TenantId, hot: &Shared) {
        let mut replicas = self.0.lock();
        replicas.retain(|_, (_, hot)| hot.strong_count() > 0);
        replicas.insert(graph, (tenant, Arc::downgrade(hot)));
    }

    /// Drops the graphs of replicas while `runtime` is over a mark that calls
    /// for it, those that changed least recently first. Called before any
    /// graph that this node leads is evicted.
    pub(crate) fn evict(&self, runtime: &Runtime<GraphState>) {
        while runtime.eviction_needed() {
            let over = mark(runtime, true).is_some_and(|(high, used)| used > high);
            let budget = runtime.memory_usage().map(|usage| usage.budgets.tenant());
            let helps = |tenant: &TenantId| over || runtime.tenant_accounted_bytes(tenant) > budget;
            let replicas: Vec<_> = {
                let replicas = self.0.lock();
                let some = replicas.iter().filter(|(_, (tenant, _))| helps(tenant));
                some.filter_map(|(graph, (_, hot))| Some((graph.clone(), hot.upgrade()?)))
                    .collect()
            };
            // One at work is passed over: it is not the least recent.
            let changed = |hot: &Shared| Some(hot.try_lock()?.as_ref()?.changed());
            let coldest = replicas
                .iter()
                .filter_map(|(graph, hot)| Some((changed(hot)?, graph, hot)))
                .min_by_key(|(changed, ..)| *changed);
            let Some((_, graph, hot)) = coldest else {
                return;
            };
            let gone = hot.try_lock().and_then(|mut hot| hot.take());
            if let Some(gone) = gone {
                tracing::info!(
                    graph_id = graph.as_str(),
                    freed_bytes = gone.reserved(),
                    "the graph of a replica was evicted; its log is still stored"
                );
            }
        }
    }
}
