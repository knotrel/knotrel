//! Memory budgets in accounted bytes and the ledger that enforces them
//! ([ADR 0020](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0020-memory-budgets-and-whole-graph-residency.md),
//! decisions 1, 2, 5 and 7).
//!
//! # Ledger invariants
//!
//! The ledger keeps, under one mutex:
//!
//! - for each graph with a resident state, its *settled* bytes (the state's
//!   footprint plus the fixed per-graph amount, set after every load and
//!   every write) and the bytes *reserved* on it by work in progress;
//! - for each tenant with a budget, the sum of its graphs' settled and
//!   reserved bytes, and of the reservations made in its name for graphs
//!   that do not exist yet;
//! - the global sum of all of them, and the reserved part of it.
//!
//! Every change of one figure changes the sums that contain it in the same
//! critical section, so the three scopes always agree. A reservation checks
//! the graph, tenant and global budgets and takes its bytes from all three
//! in that same critical section, or from none: two reservations competing
//! for the last bytes of a budget are ordered by the mutex, and the second
//! one sees the first one's bytes. Each operation is O(1) expected (hash
//! maps keyed by graph and tenant).
//!
//! Settling never fails: a graph that grew beyond what was reserved for it
//! is still accounted at its real size, so the sums can exceed a budget. The
//! next reservation in that scope is then refused, and eviction brings the
//! global sum back under the low watermark.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex, MutexGuard};

use crate::id::{GraphId, TenantId};

/// The scope of a budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BudgetScope {
    /// The budget of one graph.
    Graph,
    /// The budget of one tenant, over all its graphs. The default graph is
    /// exempt.
    Tenant,
    /// The budget of the whole process.
    Global,
}

impl std::fmt::Display for BudgetScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Graph => "graph",
            Self::Tenant => "tenant",
            Self::Global => "global",
        })
    }
}

/// Invalid budgets or residency settings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum BudgetError {
    /// A budget of zero bytes, which would refuse every graph.
    ZeroBudget,
    /// A watermark outside 1–100 percent, or a low watermark that is not
    /// below the high one.
    Watermarks,
    /// Zero concurrent loads, which would block every load.
    ZeroLoads,
}

impl std::fmt::Display for BudgetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ZeroBudget => "a memory budget needs at least one byte",
            Self::Watermarks => {
                "watermarks must be 1 to 100 percent, with the low one below the high one"
            }
            Self::ZeroLoads => "at least one concurrent load is needed",
        })
    }
}

impl std::error::Error for BudgetError {}

/// The global, tenant and graph budgets, in accounted bytes.
///
/// Accounted bytes are not RSS (ADR 0020 decision 2): the container or
/// cgroup limit protects the whole process and is set above the global
/// budget. The tenant budget defaults to the global one, and the graph
/// budget to the tenant one. A tenant or graph budget larger than the
/// global budget is allowed; the global budget then binds first.
///
/// # Examples
///
/// ```
/// use knotrel_runtime::MemoryBudgets;
///
/// let budgets = MemoryBudgets::new(8 << 30)?.with_tenant(2 << 30)?;
/// assert_eq!(budgets.global(), 8 << 30);
/// assert_eq!(budgets.tenant(), 2 << 30);
/// assert_eq!(budgets.graph(), 2 << 30); // defaults to the tenant budget
/// assert!(MemoryBudgets::new(0).is_err());
/// # Ok::<(), knotrel_runtime::BudgetError>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryBudgets {
    global: u64,
    tenant: Option<u64>,
    graph: Option<u64>,
}

impl MemoryBudgets {
    /// Budgets with a global budget of `global` bytes.
    ///
    /// # Errors
    ///
    /// [`BudgetError::ZeroBudget`] for zero.
    pub fn new(global: u64) -> Result<Self, BudgetError> {
        nonzero(global)?;
        Ok(Self {
            global,
            tenant: None,
            graph: None,
        })
    }

    /// Sets the budget of every tenant.
    ///
    /// # Errors
    ///
    /// [`BudgetError::ZeroBudget`] for zero.
    pub fn with_tenant(mut self, bytes: u64) -> Result<Self, BudgetError> {
        self.tenant = Some(nonzero(bytes)?);
        Ok(self)
    }

    /// Sets the budget of every graph.
    ///
    /// # Errors
    ///
    /// [`BudgetError::ZeroBudget`] for zero.
    pub fn with_graph(mut self, bytes: u64) -> Result<Self, BudgetError> {
        self.graph = Some(nonzero(bytes)?);
        Ok(self)
    }

    /// The global budget.
    pub fn global(&self) -> u64 {
        self.global
    }

    /// The budget of each tenant.
    pub fn tenant(&self) -> u64 {
        self.tenant.unwrap_or(self.global)
    }

    /// The budget of each graph.
    pub fn graph(&self) -> u64 {
        self.graph.unwrap_or_else(|| self.tenant())
    }

    fn of(&self, scope: BudgetScope) -> u64 {
        match scope {
            BudgetScope::Graph => self.graph(),
            BudgetScope::Tenant => self.tenant(),
            BudgetScope::Global => self.global,
        }
    }
}

fn nonzero(bytes: u64) -> Result<u64, BudgetError> {
    if bytes == 0 {
        Err(BudgetError::ZeroBudget)
    } else {
        Ok(bytes)
    }
}

/// Residency settings of a [`Runtime`](crate::Runtime): the budgets, if
/// any, and how loads and eviction behave.
///
/// Without budgets ([`Self::default`]) nothing is accounted, reserved or
/// evicted and no request is refused for memory (ADR 0020 decision 9);
/// graphs registered unloaded are still loaded on demand, with the bound on
/// concurrent loads.
///
/// The defaults below are the values proposed on
/// [#159](https://github.com/knotrel/knotrel/issues/159); none of them is a
/// measured optimum.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use knotrel_runtime::{MemoryBudgets, ResidencyConfig};
///
/// let config = ResidencyConfig::default()
///     .with_budgets(MemoryBudgets::new(1 << 30)?)
///     .with_cooldown(Duration::from_secs(5))
///     .with_watermarks(95, 85)?;
/// assert_eq!(config.watermarks(), (95, 85));
/// assert_eq!(config.max_concurrent_loads(), ResidencyConfig::DEFAULT_MAX_CONCURRENT_LOADS);
/// # Ok::<(), knotrel_runtime::BudgetError>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResidencyConfig {
    budgets: Option<MemoryBudgets>,
    max_concurrent_loads: usize,
    max_queued_loads: usize,
    cooldown: Duration,
    high_watermark: u8,
    low_watermark: u8,
    graph_overhead: u64,
}

impl ResidencyConfig {
    /// Default number of loads running at once in the process.
    pub const DEFAULT_MAX_CONCURRENT_LOADS: usize = 2;
    /// Default number of loads waiting for room or for a load slot.
    pub const DEFAULT_MAX_QUEUED_LOADS: usize = 64;
    /// Default time after a load during which a graph is not evicted,
    /// except as a last resort.
    pub const DEFAULT_COOLDOWN: Duration = Duration::from_secs(30);
    /// Default high watermark, in percent of the global budget.
    pub const DEFAULT_HIGH_WATERMARK: u8 = 90;
    /// Default low watermark, in percent of the global budget.
    pub const DEFAULT_LOW_WATERMARK: u8 = 80;
    /// Default fixed amount accounted per resident graph for what the
    /// runtime keeps outside the state: registry entry, record (at most a
    /// few KiB of metadata) and admission lanes.
    pub const DEFAULT_GRAPH_OVERHEAD: u64 = 64 * 1024;

    /// Sets the budgets: residency is on.
    pub fn with_budgets(mut self, budgets: MemoryBudgets) -> Self {
        self.budgets = Some(budgets);
        self
    }

    /// Sets how many loads run at once.
    ///
    /// # Errors
    ///
    /// [`BudgetError::ZeroLoads`] for zero.
    pub fn with_max_concurrent_loads(mut self, loads: usize) -> Result<Self, BudgetError> {
        if loads == 0 {
            return Err(BudgetError::ZeroLoads);
        }
        self.max_concurrent_loads = loads;
        Ok(self)
    }

    /// Sets how many loads may wait; a further one is refused as busy.
    pub fn with_max_queued_loads(mut self, loads: usize) -> Self {
        self.max_queued_loads = loads;
        self
    }

    /// Sets the cooldown after a load.
    pub fn with_cooldown(mut self, cooldown: Duration) -> Self {
        self.cooldown = cooldown;
        self
    }

    /// Sets the high and low watermarks, in percent of the global budget.
    ///
    /// # Errors
    ///
    /// [`BudgetError::Watermarks`] unless `1 <= low < high <= 100`.
    pub fn with_watermarks(mut self, high: u8, low: u8) -> Result<Self, BudgetError> {
        if low == 0 || low >= high || high > 100 {
            return Err(BudgetError::Watermarks);
        }
        self.high_watermark = high;
        self.low_watermark = low;
        Ok(self)
    }

    /// Sets the fixed amount accounted per resident graph. An embedder adds
    /// to it what it keeps per graph outside the state's
    /// [`Footprint`](crate::Footprint) and can bound in advance. Structures
    /// whose size varies, such as the deduplication and idempotency
    /// windows, are better reported by the footprint
    /// ([`DedupWindow::allocated_bytes`](crate::DedupWindow::allocated_bytes)),
    /// so they count what they hold.
    pub fn with_graph_overhead(mut self, bytes: u64) -> Self {
        self.graph_overhead = bytes;
        self
    }

    /// The budgets, if residency is on.
    pub fn budgets(&self) -> Option<MemoryBudgets> {
        self.budgets
    }

    /// Loads running at once.
    pub fn max_concurrent_loads(&self) -> usize {
        self.max_concurrent_loads
    }

    /// Loads that may wait.
    pub fn max_queued_loads(&self) -> usize {
        self.max_queued_loads
    }

    /// The cooldown after a load.
    pub fn cooldown(&self) -> Duration {
        self.cooldown
    }

    /// The `(high, low)` watermarks in percent of the global budget.
    pub fn watermarks(&self) -> (u8, u8) {
        (self.high_watermark, self.low_watermark)
    }

    /// The fixed amount accounted per resident graph.
    pub fn graph_overhead(&self) -> u64 {
        self.graph_overhead
    }
}

impl Default for ResidencyConfig {
    /// No budgets (residency off) and the default load and eviction
    /// settings.
    fn default() -> Self {
        Self {
            budgets: None,
            max_concurrent_loads: Self::DEFAULT_MAX_CONCURRENT_LOADS,
            max_queued_loads: Self::DEFAULT_MAX_QUEUED_LOADS,
            cooldown: Self::DEFAULT_COOLDOWN,
            high_watermark: Self::DEFAULT_HIGH_WATERMARK,
            low_watermark: Self::DEFAULT_LOW_WATERMARK,
            graph_overhead: Self::DEFAULT_GRAPH_OVERHEAD,
        }
    }
}

/// Accounted memory of the process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryUsage {
    /// The budgets.
    pub budgets: MemoryBudgets,
    /// Accounted bytes: settled bytes of resident graphs plus reservations.
    pub accounted_bytes: u64,
    /// The reserved part of [`Self::accounted_bytes`].
    pub reserved_bytes: u64,
}

/// A reservation was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Refusal {
    /// The first scope, in the order graph, tenant, global, without room.
    pub(crate) scope: BudgetScope,
    /// Whether the bytes alone exceed that scope's budget, so waiting or
    /// evicting cannot help.
    pub(crate) alone: bool,
}

#[derive(Default)]
struct Use {
    settled: u64,
    reserved: u64,
}

impl Use {
    fn total(&self) -> u64 {
        self.settled.saturating_add(self.reserved)
    }

    fn is_empty(&self) -> bool {
        self.settled == 0 && self.reserved == 0
    }
}

#[derive(Default)]
pub(crate) struct LedgerState {
    global: Use,
    tenants: HashMap<TenantId, Use>,
    graphs: HashMap<GraphId, Use>,
    /// Waiting loads, first come first served, by ticket.
    queue: VecDeque<u64>,
    next_ticket: u64,
    loads_running: usize,
    /// Incremented under the lock by every notification, so a waiter that
    /// released the lock in between can tell that something changed.
    changes: u64,
}

impl LedgerState {
    fn add(&mut self, tenant: Option<&TenantId>, graph: Option<&GraphId>, f: impl Fn(&mut Use)) {
        f(&mut self.global);
        if let Some(tenant) = tenant {
            f(self.tenants.entry(tenant.clone()).or_default());
        }
        if let Some(graph) = graph {
            f(self.graphs.entry(graph.clone()).or_default());
        }
    }

    fn prune(&mut self, tenant: Option<&TenantId>, graph: Option<&GraphId>) {
        if let Some(tenant) = tenant
            && self.tenants.get(tenant).is_some_and(Use::is_empty)
        {
            self.tenants.remove(tenant);
        }
        if let Some(graph) = graph
            && self.graphs.get(graph).is_some_and(Use::is_empty)
        {
            self.graphs.remove(graph);
        }
    }

    pub(crate) fn tenant_total(&self, tenant: &TenantId) -> u64 {
        self.tenants.get(tenant).map_or(0, Use::total)
    }

    pub(crate) fn tenant_reserved(&self, tenant: &TenantId) -> u64 {
        self.tenants.get(tenant).map_or(0, |used| used.reserved)
    }

    pub(crate) fn global_total(&self) -> u64 {
        self.global.total()
    }

    pub(crate) fn global_reserved(&self) -> u64 {
        self.global.reserved
    }

    /// The number of notifications so far.
    pub(crate) fn changes(&self) -> u64 {
        self.changes
    }

    pub(crate) fn graph_settled(&self, graph: &GraphId) -> u64 {
        self.graphs.get(graph).map_or(0, |used| used.settled)
    }
}

/// Where the bytes of a reservation or a settlement are counted: the graph
/// (if it exists) and the tenant (unless exempt, as the default graph is).
#[derive(Clone, Debug)]
pub(crate) struct Account {
    pub(crate) tenant: Option<TenantId>,
    pub(crate) graph: Option<GraphId>,
}

/// The process's memory ledger; see the module documentation.
pub(crate) struct Ledger {
    pub(crate) config: ResidencyConfig,
    state: Mutex<LedgerState>,
    /// Notified whenever bytes or load slots are given back.
    changed: Condvar,
}

impl Ledger {
    pub(crate) fn new(config: ResidencyConfig) -> Self {
        Self {
            config,
            state: Mutex::new(LedgerState::default()),
            changed: Condvar::new(),
        }
    }

    pub(crate) fn budgets(&self) -> Option<MemoryBudgets> {
        self.config.budgets
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, LedgerState> {
        self.state.lock()
    }

    /// Whether `bytes` alone exceed a budget that applies to `account`.
    pub(crate) fn too_large(&self, account: &Account, bytes: u64) -> Option<BudgetScope> {
        let budgets = self.budgets()?;
        [
            (BudgetScope::Graph, true),
            (BudgetScope::Tenant, account.tenant.is_some()),
            (BudgetScope::Global, true),
        ]
        .into_iter()
        .find(|&(scope, applies)| applies && bytes > budgets.of(scope))
        .map(|(scope, _)| scope)
    }

    /// Checks the three budgets and reserves `bytes` from all of them, or
    /// from none. Ledger lock held by the caller.
    pub(crate) fn try_reserve_locked(
        self: &Arc<Self>,
        state: &mut LedgerState,
        account: &Account,
        bytes: u64,
    ) -> Result<Reservation, Refusal> {
        if let Some(budgets) = self.budgets() {
            let checks = [
                (
                    BudgetScope::Graph,
                    Some(
                        account
                            .graph
                            .as_ref()
                            .map_or(0, |graph| state.graphs.get(graph).map_or(0, Use::total)),
                    ),
                ),
                (
                    BudgetScope::Tenant,
                    account
                        .tenant
                        .as_ref()
                        .map(|tenant| state.tenant_total(tenant)),
                ),
                (BudgetScope::Global, Some(state.global.total())),
            ];
            for (scope, used) in checks {
                let Some(used) = used else { continue };
                let budget = budgets.of(scope);
                if used.saturating_add(bytes) > budget {
                    return Err(Refusal {
                        scope,
                        alone: bytes > budget,
                    });
                }
            }
            state.add(account.tenant.as_ref(), account.graph.as_ref(), |used| {
                used.reserved += bytes;
            });
        }
        Ok(Reservation {
            ledger: Arc::clone(self),
            account: account.clone(),
            bytes: if self.budgets().is_some() { bytes } else { 0 },
        })
    }

    /// [`Self::try_reserve_locked`] taking the lock itself.
    pub(crate) fn try_reserve(
        self: &Arc<Self>,
        account: &Account,
        bytes: u64,
    ) -> Result<Reservation, Refusal> {
        let mut state = self.state.lock();
        self.try_reserve_locked(&mut state, account, bytes)
    }

    /// Sets a graph's settled bytes; adjusts its tenant and the global sum
    /// by the difference. Never fails.
    pub(crate) fn settle(&self, account: &Account, bytes: u64) {
        if self.budgets().is_none() {
            return;
        }
        let Some(graph) = account.graph.as_ref() else {
            return;
        };
        let mut state = self.state.lock();
        let previous = state.graph_settled(graph);
        if bytes >= previous {
            let delta = bytes - previous;
            state.add(account.tenant.as_ref(), Some(graph), |used| {
                used.settled += delta;
            });
        } else {
            let delta = previous - bytes;
            state.add(account.tenant.as_ref(), Some(graph), |used| {
                used.settled = used.settled.saturating_sub(delta);
            });
        }
        state.prune(account.tenant.as_ref(), Some(graph));
        if bytes < previous {
            state.changes += 1;
            drop(state);
            self.changed.notify_all();
        }
    }

    /// Accounted bytes of a graph: settled plus reserved.
    pub(crate) fn graph_total(&self, graph: &GraphId) -> u64 {
        self.state.lock().graphs.get(graph).map_or(0, Use::total)
    }

    /// The process's usage, if residency is on.
    pub(crate) fn usage(&self) -> Option<MemoryUsage> {
        let budgets = self.budgets()?;
        let state = self.state.lock();
        Some(MemoryUsage {
            budgets,
            accounted_bytes: state.global.total(),
            reserved_bytes: state.global.reserved,
        })
    }

    /// The first of the account's budgets whose accounted bytes exceed it
    /// (graph, tenant, global), if any: growth beyond a reservation, settled
    /// after a batch, can leave a budget exceeded (ADR 0023, decision 4).
    pub(crate) fn exceeded(&self, account: &Account) -> Option<BudgetScope> {
        let budgets = self.budgets()?;
        let state = self.state.lock();
        let graph = account
            .graph
            .as_ref()
            .and_then(|graph| state.graphs.get(graph))
            .map_or(0, Use::total);
        if graph > budgets.graph() {
            return Some(BudgetScope::Graph);
        }
        if let Some(tenant) = account.tenant.as_ref()
            && state.tenant_total(tenant) > budgets.tenant()
        {
            return Some(BudgetScope::Tenant);
        }
        (state.global.total() > budgets.global()).then_some(BudgetScope::Global)
    }

    /// Tenants whose accounted bytes exceed their budget, each with its
    /// bytes above the low watermark of that budget.
    pub(crate) fn tenants_over_budget(&self) -> Vec<(TenantId, u64)> {
        let Some(budgets) = self.budgets() else {
            return Vec::new();
        };
        let low = budgets.tenant() / 100 * u64::from(self.config.watermarks().1);
        let state = self.state.lock();
        state
            .tenants
            .iter()
            .filter(|(_, used)| used.total() > budgets.tenant())
            .map(|(tenant, used)| (tenant.clone(), used.total() - low))
            .collect()
    }

    /// Accounted bytes above the high watermark, measured down to the low
    /// watermark; zero below the high watermark.
    pub(crate) fn excess(&self) -> u64 {
        let Some(budgets) = self.budgets() else {
            return 0;
        };
        let (high, low) = self.config.watermarks();
        let mark = |percent: u8| budgets.global() / 100 * u64::from(percent);
        let used = self.state.lock().global.total();
        if used > mark(high) {
            used - mark(low)
        } else {
            0
        }
    }

    /// Wakes every waiter (bytes, a load slot or a pin were given back).
    pub(crate) fn notify(&self) {
        self.state.lock().changes += 1;
        self.changed.notify_all();
    }

    /// Waits for a change until `deadline`; returns false on timeout.
    pub(crate) fn wait_until(
        &self,
        state: &mut MutexGuard<'_, LedgerState>,
        deadline: Instant,
    ) -> bool {
        !self.changed.wait_until(state, deadline).timed_out()
    }

    /// Joins the load queue; `None` if it is full.
    pub(crate) fn enqueue(self: &Arc<Self>) -> Option<Ticket> {
        let mut state = self.state.lock();
        if state.queue.len() >= self.config.max_queued_loads {
            return None;
        }
        let id = state.next_ticket;
        state.next_ticket += 1;
        state.queue.push_back(id);
        Some(Ticket {
            ledger: Arc::clone(self),
            id,
        })
    }
}

/// A place in the load queue; leaving the queue (dropped) wakes the next
/// waiter.
pub(crate) struct Ticket {
    ledger: Arc<Ledger>,
    pub(crate) id: u64,
}

impl Ticket {
    /// Whether this ticket is first in the queue and a load slot is free.
    pub(crate) fn may_start(&self, state: &LedgerState) -> bool {
        state.queue.front() == Some(&self.id)
            && state.loads_running < self.ledger.config.max_concurrent_loads
    }

    /// Leaves the queue and takes a load slot. Ledger lock held.
    pub(crate) fn start(self, state: &mut LedgerState) -> LoadSlot {
        state.queue.retain(|&id| id != self.id);
        state.loads_running += 1;
        let ledger = Arc::clone(&self.ledger);
        // The ticket is gone from the queue: its drop has nothing to do.
        std::mem::forget(self);
        LoadSlot { ledger }
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let mut state = self.ledger.state.lock();
        state.queue.retain(|&id| id != self.id);
        drop(state);
        self.ledger.notify();
    }
}

/// A running load's slot; given back when dropped.
pub(crate) struct LoadSlot {
    ledger: Arc<Ledger>,
}

impl Drop for LoadSlot {
    fn drop(&mut self) {
        let mut state = self.ledger.state.lock();
        state.loads_running -= 1;
        drop(state);
        self.ledger.notify();
    }
}

/// Bytes reserved from the graph, tenant and global budgets for work in
/// progress: a load, an import, a restore, a creation or a growing batch
/// (ADR 0020 decision 5).
///
/// Obtained from [`Runtime::try_reserve`](crate::Runtime::try_reserve) or
/// taken internally by loads and reserving writes. The bytes are given back
/// to all three budgets when the reservation is dropped; reservations made
/// while residency is off hold nothing.
#[must_use = "a reservation gives its bytes back when dropped"]
pub struct Reservation {
    ledger: Arc<Ledger>,
    account: Account,
    bytes: u64,
}

impl Reservation {
    /// The reserved bytes (zero while residency is off).
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Makes the reservation at least `bytes`, checking the three budgets for
    /// what is added. For work whose size is learned as it goes.
    ///
    /// # Errors
    ///
    /// As [`Runtime::try_reserve`](crate::Runtime::try_reserve) for the bytes
    /// added; the reservation stays as it was.
    pub fn grow_to(&mut self, bytes: u64) -> Result<(), crate::MemoryError> {
        let added = bytes.saturating_sub(self.bytes);
        if added > 0 {
            let more = self.ledger.try_reserve(&self.account, added);
            let mut more = more.map_err(crate::residency::memory_error)?;
            // One reservation gives both parts back.
            self.bytes += std::mem::take(&mut more.bytes);
        }
        Ok(())
    }

    /// Makes the reservation exactly `bytes`, without a check: for memory
    /// that is in use already, as a graph's real size is settled after a
    /// batch. Without budgets it holds nothing.
    pub fn settle(&mut self, bytes: u64) {
        if self.ledger.budgets().is_none() || bytes == self.bytes {
            return;
        }
        let (previous, account) = (std::mem::replace(&mut self.bytes, bytes), &self.account);
        let mut state = self.ledger.state.lock();
        state.add(account.tenant.as_ref(), account.graph.as_ref(), |used| {
            used.reserved = used.reserved.saturating_sub(previous).saturating_add(bytes);
        });
        drop(state);
        if bytes < previous {
            self.ledger.notify();
        }
    }
}

impl std::fmt::Debug for Reservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reservation")
            .field("bytes", &self.bytes)
            .field("graph", &self.account.graph)
            .field("tenant", &self.account.tenant)
            .finish()
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.bytes == 0 {
            return;
        }
        let bytes = self.bytes;
        let mut state = self.ledger.state.lock();
        state.add(
            self.account.tenant.as_ref(),
            self.account.graph.as_ref(),
            |used| used.reserved = used.reserved.saturating_sub(bytes),
        );
        state.prune(self.account.tenant.as_ref(), self.account.graph.as_ref());
        drop(state);
        self.ledger.notify();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ledger(global: u64, tenant: u64, graph: u64) -> Arc<Ledger> {
        let budgets = MemoryBudgets::new(global)
            .unwrap()
            .with_tenant(tenant)
            .unwrap()
            .with_graph(graph)
            .unwrap();
        Arc::new(Ledger::new(
            ResidencyConfig::default().with_budgets(budgets),
        ))
    }

    fn account(tenant: &str, graph: &str) -> Account {
        Account {
            tenant: Some(TenantId::new(tenant).unwrap()),
            graph: Some(GraphId::parse(graph).unwrap()),
        }
    }

    const G1: &str = "g_00000000-0000-4000-8000-000000000001";
    const G2: &str = "g_00000000-0000-4000-8000-000000000002";

    #[test]
    fn a_reservation_takes_from_all_scopes_or_none() {
        let ledger = ledger(100, 60, 40);
        let a = account("a", G1);
        let first = ledger.try_reserve(&a, 30).unwrap();
        // Graph budget 40: 30 + 20 does not fit; nothing is taken.
        assert_eq!(
            ledger.try_reserve(&a, 20).unwrap_err(),
            Refusal {
                scope: BudgetScope::Graph,
                alone: false
            }
        );
        assert_eq!(ledger.usage().unwrap().accounted_bytes, 30);
        // Another graph of the same tenant: tenant budget 60.
        let b = account("a", G2);
        assert_eq!(
            ledger.try_reserve(&b, 35).unwrap_err(),
            Refusal {
                scope: BudgetScope::Tenant,
                alone: false
            }
        );
        let second = ledger.try_reserve(&b, 30).unwrap();
        assert_eq!(ledger.usage().unwrap().reserved_bytes, 60);
        drop((first, second));
        let usage = ledger.usage().unwrap();
        assert_eq!((usage.accounted_bytes, usage.reserved_bytes), (0, 0));
        assert!(ledger.lock().tenants.is_empty() && ledger.lock().graphs.is_empty());
    }

    #[test]
    fn bytes_larger_than_a_budget_alone_are_marked() {
        let ledger = ledger(100, 60, 40);
        assert_eq!(
            ledger.try_reserve(&account("a", G1), 41).unwrap_err(),
            Refusal {
                scope: BudgetScope::Graph,
                alone: true
            }
        );
        assert_eq!(
            ledger.too_large(&account("a", G1), 41),
            Some(BudgetScope::Graph)
        );
        let exempt = Account {
            tenant: None,
            graph: Some(GraphId::default_graph()),
        };
        assert_eq!(ledger.too_large(&exempt, 41), Some(BudgetScope::Graph));
        assert_eq!(ledger.too_large(&exempt, 40), None);
    }

    #[test]
    fn settling_moves_by_the_difference_and_never_fails() {
        let ledger = ledger(100, 100, 100);
        let a = account("a", G1);
        ledger.settle(&a, 70);
        ledger.settle(&a, 120); // above every budget: still accounted
        assert_eq!(ledger.usage().unwrap().accounted_bytes, 120);
        assert_eq!(ledger.graph_total(a.graph.as_ref().unwrap()), 120);
        assert!(ledger.try_reserve(&account("b", G2), 1).is_err());
        ledger.settle(&a, 10);
        assert_eq!(ledger.usage().unwrap().accounted_bytes, 10);
        ledger.settle(&a, 0);
        assert!(ledger.lock().graphs.is_empty());
    }

    #[test]
    fn a_reservation_follows_the_size_of_its_work() {
        let ledger = ledger(100, 100, 60);
        let mut held = ledger.try_reserve(&account("a", G1), 10).unwrap();
        held.grow_to(50).unwrap();
        held.grow_to(20).unwrap();
        assert_eq!((held.bytes(), ledger.lock().global_total()), (50, 50));
        assert!(held.grow_to(61).is_err());
        assert_eq!((held.bytes(), ledger.lock().global_total()), (50, 50));
        // What is in use counts, over a budget too.
        held.settle(70);
        assert_eq!((held.bytes(), ledger.lock().global_total()), (70, 70));
        held.settle(5);
        assert_eq!(ledger.lock().global_total(), 5);
        drop(held);
        assert_eq!(ledger.lock().global_total(), 0);

        let free = Arc::new(Ledger::new(ResidencyConfig::default()));
        let mut held = free.try_reserve(&account("a", G1), 10).unwrap();
        held.grow_to(1 << 40).unwrap();
        held.settle(7);
        assert_eq!((held.bytes(), free.lock().global_total()), (0, 0));
    }

    #[test]
    fn excess_is_measured_from_the_high_to_the_low_watermark() {
        let ledger = ledger(1000, 1000, 1000);
        let a = account("a", G1);
        ledger.settle(&a, 900);
        assert_eq!(ledger.excess(), 0);
        ledger.settle(&a, 950);
        assert_eq!(ledger.excess(), 150);
    }

    #[test]
    fn without_budgets_nothing_is_counted() {
        let ledger = Arc::new(Ledger::new(ResidencyConfig::default()));
        let reservation = ledger.try_reserve(&account("a", G1), u64::MAX).unwrap();
        assert_eq!(reservation.bytes(), 0);
        ledger.settle(&account("a", G1), 5);
        assert!(ledger.usage().is_none());
        assert_eq!(ledger.excess(), 0);
        assert_eq!(ledger.too_large(&account("a", G1), u64::MAX), None);
    }

    #[test]
    fn the_queue_is_bounded_and_first_come_first_served() {
        let config = ResidencyConfig::default()
            .with_max_concurrent_loads(1)
            .unwrap()
            .with_max_queued_loads(2);
        let ledger = Arc::new(Ledger::new(config));
        let first = ledger.enqueue().unwrap();
        let second = ledger.enqueue().unwrap();
        assert!(ledger.enqueue().is_none());
        {
            let state = ledger.lock();
            assert!(first.may_start(&state));
            assert!(!second.may_start(&state));
        }
        let slot = {
            let mut state = ledger.lock();
            first.start(&mut state)
        };
        // Second is first in the queue now, but the only slot is taken.
        assert!(!second.may_start(&ledger.lock()));
        drop(slot);
        assert!(second.may_start(&ledger.lock()));
        drop(second);
        assert!(ledger.lock().queue.is_empty());
    }

    #[test]
    fn settings_and_reservations_are_readable() {
        let budgets = MemoryBudgets::new(10).unwrap();
        let config = ResidencyConfig::default().with_budgets(budgets);
        assert_eq!(config.budgets(), Some(budgets));
        assert_eq!(
            config.max_concurrent_loads(),
            ResidencyConfig::DEFAULT_MAX_CONCURRENT_LOADS
        );
        assert_eq!(
            config.max_queued_loads(),
            ResidencyConfig::DEFAULT_MAX_QUEUED_LOADS
        );
        assert_eq!(config.cooldown(), ResidencyConfig::DEFAULT_COOLDOWN);
        assert_eq!(
            config.graph_overhead(),
            ResidencyConfig::DEFAULT_GRAPH_OVERHEAD
        );
        let ledger = Arc::new(Ledger::new(config));
        let reservation = ledger.try_reserve(&account("a", G1), 4).unwrap();
        let debug = format!("{reservation:?}");
        assert!(debug.contains("bytes: 4") && debug.contains("tenant"));
        {
            let state = ledger.lock();
            assert_eq!((state.global_total(), state.global_reserved()), (4, 4));
            assert_eq!(state.tenant_reserved(&TenantId::new("a").unwrap()), 4);
        }
        // Settling needs a graph; a creation's account has none.
        let creation = Account {
            tenant: Some(TenantId::new("a").unwrap()),
            graph: None,
        };
        ledger.settle(&creation, 99);
        assert_eq!(ledger.usage().unwrap().accounted_bytes, 4);
    }

    #[test]
    fn invalid_settings_are_refused() {
        assert_eq!(
            MemoryBudgets::new(1).unwrap().with_tenant(0),
            Err(BudgetError::ZeroBudget)
        );
        assert_eq!(
            MemoryBudgets::new(1).unwrap().with_graph(0),
            Err(BudgetError::ZeroBudget)
        );
        let config = ResidencyConfig::default();
        assert_eq!(config.with_watermarks(80, 80), Err(BudgetError::Watermarks));
        assert_eq!(
            config.with_watermarks(101, 80),
            Err(BudgetError::Watermarks)
        );
        assert_eq!(config.with_watermarks(80, 0), Err(BudgetError::Watermarks));
        assert_eq!(
            config.with_max_concurrent_loads(0),
            Err(BudgetError::ZeroLoads)
        );
        for error in [
            BudgetError::ZeroBudget,
            BudgetError::Watermarks,
            BudgetError::ZeroLoads,
        ] {
            assert!(!error.to_string().is_empty());
        }
    }
}
