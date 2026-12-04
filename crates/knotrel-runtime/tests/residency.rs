//! Memory budgets and whole-graph residency (ADR 0020): pressure, concurrent
//! reservations, simultaneous imports, loads and load failures, deletion
//! races, workers that outlive their request, and failed unload
//! preparations. The loader is a mock until the v1.4 storage integration.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use knotrel_runtime::{
    AdmissionLimits, BudgetScope, Footprint, GraphHandle, GraphId, GraphKey, GraphLoader,
    GraphRecord, Growth, Lane, LoadError, MemoryBudgets, MemoryError, Residency, ResidencyConfig,
    ResidencyError, ResidencyState, Runtime, RuntimeConfig, TenantId, TenantQuotas, WriteError,
};

/// A graph state whose footprint is set by the test.
#[derive(Debug)]
struct State {
    bytes: u64,
    revision: u64,
    /// Stands for an external graph's feeder session.
    session: Option<u32>,
}

impl State {
    fn of(bytes: u64) -> Self {
        Self {
            bytes,
            revision: 0,
            session: None,
        }
    }
}

impl Footprint for State {
    fn accounted_bytes(&self) -> u64 {
        self.bytes
    }
}

/// A gate a test opens to let a blocked loader call continue.
#[derive(Default)]
struct Gate {
    open: Mutex<bool>,
    entered: Mutex<bool>,
    changed: Condvar,
}

impl Gate {
    fn pass(&self) {
        *self.entered.lock() = true;
        self.changed.notify_all();
        let mut open = self.open.lock();
        while !*open {
            self.changed.wait(&mut open);
        }
    }

    fn wait_entered(&self) {
        let mut entered = self.entered.lock();
        while !*entered {
            self.changed
                .wait_for(&mut entered, Duration::from_millis(10));
        }
    }

    fn open(&self) {
        *self.open.lock() = true;
        self.changed.notify_all();
    }
}

/// Loads states of a configured size; can fail or block on demand.
#[derive(Default)]
struct MockLoader {
    sizes: Mutex<HashMap<GraphId, u64>>,
    loads: AtomicUsize,
    fail_load: AtomicBool,
    fail_prepare: AtomicBool,
    prepared: AtomicUsize,
    load_gate: Mutex<Option<Arc<Gate>>>,
    prepare_gate: Mutex<Option<Arc<Gate>>>,
}

impl MockLoader {
    fn size(&self, id: &GraphId, bytes: u64) {
        self.sizes.lock().insert(id.clone(), bytes);
    }

    fn gate_loads(&self) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        *self.load_gate.lock() = Some(Arc::clone(&gate));
        gate
    }

    fn gate_prepares(&self) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        *self.prepare_gate.lock() = Some(Arc::clone(&gate));
        gate
    }
}

impl GraphLoader<State> for MockLoader {
    fn load_estimate(&self, graph: &GraphKey) -> Result<u64, LoadError> {
        self.sizes
            .lock()
            .get(&graph.id)
            .copied()
            .ok_or_else(|| LoadError::new("no such graph on disk"))
    }

    fn load(&self, graph: &GraphKey) -> Result<State, LoadError> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        let gate = self.load_gate.lock().clone();
        if let Some(gate) = gate {
            gate.pass();
        }
        if self.fail_load.load(Ordering::SeqCst) {
            return Err(LoadError::new("checkpoint corrupt"));
        }
        Ok(State::of(self.load_estimate(graph)?))
    }

    fn prepare_unload(&self, _graph: &GraphKey, _state: &State) -> Result<(), LoadError> {
        let gate = self.prepare_gate.lock().clone();
        if let Some(gate) = gate {
            gate.pass();
        }
        if self.fail_prepare.load(Ordering::SeqCst) {
            return Err(LoadError::new("snapshot publication failed: disk full"));
        }
        self.prepared.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(future)
}

fn limits() -> AdmissionLimits {
    AdmissionLimits::new(16, 2, 1).unwrap()
}

fn tenant(name: &str) -> TenantId {
    TenantId::new(name).unwrap()
}

fn record() -> GraphRecord {
    GraphRecord::new(0)
}

/// Global budget `global`, no overhead, no cooldown, watermarks 90/50.
fn config(global: u64) -> ResidencyConfig {
    ResidencyConfig::default()
        .with_budgets(MemoryBudgets::new(global).unwrap())
        .with_graph_overhead(0)
        .with_cooldown(Duration::ZERO)
        .with_watermarks(90, 50)
        .unwrap()
}

fn runtime(config: ResidencyConfig, loader: &Arc<MockLoader>) -> Runtime<State> {
    let loader: Arc<dyn GraphLoader<State>> = loader.clone();
    Runtime::with_residency(RuntimeConfig::default(), config, Some(loader))
}

/// Registers an unloaded bounded graph of `bytes` on disk.
fn unloaded(
    runtime: &Runtime<State>,
    loader: &MockLoader,
    owner: &TenantId,
    bytes: u64,
) -> GraphId {
    let id = GraphId::generate().unwrap();
    loader.size(&id, bytes);
    runtime
        .register_unloaded(owner, id.clone(), limits(), record())
        .unwrap();
    id
}

/// Runs one job that makes the graph resident and reads its bytes.
fn touch(runtime: &Runtime<State>, owner: &TenantId, id: &GraphId) -> Result<u64, ResidencyError> {
    touch_until(runtime, owner, id, Instant::now() + Duration::from_secs(5))
}

fn touch_until(
    runtime: &Runtime<State>,
    owner: &TenantId,
    id: &GraphId,
    deadline: Instant,
) -> Result<u64, ResidencyError> {
    let handle = runtime.get(owner, id).unwrap();
    let job = block_on(handle.admit(Lane::Shared).unwrap().start());
    job.ensure_resident(deadline)?;
    Ok(job.read(&(), |state| state.bytes).unwrap())
}

fn accounted(runtime: &Runtime<State>) -> u64 {
    runtime.memory_usage().unwrap().accounted_bytes
}

fn state_of(runtime: &Runtime<State>, owner: &TenantId, id: &GraphId) -> ResidencyState {
    runtime.get(owner, id).unwrap().residency_state()
}

#[test]
fn two_reservations_competing_for_the_last_global_bytes_never_both_succeed() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let resident = runtime
        .create(&tenant("a"), limits(), State::of(40))
        .unwrap();
    assert_eq!(accounted(&runtime), 40);
    for _ in 0..200 {
        let barrier = Arc::new(Barrier::new(2));
        let racers: Vec<_> = ["a", "b"]
            .into_iter()
            .map(|name| {
                let runtime = runtime.clone();
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    barrier.wait();
                    runtime.try_reserve(&tenant(name), None, 60)
                })
            })
            .collect();
        let results: Vec<_> = racers
            .into_iter()
            .map(|racer| racer.join().unwrap())
            .collect();
        let winners = results.iter().filter(|result| result.is_ok()).count();
        assert_eq!(winners, 1, "{results:?}");
        assert!(
            results
                .iter()
                .any(|result| matches!(result, Err(MemoryError::Busy)))
        );
        assert_eq!(accounted(&runtime), 100);
        drop(results);
        assert_eq!(accounted(&runtime), 40);
    }
    drop(resident);
}

#[test]
fn simultaneous_imports_reserve_their_peak_before_any_change() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let a = runtime
        .create(&tenant("a"), limits(), State::of(10))
        .unwrap();
    let b = runtime
        .create(&tenant("b"), limits(), State::of(10))
        .unwrap();
    let first = runtime.try_reserve(&tenant("a"), Some(a.id()), 70).unwrap();
    assert_eq!(first.bytes(), 70);
    assert_eq!(
        runtime
            .try_reserve(&tenant("b"), Some(b.id()), 70)
            .unwrap_err(),
        MemoryError::Busy
    );
    // A creation larger than a budget alone is too large, not busy (the
    // graph budget defaults to the global one and is checked first).
    assert_eq!(
        runtime.try_reserve(&tenant("b"), None, 101).unwrap_err(),
        MemoryError::TooLarge(BudgetScope::Graph)
    );
    drop(first);
    assert!(runtime.try_reserve(&tenant("b"), Some(b.id()), 70).is_ok());
    assert_eq!(accounted(&runtime), 20);
}

#[test]
fn a_write_reserves_its_growth_and_a_refusal_changes_nothing() {
    let loader = Arc::new(MockLoader::default());
    let budgets = MemoryBudgets::new(1000).unwrap().with_graph(100).unwrap();
    let runtime = runtime(config(1000).with_budgets(budgets), &loader);
    let owner = tenant("a");
    let graph = runtime.create(&owner, limits(), State::of(50)).unwrap();
    let job = block_on(graph.admit(Lane::Shared).unwrap().start());

    // Fits: applied, then settled at the new footprint.
    let grow = |state: &mut State| {
        state.bytes += 30;
        state.revision += 1;
    };
    job.write_reserving(&(), |_| Growth::at_most(30), grow)
        .unwrap();
    assert_eq!(graph.accounted_bytes(), Some(80));

    // The graph budget has no room for the bound: refused, nothing applied.
    let refused = job.write_reserving(&(), |_| Growth::at_most(30), grow);
    assert_eq!(
        refused,
        Err(WriteError::Memory(MemoryError::BudgetExceeded(
            BudgetScope::Graph
        )))
    );
    assert_eq!(
        graph
            .read_now(|state| (state.bytes, state.revision))
            .unwrap(),
        (80, 1)
    );
    assert_eq!(graph.accounted_bytes(), Some(80));

    // A batch that cannot grow the graph reserves nothing.
    job.write_reserving(&(), |_| Growth::at_most(0), |state| state.bytes -= 20)
        .unwrap();
    assert_eq!(graph.accounted_bytes(), Some(60));

    // Only the global budget is full: busy.
    let other = runtime
        .create(&tenant("b"), limits(), State::of(930))
        .unwrap();
    assert_eq!(
        job.write_reserving(&(), |_| Growth::at_most(20), grow),
        Err(WriteError::Memory(MemoryError::Busy))
    );
    // Reads are still served.
    assert_eq!(job.read(&(), |state| state.revision).unwrap(), 1);
    drop(other);
}

#[test]
fn a_tenant_budget_refuses_a_write_as_budget_exceeded() {
    let loader = Arc::new(MockLoader::default());
    let budgets = MemoryBudgets::new(1000).unwrap().with_tenant(100).unwrap();
    let runtime = runtime(config(1000).with_budgets(budgets), &loader);
    let owner = tenant("a");
    let first = runtime.create(&owner, limits(), State::of(60)).unwrap();
    let second = runtime.create(&owner, limits(), State::of(30)).unwrap();
    assert_eq!(runtime.tenant_accounted_bytes(&owner), Some(90));
    let job = block_on(second.admit(Lane::Shared).unwrap().start());
    assert_eq!(
        job.write_reserving(&(), |_| Growth::at_most(20), |state| state.bytes += 20),
        Err(WriteError::Memory(MemoryError::BudgetExceeded(
            BudgetScope::Tenant
        )))
    );
    // The default graph is exempt from tenant budgets.
    let default = runtime.create_default(limits(), State::of(500)).unwrap();
    assert_eq!(
        runtime.tenant_accounted_bytes(&TenantId::local_default()),
        Some(0)
    );
    assert_eq!(accounted(&runtime), 590);
    drop((first, default));
}

#[test]
fn pressure_evicts_inactive_bounded_graphs_least_recently_used_first() {
    let loader = Arc::new(MockLoader::default());
    // Watermarks 90/70: at 95 accounted bytes, 25 must be freed.
    let runtime = runtime(config(100).with_watermarks(90, 70).unwrap(), &loader);
    let owner = tenant("a");
    let old = unloaded(&runtime, &loader, &owner, 30);
    let recent = unloaded(&runtime, &loader, &owner, 30);
    touch(&runtime, &owner, &old).unwrap();
    thread::sleep(Duration::from_millis(5));
    touch(&runtime, &owner, &recent).unwrap();
    // A resident graph is never a candidate.
    let pinned = runtime.create(&owner, limits(), State::of(35)).unwrap();
    assert_eq!(accounted(&runtime), 95);
    assert!(runtime.eviction_needed());

    let report = runtime.evict_to_low_watermark();
    assert_eq!((report.unloaded, report.freed_bytes), (1, 30));
    assert_eq!(state_of(&runtime, &owner, &old), ResidencyState::Unloaded);
    assert_eq!(
        state_of(&runtime, &owner, &recent),
        ResidencyState::Resident
    );
    assert_eq!(accounted(&runtime), 65);
    assert!(!runtime.eviction_needed());
    assert_eq!(runtime.evict_to_low_watermark().unloaded, 0);

    // Used again, `old` is now the most recent: `recent` goes next.
    thread::sleep(Duration::from_millis(5));
    touch(&runtime, &owner, &old).unwrap();
    let report = runtime.evict_to_low_watermark();
    assert_eq!(report.unloaded, 1);
    assert_eq!(
        state_of(&runtime, &owner, &recent),
        ResidencyState::Unloaded
    );
    assert_eq!(state_of(&runtime, &owner, &old), ResidencyState::Resident);

    // Down to the low watermark even if that takes several graphs.
    let config = config(100).with_watermarks(90, 40).unwrap();
    let runtime = self::runtime(config, &loader);
    let graphs: Vec<_> = (0..3)
        .map(|_| unloaded(&runtime, &loader, &owner, 31))
        .collect();
    for graph in &graphs {
        touch(&runtime, &owner, graph).unwrap();
    }
    assert_eq!(runtime.evict_to_low_watermark().unloaded, 2);
    assert_eq!(accounted(&runtime), 31);
    drop(pinned);
}

#[test]
fn a_load_evicts_inactive_graphs_to_make_room_respecting_the_cooldown() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(
        config(100).with_cooldown(Duration::from_secs(3600)),
        &loader,
    );
    let owner = tenant("a");
    let first = unloaded(&runtime, &loader, &owner, 60);
    let second = unloaded(&runtime, &loader, &owner, 60);
    touch(&runtime, &owner, &first).unwrap();
    // `first` is within its cooldown, but it is the only way to make room:
    // evicted as a last resort.
    assert_eq!(touch(&runtime, &owner, &second).unwrap(), 60);
    assert_eq!(state_of(&runtime, &owner, &first), ResidencyState::Unloaded);
    assert_eq!(accounted(&runtime), 60);
    // Background eviction never ignores the cooldown.
    let third = runtime
        .create_bounded(&owner, limits(), record(), State::of(35))
        .unwrap();
    assert!(runtime.eviction_needed());
    assert_eq!(runtime.evict_to_low_watermark().unloaded, 0);
    drop(third);
}

#[test]
fn a_graph_larger_than_a_budget_alone_is_refused_at_once() {
    let loader = Arc::new(MockLoader::default());
    let budgets = MemoryBudgets::new(1000).unwrap().with_graph(100).unwrap();
    let runtime = runtime(config(1000).with_budgets(budgets), &loader);
    let owner = tenant("a");
    let huge = unloaded(&runtime, &loader, &owner, 101);
    let started = Instant::now();
    assert_eq!(
        touch_until(
            &runtime,
            &owner,
            &huge,
            Instant::now() + Duration::from_secs(30)
        ),
        Err(ResidencyError::TooLarge(BudgetScope::Graph))
    );
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(state_of(&runtime, &owner, &huge), ResidencyState::Unloaded);
    assert_eq!(accounted(&runtime), 0);
}

#[test]
fn a_load_is_busy_at_once_when_nothing_could_make_room() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let owner = tenant("a");
    let resident = runtime.create(&owner, limits(), State::of(80)).unwrap();
    let graph = unloaded(&runtime, &loader, &owner, 30);
    let started = Instant::now();
    assert_eq!(
        touch_until(
            &runtime,
            &owner,
            &graph,
            Instant::now() + Duration::from_secs(30)
        ),
        Err(ResidencyError::Busy)
    );
    assert!(started.elapsed() < Duration::from_secs(5));
    drop(resident);
}

#[test]
fn a_load_waits_for_a_pinned_graph_until_its_deadline() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let owner = tenant("a");
    let busy = unloaded(&runtime, &loader, &owner, 80);
    let waiting = unloaded(&runtime, &loader, &owner, 30);
    touch(&runtime, &owner, &busy).unwrap();
    let pin = runtime.get(&owner, &busy).unwrap();

    // Pinned: not evictable now, but it may become inactive. Waits, then busy.
    let started = Instant::now();
    assert_eq!(
        touch_until(
            &runtime,
            &owner,
            &waiting,
            Instant::now() + Duration::from_millis(200)
        ),
        Err(ResidencyError::Busy)
    );
    assert!(started.elapsed() >= Duration::from_millis(200));

    // Released while the load waits: the load evicts it and proceeds.
    let (sender, receiver) = mpsc::channel();
    let waiter = {
        let runtime = runtime.clone();
        let owner = owner.clone();
        let waiting = waiting.clone();
        thread::spawn(move || {
            sender.send(()).unwrap();
            touch_until(
                &runtime,
                &owner,
                &waiting,
                Instant::now() + Duration::from_secs(10),
            )
        })
    };
    receiver.recv().unwrap();
    thread::sleep(Duration::from_millis(50));
    // The last pin's release wakes the waiting load.
    drop(pin);
    assert_eq!(waiter.join().unwrap(), Ok(30));
    assert_eq!(state_of(&runtime, &owner, &busy), ResidencyState::Unloaded);
}

#[test]
fn a_worker_that_outlives_its_request_keeps_the_graph_resident() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let owner = tenant("a");
    let graph = unloaded(&runtime, &loader, &owner, 95);
    touch(&runtime, &owner, &graph).unwrap();

    // The request's handle is gone (an HTTP timeout); its job continues on a
    // worker thread, holding the admission's pin.
    let (started, release) = (Arc::new(Barrier::new(2)), Arc::new(Barrier::new(2)));
    let worker = {
        let handle = runtime.get(&owner, &graph).unwrap();
        let job = block_on(handle.admit(Lane::Shared).unwrap().start());
        drop(handle);
        let (started, release) = (Arc::clone(&started), Arc::clone(&release));
        thread::spawn(move || {
            job.ensure_resident(Instant::now() + Duration::from_secs(5))
                .unwrap();
            started.wait();
            release.wait();
            job.write(&(), |state| state.revision += 1).unwrap();
        })
    };
    started.wait();
    assert!(runtime.eviction_needed());
    assert_eq!(runtime.evict_to_low_watermark().unloaded, 0);
    assert_eq!(state_of(&runtime, &owner, &graph), ResidencyState::Resident);
    release.wait();
    worker.join().unwrap();
    // The worker ended: its pin is gone and the graph can be evicted.
    assert_eq!(runtime.evict_to_low_watermark().unloaded, 1);
    assert_eq!(accounted(&runtime), 0);
}

#[test]
fn a_failed_snapshot_during_eviction_keeps_the_graph_and_its_session() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let owner = tenant("a");
    let graph = runtime
        .create_bounded(&owner, limits(), record(), State::of(95))
        .unwrap();
    graph.write_now(|state| state.session = Some(7)).unwrap();
    let id = graph.id().clone();
    drop(graph);

    loader.fail_prepare.store(true, Ordering::SeqCst);
    let report = runtime.evict_to_low_watermark();
    assert_eq!((report.unloaded, report.prepare_failures), (0, 1));
    let handle = runtime.get(&owner, &id).unwrap();
    assert_eq!(handle.residency_state(), ResidencyState::Resident);
    assert_eq!(handle.read_now(|state| state.session).unwrap(), Some(7));
    assert_eq!(accounted(&runtime), 95);
    drop(handle);

    loader.fail_prepare.store(false, Ordering::SeqCst);
    assert_eq!(runtime.evict_to_low_watermark().unloaded, 1);
    assert_eq!(state_of(&runtime, &owner, &id), ResidencyState::Unloaded);
    assert_eq!(loader.prepared.load(Ordering::SeqCst), 1);
}

#[test]
fn a_failed_load_leaves_the_graph_unloaded_and_other_graphs_serving() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let owner = tenant("a");
    let other = runtime.create(&owner, limits(), State::of(10)).unwrap();
    let graph = unloaded(&runtime, &loader, &owner, 30);
    loader.fail_load.store(true, Ordering::SeqCst);
    let error = touch(&runtime, &owner, &graph).unwrap_err();
    assert_eq!(
        error,
        ResidencyError::LoadFailed(LoadError::new("checkpoint corrupt"))
    );
    let handle = runtime.get(&owner, &graph).unwrap();
    assert_eq!(handle.residency_state(), ResidencyState::Unloaded);
    assert_eq!(
        handle.load_failure().unwrap().message(),
        "checkpoint corrupt"
    );
    // Its reservation was given back.
    assert_eq!(accounted(&runtime), 10);
    assert_eq!(other.read_now(|state| state.bytes).unwrap(), 10);
    // A later load succeeds and clears the failure.
    loader.fail_load.store(false, Ordering::SeqCst);
    assert_eq!(touch(&runtime, &owner, &graph), Ok(30));
    assert!(handle.load_failure().is_none());
    // A missing estimate fails the load too, without reserving.
    let missing = GraphId::generate().unwrap();
    runtime
        .register_unloaded(&owner, missing.clone(), limits(), record())
        .unwrap();
    assert!(matches!(
        touch(&runtime, &owner, &missing),
        Err(ResidencyError::LoadFailed(_))
    ));
    assert_eq!(accounted(&runtime), 40);
}

#[test]
fn concurrent_jobs_share_one_load() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let owner = tenant("a");
    let graph = unloaded(&runtime, &loader, &owner, 30);
    let gate = loader.gate_loads();
    let jobs: Vec<_> = (0..4)
        .map(|_| {
            let (runtime, owner, graph) = (runtime.clone(), owner.clone(), graph.clone());
            thread::spawn(move || touch(&runtime, &owner, &graph))
        })
        .collect();
    gate.wait_entered();
    assert_eq!(state_of(&runtime, &owner, &graph), ResidencyState::Loading);
    // The load in flight holds its reservation.
    assert_eq!(accounted(&runtime), 30);
    thread::sleep(Duration::from_millis(50));
    gate.open();
    for job in jobs {
        assert_eq!(job.join().unwrap(), Ok(30));
    }
    assert_eq!(loader.loads.load(Ordering::SeqCst), 1);
    assert_eq!(accounted(&runtime), 30);
}

#[test]
fn deleting_a_graph_during_its_load_drops_the_state_and_the_reservation() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let owner = tenant("a");
    let graph = unloaded(&runtime, &loader, &owner, 30);
    let gate = loader.gate_loads();
    let job = {
        let (runtime, owner, graph) = (runtime.clone(), owner.clone(), graph.clone());
        thread::spawn(move || touch(&runtime, &owner, &graph))
    };
    gate.wait_entered();
    let deletion = runtime.delete(&owner, &graph).unwrap();
    assert!(!deletion.is_drained());
    gate.open();
    assert_eq!(job.join().unwrap(), Err(ResidencyError::Deleted));
    assert!(deletion.is_drained());
    assert_eq!(runtime.graph_count(), 0);
    assert_eq!(accounted(&runtime), 0);
}

#[test]
fn a_load_that_fails_after_its_graph_was_deleted_reports_the_deletion() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let owner = tenant("a");
    let graph = unloaded(&runtime, &loader, &owner, 30);
    let gate = loader.gate_loads();
    let job = {
        let (runtime, owner, graph) = (runtime.clone(), owner.clone(), graph.clone());
        thread::spawn(move || touch(&runtime, &owner, &graph))
    };
    gate.wait_entered();
    let deletion = runtime.delete(&owner, &graph).unwrap();
    // The deletion removed the files the load reads.
    loader.fail_load.store(true, Ordering::SeqCst);
    gate.open();
    assert_eq!(job.join().unwrap(), Err(ResidencyError::Deleted));
    assert!(deletion.is_drained());
    assert_eq!(accounted(&runtime), 0);
}

#[test]
fn deleting_resident_and_unloaded_graphs_gives_their_bytes_back() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let owner = tenant("a");
    let cold = unloaded(&runtime, &loader, &owner, 30);
    let warm = unloaded(&runtime, &loader, &owner, 40);
    touch(&runtime, &owner, &warm).unwrap();
    assert_eq!(accounted(&runtime), 40);
    assert!(runtime.delete(&owner, &cold).unwrap().is_drained());
    assert!(runtime.delete(&owner, &warm).unwrap().is_drained());
    assert_eq!(accounted(&runtime), 0);
    assert_eq!(runtime.tenant_accounted_bytes(&owner), Some(0));
}

#[test]
fn a_job_arriving_during_an_unload_cancels_it() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let owner = tenant("a");
    let graph = unloaded(&runtime, &loader, &owner, 95);
    touch(&runtime, &owner, &graph).unwrap();
    let gate = loader.gate_prepares();
    let evictor = {
        let runtime = runtime.clone();
        thread::spawn(move || runtime.evict_to_low_watermark())
    };
    gate.wait_entered();
    assert_eq!(
        state_of(&runtime, &owner, &graph),
        ResidencyState::Unloading
    );
    // The job pins the graph and cancels the eviction; no load happens.
    let handle = runtime.get(&owner, &graph).unwrap();
    let job = block_on(handle.admit(Lane::Shared).unwrap().start());
    job.ensure_resident(Instant::now() + Duration::from_secs(5))
        .unwrap();
    gate.open();
    assert_eq!(evictor.join().unwrap().unloaded, 0);
    assert_eq!(job.read(&(), |state| state.bytes).unwrap(), 95);
    assert_eq!(handle.residency_state(), ResidencyState::Resident);
    assert_eq!(loader.loads.load(Ordering::SeqCst), 1);
}

#[test]
fn deleting_a_graph_during_its_unload_removes_it_once() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let owner = tenant("a");
    let graph = unloaded(&runtime, &loader, &owner, 95);
    touch(&runtime, &owner, &graph).unwrap();
    let gate = loader.gate_prepares();
    let evictor = {
        let runtime = runtime.clone();
        thread::spawn(move || runtime.evict_to_low_watermark())
    };
    gate.wait_entered();
    // Removal needs the graph's write lock, which waits for the unload
    // preparation (read lock) to end: delete on another thread.
    let deleter = {
        let (runtime, owner, graph) = (runtime.clone(), owner.clone(), graph.clone());
        thread::spawn(move || runtime.delete(&owner, &graph).unwrap())
    };
    while runtime.get(&owner, &graph).is_ok() {
        thread::sleep(Duration::from_millis(1));
    }
    gate.open();
    assert!(deleter.join().unwrap().is_drained());
    let report = evictor.join().unwrap();
    assert_eq!(report.unloaded, 0);
    assert_eq!(runtime.graph_count(), 0);
    assert_eq!(accounted(&runtime), 0);
}

#[test]
fn the_load_queue_is_bounded() {
    let loader = Arc::new(MockLoader::default());
    let config = config(1000)
        .with_max_concurrent_loads(1)
        .unwrap()
        .with_max_queued_loads(1);
    let runtime = runtime(config, &loader);
    let owner = tenant("a");
    let first = unloaded(&runtime, &loader, &owner, 10);
    let second = unloaded(&runtime, &loader, &owner, 10);
    let third = unloaded(&runtime, &loader, &owner, 10);
    let gate = loader.gate_loads();
    let running = {
        let (runtime, owner, first) = (runtime.clone(), owner.clone(), first.clone());
        thread::spawn(move || touch(&runtime, &owner, &first))
    };
    gate.wait_entered();
    let queued = {
        let (runtime, owner, second) = (runtime.clone(), owner.clone(), second.clone());
        thread::spawn(move || touch(&runtime, &owner, &second))
    };
    thread::sleep(Duration::from_millis(50));
    assert_eq!(touch(&runtime, &owner, &third), Err(ResidencyError::Busy));
    gate.open();
    assert_eq!(running.join().unwrap(), Ok(10));
    assert_eq!(queued.join().unwrap(), Ok(10));
}

#[test]
fn a_tenant_over_its_budget_evicts_only_its_own_graphs() {
    let loader = Arc::new(MockLoader::default());
    let budgets = MemoryBudgets::new(1000).unwrap().with_tenant(100).unwrap();
    let runtime = runtime(config(1000).with_budgets(budgets), &loader);
    let (a, b) = (tenant("a"), tenant("b"));
    let theirs = unloaded(&runtime, &loader, &b, 80);
    let mine = unloaded(&runtime, &loader, &a, 80);
    let next = unloaded(&runtime, &loader, &a, 80);
    touch(&runtime, &b, &theirs).unwrap();
    touch(&runtime, &a, &mine).unwrap();
    assert_eq!(touch(&runtime, &a, &next), Ok(80));
    assert_eq!(state_of(&runtime, &a, &mine), ResidencyState::Unloaded);
    assert_eq!(state_of(&runtime, &b, &theirs), ResidencyState::Resident);
}

#[test]
fn without_budgets_bounded_graphs_stay_resident_and_nothing_is_refused() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(ResidencyConfig::default(), &loader);
    let owner = tenant("a");
    let graph = runtime
        .create_bounded(&owner, limits(), record(), State::of(u64::MAX / 2))
        .unwrap();
    assert_eq!(graph.residency(), Residency::Bounded);
    assert_eq!(graph.residency_state(), ResidencyState::Resident);
    assert_eq!(graph.accounted_bytes(), None);
    assert!(runtime.memory_usage().is_none());
    assert!(!runtime.eviction_needed());
    assert_eq!(runtime.evict_to_low_watermark().unloaded, 0);
    assert_eq!(
        runtime.try_reserve(&owner, None, u64::MAX).unwrap().bytes(),
        0
    );
    let job = block_on(graph.admit(Lane::Shared).unwrap().start());
    job.write_reserving(
        &(),
        |_| Growth::at_most(u64::MAX),
        |state| state.revision += 1,
    )
    .unwrap();
    // Graphs registered unloaded are still loaded on demand.
    let cold = unloaded(&runtime, &loader, &owner, 10);
    assert_eq!(touch(&runtime, &owner, &cold), Ok(10));
    assert_eq!(runtime.residency_config(), Some(ResidencyConfig::default()));
}

#[test]
fn a_runtime_without_residency_keeps_the_previous_behavior() {
    let runtime: Runtime<State> = Runtime::new(RuntimeConfig::default());
    let owner = tenant("a");
    let graph: GraphHandle<State> = runtime
        .create_bounded(&owner, limits(), record(), State::of(10))
        .unwrap();
    assert_eq!(graph.residency_state(), ResidencyState::Resident);
    assert!(runtime.memory_usage().is_none());
    assert!(runtime.residency_config().is_none());
    assert_eq!(runtime.tenant_accounted_bytes(&owner), None);
    assert_eq!(
        runtime.register_unloaded(&owner, GraphId::generate().unwrap(), limits(), record()),
        Err(knotrel_runtime::CreateError::NoLoader)
    );
    let job = block_on(graph.admit(Lane::Shared).unwrap().start());
    job.ensure_resident(Instant::now()).unwrap();
    assert_eq!(
        job.write_reserving(&(), |_| Growth::at_most(5), |state| state.revision + 1),
        Ok(1)
    );
}

#[test]
fn register_unloaded_refuses_taken_identifiers_and_the_quota() {
    let loader = Arc::new(MockLoader::default());
    let runtime = Runtime::with_residency(
        RuntimeConfig::default()
            .with_tenant_quotas(knotrel_runtime::TenantQuotas::new(1, 8, 1).unwrap()),
        config(100),
        Some(loader.clone() as Arc<dyn GraphLoader<State>>),
    );
    let owner = tenant("a");
    let id = unloaded(&runtime, &loader, &owner, 10);
    assert_eq!(
        runtime.register_unloaded(&owner, id, limits(), record()),
        Err(knotrel_runtime::CreateError::IdTaken)
    );
    assert_eq!(
        runtime.register_unloaded(&owner, GraphId::default_graph(), limits(), record()),
        Err(knotrel_runtime::CreateError::IdTaken)
    );
    assert_eq!(
        runtime.register_unloaded(&owner, GraphId::generate().unwrap(), limits(), record()),
        Err(knotrel_runtime::CreateError::TenantQuota)
    );
}

#[test]
fn a_failed_graph_is_never_loaded_or_evicted() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let owner = tenant("a");
    let graph = runtime
        .create_bounded(&owner, limits(), record(), State::of(95))
        .unwrap();
    graph.fail();
    let id = graph.id().clone();
    drop(graph);
    assert_eq!(runtime.evict_to_low_watermark().unloaded, 0);
    let handle = runtime.get(&owner, &id).unwrap();
    assert_eq!(handle.residency_state(), ResidencyState::Resident);
    let other = unloaded(&runtime, &loader, &owner, 10);
    // 95 + 10 > 100 and the failed graph cannot be evicted: busy at once.
    assert_eq!(touch(&runtime, &owner, &other), Err(ResidencyError::Busy));
}

#[test]
fn errors_have_messages() {
    let errors: Vec<Box<dyn std::error::Error>> = vec![
        Box::new(ResidencyError::Busy),
        Box::new(ResidencyError::TooLarge(BudgetScope::Tenant)),
        Box::new(ResidencyError::LoadFailed(LoadError::new("x"))),
        Box::new(ResidencyError::Deleted),
        Box::new(ResidencyError::Unavailable),
        Box::new(MemoryError::TooLarge(BudgetScope::Graph)),
        Box::new(MemoryError::BudgetExceeded(BudgetScope::Tenant)),
        Box::new(MemoryError::Busy),
        Box::new(WriteError::Unavailable),
        Box::new(WriteError::Memory(MemoryError::Busy)),
        Box::new(knotrel_runtime::CreateError::IdTaken),
        Box::new(knotrel_runtime::CreateError::NoLoader),
        Box::new(LoadError::new("disk")),
    ];
    for error in errors {
        assert!(!error.to_string().is_empty());
    }
    assert_eq!(BudgetScope::Global.to_string(), "global");
}

#[test]
fn a_load_short_in_both_tenant_and_global_budgets_evicts_for_each() {
    let loader = Arc::new(MockLoader::default());
    let budgets = MemoryBudgets::new(120).unwrap().with_tenant(100).unwrap();
    let runtime = runtime(config(120).with_budgets(budgets), &loader);
    let (a, b) = (tenant("a"), tenant("b"));
    let mine = unloaded(&runtime, &loader, &a, 60);
    let theirs = unloaded(&runtime, &loader, &b, 50);
    touch(&runtime, &a, &mine).unwrap();
    touch(&runtime, &b, &theirs).unwrap();
    let next = unloaded(&runtime, &loader, &a, 60);
    // Tenant a: 60 + 60 > 100, so the first pass evicts a's own graph. Then
    // globally 50 + 60 = 110 fits in 120.
    assert_eq!(touch(&runtime, &a, &next), Ok(60));
    assert_eq!(state_of(&runtime, &a, &mine), ResidencyState::Unloaded);
    assert_eq!(state_of(&runtime, &b, &theirs), ResidencyState::Resident);

    // b loads 70 more: short in its tenant budget (50 + 70 > 100), so the
    // first pass evicts b's own `theirs`; then still short globally
    // (60 + 70 > 120), so a second pass must evict a's `next` instead of
    // waiting for the deadline.
    let big = unloaded(&runtime, &loader, &b, 70);
    let started = Instant::now();
    assert_eq!(touch(&runtime, &b, &big), Ok(70));
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(state_of(&runtime, &b, &theirs), ResidencyState::Unloaded);
    assert_eq!(state_of(&runtime, &a, &next), ResidencyState::Unloaded);
    assert_eq!(accounted(&runtime), 70);
}

#[test]
fn a_waiter_gives_up_at_its_deadline_while_the_shared_load_continues() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let owner = tenant("a");
    let graph = unloaded(&runtime, &loader, &owner, 30);
    let gate = loader.gate_loads();
    let leader = {
        let (runtime, owner, graph) = (runtime.clone(), owner.clone(), graph.clone());
        thread::spawn(move || touch(&runtime, &owner, &graph))
    };
    gate.wait_entered();
    assert_eq!(
        touch_until(
            &runtime,
            &owner,
            &graph,
            Instant::now() + Duration::from_millis(50)
        ),
        Err(ResidencyError::Busy)
    );
    gate.open();
    assert_eq!(leader.join().unwrap(), Ok(30));
}

/// #159 acceptance criterion: a request that times out neither cancels nor
/// restarts the shared load for the requests still waiting. The leader's
/// own deadline passes while its load is queued; the load still runs once a
/// slot frees, and every job gets the same outcome.
#[test]
fn a_leaders_deadline_does_not_end_the_shared_load_for_later_waiters() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(1000).with_max_concurrent_loads(1).unwrap(), &loader);
    let owner = tenant("a");
    let first = unloaded(&runtime, &loader, &owner, 10);
    let second = unloaded(&runtime, &loader, &owner, 20);
    let gate = loader.gate_loads();
    let running = {
        let (runtime, owner, first) = (runtime.clone(), owner.clone(), first.clone());
        thread::spawn(move || touch(&runtime, &owner, &first))
    };
    gate.wait_entered();
    let started = Instant::now();
    let leader = {
        let (runtime, owner, second) = (runtime.clone(), owner.clone(), second.clone());
        thread::spawn(move || {
            touch_until(
                &runtime,
                &owner,
                &second,
                started + Duration::from_millis(300),
            )
        })
    };
    while state_of(&runtime, &owner, &second) != ResidencyState::Loading {
        thread::sleep(Duration::from_millis(1));
    }
    let waiter = {
        let (runtime, owner, second) = (runtime.clone(), owner.clone(), second.clone());
        thread::spawn(move || touch(&runtime, &owner, &second))
    };
    // Past the leader's deadline, its load is still queued and in flight.
    thread::sleep(Duration::from_millis(500).saturating_sub(started.elapsed()));
    assert_eq!(state_of(&runtime, &owner, &second), ResidencyState::Loading);
    gate.open();
    assert_eq!(running.join().unwrap(), Ok(10));
    assert_eq!(waiter.join().unwrap(), Ok(20));
    assert_eq!(leader.join().unwrap(), Ok(20));
    // One load per graph: nothing was restarted.
    assert_eq!(loader.loads.load(Ordering::SeqCst), 2);
}

/// #159 acceptance criterion: jobs that keep waiting on a shared load all
/// get the same outcome, a failure included, and the load ran once.
#[test]
fn every_waiting_job_gets_the_same_failure_of_a_shared_load() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let owner = tenant("a");
    let graph = unloaded(&runtime, &loader, &owner, 30);
    loader.fail_load.store(true, Ordering::SeqCst);
    let gate = loader.gate_loads();
    let jobs: Vec<_> = (0..3)
        .map(|_| {
            let (runtime, owner, graph) = (runtime.clone(), owner.clone(), graph.clone());
            thread::spawn(move || touch(&runtime, &owner, &graph))
        })
        .collect();
    gate.wait_entered();
    thread::sleep(Duration::from_millis(50));
    gate.open();
    let outcomes: Vec<_> = jobs.into_iter().map(|job| job.join().unwrap()).collect();
    let expected = Err(ResidencyError::LoadFailed(LoadError::new(
        "checkpoint corrupt",
    )));
    assert!(
        outcomes.iter().all(|outcome| *outcome == expected),
        "{outcomes:?}"
    );
    assert_eq!(loader.loads.load(Ordering::SeqCst), 1);
    assert_eq!(state_of(&runtime, &owner, &graph), ResidencyState::Unloaded);
}

#[test]
fn a_queued_load_gives_up_at_its_deadline() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(1000).with_max_concurrent_loads(1).unwrap(), &loader);
    let owner = tenant("a");
    let first = unloaded(&runtime, &loader, &owner, 10);
    let second = unloaded(&runtime, &loader, &owner, 10);
    let gate = loader.gate_loads();
    let running = {
        let (runtime, owner, first) = (runtime.clone(), owner.clone(), first.clone());
        thread::spawn(move || touch(&runtime, &owner, &first))
    };
    gate.wait_entered();
    assert_eq!(
        touch_until(
            &runtime,
            &owner,
            &second,
            Instant::now() + Duration::from_millis(50)
        ),
        Err(ResidencyError::Busy)
    );
    assert_eq!(
        state_of(&runtime, &owner, &second),
        ResidencyState::Unloaded
    );
    gate.open();
    assert_eq!(running.join().unwrap(), Ok(10));
}

#[test]
fn a_graph_failed_after_admission_is_not_loaded_or_written() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let owner = tenant("a");
    let graph = unloaded(&runtime, &loader, &owner, 10);
    let handle = runtime.get(&owner, &graph).unwrap();
    let job = block_on(handle.admit(Lane::Shared).unwrap().start());
    handle.fail();
    assert_eq!(
        job.ensure_resident(Instant::now() + Duration::from_secs(1)),
        Err(ResidencyError::Unavailable)
    );
    assert_eq!(
        job.write_reserving(&(), |_| Growth::at_most(1), |state| state.revision += 1),
        Err(WriteError::Unavailable)
    );
    assert_eq!(loader.loads.load(Ordering::SeqCst), 0);
}

#[test]
fn a_runtime_without_residency_reserves_and_evicts_nothing() {
    let runtime: Runtime<State> = Runtime::new(RuntimeConfig::default());
    let reservation = runtime.try_reserve(&tenant("a"), None, u64::MAX).unwrap();
    assert_eq!(reservation.bytes(), 0);
    assert!(!runtime.eviction_needed());
    assert_eq!(
        runtime.evict_to_low_watermark(),
        knotrel_runtime::EvictionReport::default()
    );
}

#[test]
fn a_budgeted_runtime_without_a_loader_evicts_nothing() {
    let runtime: Runtime<State> =
        Runtime::with_residency(RuntimeConfig::default(), config(100), None);
    let handle = runtime
        .create(&tenant("a"), limits(), State::of(95))
        .unwrap();
    assert_eq!(handle.accounted_bytes(), Some(95));
    assert!(runtime.eviction_needed());
    assert_eq!(
        runtime.evict_to_low_watermark(),
        knotrel_runtime::EvictionReport::default()
    );
    assert_eq!(handle.residency_state(), ResidencyState::Resident);
}

#[test]
fn eviction_passes_over_graphs_that_are_already_unloaded() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    let owner = tenant("a");
    let cold = unloaded(&runtime, &loader, &owner, 10);
    let hot = unloaded(&runtime, &loader, &owner, 95);
    assert_eq!(touch(&runtime, &owner, &hot), Ok(95));
    assert!(runtime.eviction_needed());
    let report = runtime.evict_to_low_watermark();
    assert_eq!(report.unloaded, 1);
    assert_eq!(report.freed_bytes, 95);
    for id in [&cold, &hot] {
        assert_eq!(
            runtime.get(&owner, id).unwrap().residency_state(),
            ResidencyState::Unloaded
        );
    }
}

/// A batch that stands for a cut on `hdt` or `cluster-forest`: no bytes can
/// be reserved beforehand, but it may grow the graph.
const CUT: Growth = Growth::new(0, true);

#[test]
fn a_cut_that_grows_the_graph_is_reconciled_after_the_batch() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(1000), &loader);
    let graph = runtime
        .create(&tenant("a"), limits(), State::of(100))
        .unwrap();
    let job = block_on(graph.admit(Lane::Shared).unwrap().start());
    // Nothing is reserved, and the growth is settled when the batch ends.
    job.write_reserving(
        &(),
        |_| CUT,
        |state| {
            assert_eq!(state.bytes, 100);
            state.bytes += 70;
        },
    )
    .unwrap();
    assert_eq!(graph.accounted_bytes(), Some(170));
    assert_eq!(accounted(&runtime), 170);
    assert_eq!(runtime.memory_usage().unwrap().reserved_bytes, 0);

    // A batch that ends after applying part of its work is reconciled too.
    let partial: Result<(), &str> = job
        .write_reserving(
            &(),
            |_| Growth::at_most(50),
            |state| {
                state.bytes += 30;
                Err("the second operation failed")
            },
        )
        .unwrap();
    assert_eq!(partial, Err("the second operation failed"));
    assert_eq!(graph.accounted_bytes(), Some(200));
    assert_eq!(runtime.memory_usage().unwrap().reserved_bytes, 0);
}

#[test]
fn above_its_budget_a_graph_serves_reads_and_non_growing_batches_only() {
    let loader = Arc::new(MockLoader::default());
    let budgets = MemoryBudgets::new(1000).unwrap().with_graph(100).unwrap();
    let runtime = runtime(config(1000).with_budgets(budgets), &loader);
    let graph = runtime
        .create(&tenant("a"), limits(), State::of(90))
        .unwrap();
    let job = block_on(graph.admit(Lane::Shared).unwrap().start());
    job.write_reserving(&(), |_| CUT, |state| state.bytes += 40)
        .unwrap();
    assert_eq!(graph.accounted_bytes(), Some(130));

    let exceeded = Err(WriteError::Memory(MemoryError::BudgetExceeded(
        BudgetScope::Graph,
    )));
    // Growing batches are refused, a cut that may grow included, and apply
    // nothing.
    assert_eq!(
        job.write_reserving(&(), |_| CUT, |state| state.revision += 1),
        exceeded
    );
    assert_eq!(
        job.write_reserving(&(), |_| Growth::at_most(1), |state| state.revision += 1),
        exceeded
    );
    assert_eq!(job.read(&(), |state| state.revision).unwrap(), 0);
    // Batches that cannot grow it, and reads, are served.
    job.write_reserving(&(), |_| Growth::NONE, |state| state.revision += 1)
        .unwrap();
    assert_eq!(job.read(&(), |state| state.revision).unwrap(), 1);
    // Eviction cannot help a graph over its own budget.
    assert!(!runtime.eviction_needed());
    // Once the graph shrinks below its budget, growth is admitted again.
    job.write_reserving(&(), |_| Growth::NONE, |state| state.bytes = 60)
        .unwrap();
    job.write_reserving(&(), |_| CUT, |state| state.bytes += 10)
        .unwrap();
    assert_eq!(graph.accounted_bytes(), Some(70));
}

#[test]
fn two_graphs_growing_at_once_on_one_budget_finish_and_then_refuse_growth() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    // Two tenants, so that only the global budget is exceeded.
    let graphs: Vec<_> = ["a", "b"]
        .into_iter()
        .map(|name| {
            runtime
                .create(&tenant(name), limits(), State::of(30))
                .unwrap()
        })
        .collect();
    // Both batches are admitted under the same total, then both grow beyond
    // their bound before either ends: each is reconciled when it ends.
    let admitted = Arc::new(Barrier::new(2));
    let workers: Vec<_> = graphs
        .iter()
        .map(|graph| {
            let graph = graph.clone();
            let admitted = Arc::clone(&admitted);
            thread::spawn(move || {
                let job = block_on(graph.admit(Lane::Shared).unwrap().start());
                job.write_reserving(
                    &(),
                    |_| Growth::new(10, true),
                    |state| {
                        admitted.wait();
                        state.bytes += 25;
                    },
                )
            })
        })
        .collect();
    for worker in workers {
        worker.join().unwrap().unwrap();
    }
    // 30 + 30 + 25 + 25: the global budget is exceeded by work admitted
    // before the overshoot was known; nothing is reserved any more.
    assert_eq!(accounted(&runtime), 110);
    assert_eq!(runtime.memory_usage().unwrap().reserved_bytes, 0);
    for graph in &graphs {
        let job = block_on(graph.admit(Lane::Shared).unwrap().start());
        assert_eq!(
            job.write_reserving(&(), |_| CUT, |state| state.revision += 1),
            Err(WriteError::Memory(MemoryError::Busy))
        );
        job.write_reserving(&(), |_| Growth::NONE, |state| state.revision += 1)
            .unwrap();
        assert_eq!(job.read(&(), |state| state.revision).unwrap(), 1);
    }
}

#[test]
fn when_nothing_can_be_evicted_the_overshoot_stays_and_growth_is_refused() {
    let loader = Arc::new(MockLoader::default());
    let runtime = runtime(config(100), &loader);
    // Two tenants, so that only the global budget is exceeded.
    let (owner, other) = (tenant("a"), tenant("b"));
    let resident = runtime.create(&owner, limits(), State::of(60)).unwrap();
    let pinned_id = unloaded(&runtime, &loader, &other, 30);
    let pinned = runtime.get(&other, &pinned_id).unwrap();
    let pin = block_on(pinned.admit(Lane::Shared).unwrap().start());
    pin.ensure_resident(Instant::now() + Duration::from_secs(5))
        .unwrap();
    let job = block_on(resident.admit(Lane::Shared).unwrap().start());
    job.write_reserving(&(), |_| CUT, |state| state.bytes += 20)
        .unwrap();
    assert_eq!(accounted(&runtime), 110);

    // The only bounded graph is pinned by a running job; the resident one is
    // never evicted.
    assert!(runtime.eviction_needed());
    assert_eq!(
        runtime.evict_to_low_watermark(),
        knotrel_runtime::EvictionReport::default()
    );
    assert!(runtime.eviction_needed());
    assert_eq!(accounted(&runtime), 110);
    assert_eq!(
        job.write_reserving(&(), |_| Growth::at_most(1), |state| state.revision += 1),
        Err(WriteError::Memory(MemoryError::Busy))
    );
    job.write_reserving(&(), |_| Growth::NONE, |state| state.revision += 1)
        .unwrap();
    assert_eq!(pin.read(&(), |state| state.bytes).unwrap(), 30);

    // Once the job and the handle are gone (a handle pins its graph too),
    // eviction brings the total back under the budget.
    drop((pin, pinned));
    let report = runtime.evict_to_low_watermark();
    assert_eq!(report.unloaded, 1);
    assert_eq!(accounted(&runtime), 80);
    assert!(!runtime.eviction_needed());
    job.write_reserving(&(), |_| Growth::at_most(5), |state| state.bytes += 5)
        .unwrap();
}

#[test]
fn a_growing_tenant_over_its_budget_evicts_only_its_own_graphs_in_the_background() {
    let loader = Arc::new(MockLoader::default());
    let budgets = MemoryBudgets::new(1000).unwrap().with_tenant(100).unwrap();
    let runtime = runtime(config(1000).with_budgets(budgets), &loader);
    let (a, b) = (tenant("a"), tenant("b"));
    let ours = unloaded(&runtime, &loader, &a, 40);
    let theirs = unloaded(&runtime, &loader, &b, 40);
    assert_eq!(touch(&runtime, &a, &ours), Ok(40));
    assert_eq!(touch(&runtime, &b, &theirs), Ok(40));
    let growing = runtime.create(&a, limits(), State::of(50)).unwrap();
    let job = block_on(growing.admit(Lane::Shared).unwrap().start());
    job.write_reserving(&(), |_| CUT, |state| state.bytes += 30)
        .unwrap();
    assert_eq!(runtime.tenant_accounted_bytes(&a), Some(120));
    assert_eq!(
        job.write_reserving(&(), |_| CUT, |state| state.revision += 1),
        Err(WriteError::Memory(MemoryError::BudgetExceeded(
            BudgetScope::Tenant
        )))
    );

    assert!(runtime.eviction_needed());
    let report = runtime.evict_to_low_watermark();
    assert_eq!((report.unloaded, report.freed_bytes), (1, 40));
    assert_eq!(state_of(&runtime, &a, &ours), ResidencyState::Unloaded);
    assert_eq!(state_of(&runtime, &b, &theirs), ResidencyState::Resident);
    assert_eq!(runtime.tenant_accounted_bytes(&a), Some(80));
    assert!(!runtime.eviction_needed());
    job.write_reserving(&(), |_| CUT, |state| state.revision += 1)
        .unwrap();
}

#[test]
fn growth_reports_its_bytes_and_whether_it_may_exceed_them() {
    assert_eq!(Growth::default(), Growth::NONE);
    assert!(!Growth::NONE.may_grow());
    let bounded = Growth::at_most(7);
    assert_eq!(
        (bounded.bytes(), bounded.may_exceed(), bounded.may_grow()),
        (7, false, true)
    );
    assert_eq!(
        (CUT.bytes(), CUT.may_exceed(), CUT.may_grow()),
        (0, true, true)
    );
    assert!(!Growth::at_most(0).may_grow());
}

/// Regression for #188 (M3): eviction ordered its candidates by a
/// last-used time that jobs on other threads keep updating, and the sort
/// panicked on the changing order, failing the graph whose load had
/// started the eviction. Loads that evict run here while other jobs use
/// the resident graphs; every job must be served, and a graph with a job in
/// progress must stay resident throughout.
#[test]
fn eviction_under_concurrent_use_serves_every_job_and_keeps_graphs_in_use() {
    const GRAPHS: usize = 192;
    const BYTES: u64 = 10;
    const THREADS: usize = 8;
    let loader = Arc::new(MockLoader::default());
    let quotas = TenantQuotas::new(GRAPHS + 1, 64, 64).unwrap();
    // Room for three quarters of the graphs: most loads must evict.
    let dyn_loader: Arc<dyn GraphLoader<State>> = loader.clone();
    let runtime = Runtime::with_residency(
        RuntimeConfig::default().with_tenant_quotas(quotas),
        config(BYTES * (GRAPHS as u64) * 3 / 4),
        Some(dyn_loader),
    );
    let owner = tenant("a");
    let graphs: Arc<Vec<GraphId>> = Arc::new(
        (0..GRAPHS)
            .map(|_| unloaded(&runtime, &loader, &owner, BYTES))
            .collect(),
    );

    // A graph in use: its job holds the state for the whole test.
    let in_use = unloaded(&runtime, &loader, &owner, BYTES);
    let (ready, release) = (Arc::new(Barrier::new(2)), Arc::new(Barrier::new(2)));
    let holder = {
        let handle = runtime.get(&owner, &in_use).unwrap();
        let job = block_on(handle.admit(Lane::Shared).unwrap().start());
        let (ready, release) = (Arc::clone(&ready), Arc::clone(&release));
        thread::spawn(move || {
            job.ensure_resident(Instant::now() + Duration::from_secs(5))
                .unwrap();
            ready.wait();
            release.wait();
            job.read(&(), |state| state.bytes).unwrap()
        })
    };
    ready.wait();

    let stop = Arc::new(AtomicBool::new(false));
    let served = Arc::new(AtomicUsize::new(0));
    let workers: Vec<_> = (0..THREADS)
        .map(|index| {
            let (runtime, owner, graphs) = (runtime.clone(), owner.clone(), Arc::clone(&graphs));
            let (stop, served) = (Arc::clone(&stop), Arc::clone(&served));
            thread::spawn(move || {
                let mut seed = 0x9E37_79B9_7F4A_7C15_u64 ^ (index as u64 + 1);
                while !stop.load(Ordering::Relaxed) {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    let id = &graphs[usize::try_from(seed % GRAPHS as u64).unwrap()];
                    let result = touch_until(
                        &runtime,
                        &owner,
                        id,
                        Instant::now() + Duration::from_secs(10),
                    );
                    assert_eq!(result, Ok(BYTES), "graph {id} not served");
                    served.fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();

    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(3) {
        // Step 1 of an eviction may hold it in `Unloading` for a moment
        // before its pin check gives it back; it is never unloaded.
        assert!(matches!(
            state_of(&runtime, &owner, &in_use),
            ResidencyState::Resident | ResidencyState::Unloading
        ));
        thread::sleep(Duration::from_millis(1));
    }
    stop.store(true, Ordering::Relaxed);
    for worker in workers {
        worker.join().expect("a job failed while eviction ran");
    }
    assert!(served.load(Ordering::Relaxed) > GRAPHS);
    assert!(
        loader.prepared.load(Ordering::SeqCst) > 0,
        "nothing was evicted"
    );
    assert_eq!(
        state_of(&runtime, &owner, &in_use),
        ResidencyState::Resident
    );
    release.wait();
    assert_eq!(holder.join().unwrap(), BYTES);
    // Every graph still serves after the run.
    for id in graphs.iter() {
        assert_eq!(touch(&runtime, &owner, id), Ok(BYTES));
    }
}

/// The eviction order is a snapshot: a graph loaded after it was taken is
/// within its cooldown again when its turn comes, and is given back, not
/// unloaded.
#[test]
fn eviction_checks_each_graph_again_and_skips_one_loaded_since_the_snapshot() {
    let loader = Arc::new(MockLoader::default());
    let cooldown = Duration::from_millis(300);
    // At 950 of 1 000 bytes, down to 50: more than `old` alone can free.
    let config = config(1000)
        .with_watermarks(90, 5)
        .unwrap()
        .with_cooldown(cooldown);
    let runtime = runtime(config, &loader);
    let owner = tenant("a");
    let old = unloaded(&runtime, &loader, &owner, 850);
    touch(&runtime, &owner, &old).unwrap();
    thread::sleep(Duration::from_millis(5));
    // Unloaded, used after `old`: second in the order.
    let later = unloaded(&runtime, &loader, &owner, 40);
    let pinned = runtime.create(&owner, limits(), State::of(100)).unwrap();
    thread::sleep(cooldown + Duration::from_millis(50));
    assert!(runtime.eviction_needed());

    let gate = loader.gate_prepares();
    let evicting = {
        let runtime = runtime.clone();
        thread::spawn(move || runtime.evict_to_low_watermark())
    };
    // The pass holds `old` at its preparation; `later` is loaded meanwhile.
    gate.wait_entered();
    assert_eq!(touch(&runtime, &owner, &later), Ok(40));
    gate.open();
    let report = evicting.join().unwrap();
    assert_eq!((report.unloaded, report.freed_bytes), (1, 850));
    assert_eq!(state_of(&runtime, &owner, &old), ResidencyState::Unloaded);
    assert_eq!(state_of(&runtime, &owner, &later), ResidencyState::Resident);
    assert_eq!(touch(&runtime, &owner, &later), Ok(40));
    drop(pinned);
}
