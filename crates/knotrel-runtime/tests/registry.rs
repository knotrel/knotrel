//! Functional and concurrency tests of the registry, lifecycle, pinning,
//! deletion drain and per-graph fail-stop (issue #156). These are functional
//! checks only; they make no performance claim.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::Duration;

use knotrel_core::{ConnectivityGraph, EngineConfig};
use knotrel_runtime::{
    AdmissionLimits, AdmitError, DeleteError, DeletedWhileLoading, DrainOutcome, GraphHandle,
    GraphId, GraphStatus, GraphUnavailable, Job, Lane, LookupError, Runtime, RuntimeConfig,
    TenantId,
};

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

fn limits() -> AdmissionLimits {
    AdmissionLimits::new(8, 4, 2).unwrap()
}

fn tenant(name: &str) -> TenantId {
    TenantId::new(name).unwrap()
}

fn start<S>(handle: &GraphHandle<S>, lane: Lane) -> Job<S> {
    block_on(handle.admit(lane).unwrap().start())
}

/// Starts a writer on its own thread that holds the exclusive lock until
/// `release` receives a message; returns once the lock is held.
fn hold_writer<S: Send + Sync + 'static>(
    job: Job<S>,
) -> (
    mpsc::Sender<()>,
    thread::JoinHandle<Result<(), GraphUnavailable>>,
) {
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (held_tx, held_rx) = mpsc::channel::<()>();
    let worker = thread::spawn(move || {
        job.write(&(), |_| {
            held_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
    });
    held_rx.recv().unwrap();
    (release_tx, worker)
}

#[test]
fn same_node_ids_in_different_graphs_are_independent() {
    let runtime: Runtime<ConnectivityGraph> = Runtime::new(RuntimeConfig::default());
    let a = runtime
        .create(
            &tenant("a"),
            limits(),
            ConnectivityGraph::new(EngineConfig::default()),
        )
        .unwrap();
    let b = runtime
        .create(
            &tenant("a"),
            limits(),
            ConnectivityGraph::new(EngineConfig::default()),
        )
        .unwrap();
    let c = runtime
        .create(
            &tenant("c"),
            limits(),
            ConnectivityGraph::new(EngineConfig::default()),
        )
        .unwrap();
    assert_ne!(a.id(), b.id());

    start(&a, Lane::Shared)
        .write(&(), |graph| {
            graph.add_node(1).unwrap();
            graph.add_node(2).unwrap();
            graph.link(1, 2).unwrap();
        })
        .unwrap();
    start(&b, Lane::Shared)
        .write(&(), |graph| {
            graph.add_node(1).unwrap();
            graph.add_node(2).unwrap();
        })
        .unwrap();

    assert_eq!(a.read_now(|g| g.connected(1, 2)).unwrap(), Ok(true));
    assert_eq!(b.read_now(|g| g.connected(1, 2)).unwrap(), Ok(false));
    assert_eq!(c.read_now(|g| g.node_count()).unwrap(), 0);

    // Cutting in one graph leaves the other untouched.
    start(&b, Lane::Shared)
        .write(&(), |graph| graph.link(1, 2).unwrap())
        .unwrap();
    start(&a, Lane::Shared)
        .write(&(), |graph| graph.cut(1, 2).unwrap())
        .unwrap();
    assert_eq!(a.read_now(|g| g.connected(1, 2)).unwrap(), Ok(false));
    assert_eq!(b.read_now(|g| g.connected(1, 2)).unwrap(), Ok(true));
}

#[test]
fn another_tenant_sees_nothing() {
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let owner = tenant("owner");
    let other = tenant("other");
    let graph = runtime.create(&owner, limits(), 0).unwrap();
    let missing = GraphId::generate().unwrap();

    assert_eq!(
        runtime.get(&other, graph.id()).unwrap_err(),
        LookupError::NotFound
    );
    assert_eq!(
        runtime.get(&owner, &missing).unwrap_err(),
        LookupError::NotFound
    );
    assert_eq!(
        runtime.delete(&other, graph.id()).unwrap_err(),
        DeleteError::NotFound
    );
    assert!(runtime.list(&other).is_empty());
    assert_eq!(runtime.list(&owner), vec![graph.id().clone()]);
    // The owner's graph is untouched by the other tenant's delete attempt.
    assert_eq!(graph.status(), GraphStatus::Active);
    assert_eq!(runtime.get(&owner, graph.id()).unwrap().id(), graph.id());
}

#[test]
fn default_graph_is_registered_and_undeletable() {
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    assert!(runtime.default_graph().is_none());
    let default = runtime.create_default(limits(), 0).unwrap();
    assert!(default.id().is_default());
    assert!(default.tenant().is_local_default());
    assert!(runtime.create_default(limits(), 0).is_err());

    let local = TenantId::local_default();
    assert_eq!(
        runtime.get(&local, &GraphId::default_graph()).unwrap().id(),
        default.id()
    );
    assert_eq!(runtime.default_graph().unwrap().id(), default.id());
    // A named tenant called "default" is a different tenant.
    let named = tenant("default");
    assert!(runtime.get(&named, &GraphId::default_graph()).is_err());
    assert_eq!(
        runtime
            .delete(&named, &GraphId::default_graph())
            .unwrap_err(),
        DeleteError::NotFound
    );
    assert_eq!(
        runtime
            .delete(&local, &GraphId::default_graph())
            .unwrap_err(),
        DeleteError::DefaultGraph
    );
    assert_eq!(default.status(), GraphStatus::Active);
}

#[test]
fn deletion_waits_for_in_flight_work_and_a_second_request_joins_the_drain() {
    let config = RuntimeConfig::default().with_deletion_drain_deadline(Duration::from_millis(20));
    let runtime: Runtime<Vec<u32>> = Runtime::new(config);
    let owner = tenant("owner");
    let graph = runtime.create(&owner, limits(), Vec::new()).unwrap();
    let id = graph.id().clone();
    let observer = graph.clone();

    // A worker holds the lock, as a request still running after its HTTP
    // timeout would; a second job is admitted and queued behind it.
    let (release, worker) = hold_writer(start(&graph, Lane::Shared));
    let queued = start(&graph, Lane::FeederData);
    drop(graph);

    let first = runtime.delete(&owner, &id).unwrap();
    assert!(!first.was_already_deleting());
    assert_eq!(observer.status(), GraphStatus::Deleting);
    // New work is refused at once; lookups no longer find the graph.
    assert_eq!(
        observer.admit(Lane::Shared).unwrap_err(),
        AdmitError::Deleting
    );
    assert_eq!(runtime.get(&owner, &id).unwrap_err(), LookupError::NotFound);
    assert!(runtime.list(&owner).is_empty());

    // The deadline passes with the worker still running: the graph stays
    // `Deleting` and registered.
    assert_eq!(first.wait(), DrainOutcome::StillDraining);
    assert_eq!(observer.status(), GraphStatus::Deleting);
    assert_eq!(runtime.graph_count(), 1);

    // A second request during the drain joins it.
    let second = runtime.delete(&owner, &id).unwrap();
    assert!(second.was_already_deleting());
    assert!(!second.is_drained());

    // Admitted work completes normally on the deleting graph.
    release.send(()).unwrap();
    worker.join().unwrap().unwrap();
    queued.write(&(), |state| state.push(1)).unwrap();
    assert_eq!(observer.read_now(|state| state.len()).unwrap(), 1);
    // A job keeps its pin until it is dropped (when its worker ends).
    drop(queued);
    assert!(
        !first.is_drained(),
        "the observer handle still pins the graph"
    );

    drop(observer);
    assert!(first.is_drained());
    assert!(second.is_drained());
    assert_eq!(first.wait_timeout(Duration::ZERO), DrainOutcome::Drained);
    assert_eq!(runtime.graph_count(), 0);
    assert_eq!(
        runtime.delete(&owner, &id).unwrap_err(),
        DeleteError::NotFound
    );
}

#[test]
fn async_drain_completes_when_the_last_worker_ends() {
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let owner = tenant("owner");
    let graph = runtime.create(&owner, limits(), 0).unwrap();
    let job = start(&graph, Lane::Shared);
    let deletion = runtime.delete(&owner, graph.id()).unwrap();
    drop(graph);

    let worker = thread::spawn(move || {
        thread::sleep(Duration::from_millis(20));
        job.write(&(), |n| *n += 1).unwrap();
    });
    block_on(async {
        tokio::time::timeout(Duration::from_secs(10), deletion.drained())
            .await
            .expect("drained after the worker ended");
    });
    worker.join().unwrap();
    assert_eq!(runtime.graph_count(), 0);
}

#[test]
fn an_admitted_job_keeps_its_permit_and_pin_after_the_caller_is_gone() {
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let owner = tenant("owner");
    let graph = runtime
        .create(&owner, AdmissionLimits::new(1, 0, 0).unwrap(), 0)
        .unwrap();
    let job = start(&graph, Lane::Shared);
    // The caller times out: only the worker holds the job now.
    let (release, worker) = hold_writer(job);
    assert_eq!(graph.lane_occupancy(Lane::Shared), (1, 1));
    assert_eq!(
        graph.admit(Lane::Shared).unwrap_err(),
        AdmitError::Busy(Lane::Shared)
    );
    let deletion = runtime.delete(&owner, graph.id()).unwrap();
    drop(graph);
    assert!(!deletion.is_drained());
    release.send(()).unwrap();
    worker.join().unwrap().unwrap();
    assert!(deletion.is_drained());
}

#[test]
fn lanes_are_independent_and_zero_permits_refuse() {
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let graph = runtime
        .create(&tenant("t"), AdmissionLimits::new(2, 1, 0).unwrap(), 0)
        .unwrap();
    let held: Vec<_> = (0..2).map(|_| graph.admit(Lane::Shared).unwrap()).collect();
    assert_eq!(
        graph.admit(Lane::Shared).unwrap_err(),
        AdmitError::Busy(Lane::Shared)
    );
    // A full shared lane does not refuse the feeder data lane.
    let data = graph.admit(Lane::FeederData).unwrap();
    assert_eq!(
        graph.admit(Lane::FeederControl).unwrap_err(),
        AdmitError::Busy(Lane::FeederControl)
    );
    assert_eq!(graph.lane_occupancy(Lane::Shared), (2, 2));
    assert_eq!(graph.lane_occupancy(Lane::FeederData), (1, 1));
    drop(held);
    drop(data);
    assert_eq!(graph.lane_occupancy(Lane::Shared), (0, 2));
    assert!(graph.admit(Lane::Shared).is_ok());

    // Lanes of another graph are separate.
    let other = runtime
        .create(&tenant("t"), AdmissionLimits::new(1, 0, 0).unwrap(), 0)
        .unwrap();
    let _full = other.admit(Lane::Shared).unwrap();
    assert!(graph.admit(Lane::Shared).is_ok());
}

#[test]
fn query_limiter_is_per_graph() {
    let limited = AdmissionLimits::new(8, 0, 0)
        .unwrap()
        .with_max_concurrent_queries(Some(1))
        .unwrap();
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let a = runtime.create(&tenant("t"), limited, 0).unwrap();
    let b = runtime.create(&tenant("t"), limited, 0).unwrap();
    let unlimited = runtime.create(&tenant("t"), limits(), 0).unwrap();
    block_on(async {
        let mut first = a.admit(Lane::Shared).unwrap();
        assert!(first.has_query_limiter());
        first.acquire_query_slot().await;
        // A second call keeps the slot already held instead of waiting.
        tokio::time::timeout(Duration::from_secs(10), first.acquire_query_slot())
            .await
            .unwrap();
        // Graph `a`'s only slot is taken: a second query waits.
        let mut second = a.admit(Lane::Shared).unwrap();
        let waited =
            tokio::time::timeout(Duration::from_millis(20), second.acquire_query_slot()).await;
        assert!(waited.is_err());
        // Graph `b` has its own limiter, and an unlimited graph none.
        let mut other = b.admit(Lane::Shared).unwrap();
        tokio::time::timeout(Duration::from_secs(10), other.acquire_query_slot())
            .await
            .unwrap();
        let mut free = unlimited.admit(Lane::Shared).unwrap();
        assert!(!free.has_query_limiter());
        free.acquire_query_slot().await;
        // The slot is released when the job ends.
        first.start().await.read(&(), |_| ()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), second.acquire_query_slot())
            .await
            .unwrap();
    });
    assert!(
        AdmissionLimits::new(1, 0, 0)
            .unwrap()
            .with_max_concurrent_queries(Some(0))
            .is_err()
    );
}

#[test]
fn a_panicking_writer_fails_only_its_graph() {
    let runtime: Runtime<Vec<u32>> = Runtime::new(RuntimeConfig::default());
    let owner = tenant("owner");
    let default = runtime.create_default(limits(), Vec::new()).unwrap();
    let broken = runtime.create(&owner, limits(), Vec::new()).unwrap();
    let healthy = runtime
        .create(&tenant("other"), limits(), Vec::new())
        .unwrap();

    let queued = start(&broken, Lane::Shared);
    let job = start(&broken, Lane::Shared);
    let panicked = thread::spawn(move || {
        job.write(&(), |state| {
            state.push(1);
            panic!("injected worker panic");
        })
    })
    .join();
    assert!(panicked.is_err());

    assert!(broken.is_failed());
    assert_eq!(broken.status(), GraphStatus::Failed);
    assert_eq!(
        broken.admit(Lane::Shared).unwrap_err(),
        AdmitError::Unavailable
    );
    // A job admitted before the panic is refused when it takes the lock.
    assert_eq!(
        queued.write(&(), |state| state.len()),
        Err(GraphUnavailable)
    );
    drop(queued);
    assert_eq!(broken.read_now(|state| state.len()), Err(GraphUnavailable));

    for graph in [&healthy, &default] {
        assert!(!graph.is_failed());
        start(graph, Lane::Shared)
            .write(&(), |state| state.push(2))
            .unwrap();
        assert_eq!(graph.read_now(Vec::clone).unwrap(), vec![2]);
    }

    // A failed graph can be deleted; its siblings are unaffected.
    let deletion = runtime.delete(&owner, broken.id()).unwrap();
    drop(broken);
    assert!(deletion.is_drained());
    assert_eq!(healthy.status(), GraphStatus::Active);
}

#[test]
fn a_panicking_reader_fails_only_its_graph() {
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let broken = runtime.create(&tenant("a"), limits(), 7).unwrap();
    let healthy = runtime.create(&tenant("a"), limits(), 7).unwrap();
    let job = start(&broken, Lane::Shared);
    let result = catch_unwind(AssertUnwindSafe(|| {
        job.read(&(), |_| -> u32 { panic!("injected reader panic") })
    }));
    assert!(result.is_err());
    assert_eq!(broken.status(), GraphStatus::Failed);
    assert_eq!(start(&healthy, Lane::Shared).read(&(), |n| *n), Ok(7));

    // `fail` marks a graph failed from outside the lock (a lost worker).
    healthy.fail();
    assert_eq!(
        healthy.admit(Lane::Shared).unwrap_err(),
        AdmitError::Unavailable
    );
}

#[test]
fn loading_graphs_refuse_work_and_deletion_during_loading_wins() {
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let owner = tenant("owner");

    let loading = runtime.create_loading(&owner, limits()).unwrap();
    let id = loading.id().clone();
    let found = runtime.get(&owner, &id).unwrap();
    assert_eq!(found.status(), GraphStatus::Loading);
    assert_eq!(found.admit(Lane::Shared).unwrap_err(), AdmitError::Loading);
    let active = loading.finish(5).unwrap();
    assert_eq!(found.status(), GraphStatus::Active);
    assert_eq!(start(&active, Lane::Shared).read(&(), |n| *n), Ok(5));

    let loading = runtime.create_loading(&owner, limits()).unwrap();
    let id = loading.id().clone();
    let deletion = runtime.delete(&owner, &id).unwrap();
    assert_eq!(loading.finish(9).unwrap_err(), DeletedWhileLoading);
    assert!(deletion.is_drained());
    assert_eq!(runtime.get(&owner, &id).unwrap_err(), LookupError::NotFound);

    // An abandoned load removes the graph.
    let loading = runtime.create_loading(&owner, limits()).unwrap();
    let id = loading.id().clone();
    drop(loading);
    assert_eq!(runtime.get(&owner, &id).unwrap_err(), LookupError::NotFound);
    assert_eq!(runtime.graph_count(), 1);
}

#[test]
fn the_import_permit_is_process_wide() {
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let owner = tenant("owner");
    let a = runtime.create(&owner, limits(), 0).unwrap();
    let b = runtime.create(&owner, limits(), 0).unwrap();
    let permit = runtime.try_acquire_import().unwrap();
    assert!(runtime.try_acquire_import().is_err());
    assert_eq!(runtime.import_occupancy(), (1, 1));
    // The permit serves any graph, one import at a time.
    let job = block_on(a.admit_import(&permit).unwrap().start());
    job.write(&(), |n| *n = 1).unwrap();
    runtime.delete(&owner, b.id()).unwrap();
    assert_eq!(b.admit_import(&permit).unwrap_err(), AdmitError::Deleting);
    drop(permit);
    assert_eq!(runtime.import_occupancy(), (0, 1));
    assert!(runtime.try_acquire_import().is_ok());
}

/// Many threads create, look up, run work on and delete graphs at once,
/// including deletions racing with loads and with in-flight jobs. Checks:
/// no panic, no job runs on a removed graph, every graph is eventually
/// removed, and nothing leaks once every handle is dropped.
#[test]
fn concurrent_create_delete_load_and_work() {
    const THREADS: usize = 8;
    const ROUNDS: usize = 200;
    // Lifecycle under concurrency, not quotas: quotas well above the load
    // (tenant quotas have their own tests in `tenant_quotas.rs`).
    let quotas = knotrel_runtime::TenantQuotas::new(usize::MAX, 1 << 20, 1 << 20).unwrap();
    let runtime: Runtime<Vec<usize>> =
        Runtime::new(RuntimeConfig::default().with_tenant_quotas(quotas));
    let default = runtime.create_default(limits(), Vec::new()).unwrap();
    let start_line = Arc::new(Barrier::new(THREADS * 2));
    let ran = Arc::new(AtomicUsize::new(0));
    let mut threads = Vec::new();

    for t in 0..THREADS {
        // Creator: creates graphs (active or through a load), runs work on
        // them, and deletes half of them itself.
        let (creator_runtime, creator_start) = (runtime.clone(), Arc::clone(&start_line));
        let ran = Arc::clone(&ran);
        threads.push(thread::spawn(move || {
            let (runtime, start_line) = (creator_runtime, creator_start);
            let owner = TenantId::new(format!("tenant-{}", t % 3)).unwrap();
            start_line.wait();
            for round in 0..ROUNDS {
                let handle = if round % 2 == 0 {
                    runtime.create(&owner, limits(), Vec::new()).unwrap()
                } else {
                    match runtime
                        .create_loading(&owner, limits())
                        .unwrap()
                        .finish(Vec::new())
                    {
                        Ok(handle) => handle,
                        Err(DeletedWhileLoading) => continue,
                    }
                };
                if let Ok(admitted) = handle.admit(Lane::Shared) {
                    let job = block_on(admitted.start());
                    if job.write(&(), |state| state.push(round)).is_ok() {
                        ran.fetch_add(1, Ordering::Relaxed);
                    }
                }
                if round % 4 == 0 {
                    let _ = runtime.delete(&owner, handle.id());
                }
            }
        }));
        // Deleter and reader: lists the tenant's graphs, runs a read on
        // each, and deletes them.
        let (deleter_runtime, deleter_start) = (runtime.clone(), Arc::clone(&start_line));
        threads.push(thread::spawn(move || {
            let (runtime, start_line) = (deleter_runtime, deleter_start);
            let owner = TenantId::new(format!("tenant-{}", t % 3)).unwrap();
            start_line.wait();
            for _ in 0..ROUNDS {
                for id in runtime.list(&owner) {
                    if let Ok(handle) = runtime.get(&owner, &id) {
                        if let Ok(admitted) = handle.admit(Lane::Shared) {
                            let _ = block_on(admitted.start()).read(&(), |state| state.len());
                        }
                        match runtime.delete(&owner, &id) {
                            Ok(_) | Err(DeleteError::NotFound) => {}
                            Err(other) => panic!("unexpected {other:?}"),
                        }
                        assert_eq!(
                            handle.admit(Lane::Shared).unwrap_err(),
                            AdmitError::Deleting
                        );
                    }
                }
            }
        }));
    }
    for thread in threads {
        thread.join().unwrap();
    }
    assert!(ran.load(Ordering::Relaxed) > 0);

    // Delete whatever is left; with no handle alive, everything is removed.
    for t in 0..3 {
        let owner = TenantId::new(format!("tenant-{t}")).unwrap();
        for id in runtime.list(&owner) {
            assert!(runtime.delete(&owner, &id).unwrap().is_drained());
        }
    }
    assert_eq!(runtime.graph_count(), 1, "only the default graph remains");
    assert_eq!(default.status(), GraphStatus::Active);
}
