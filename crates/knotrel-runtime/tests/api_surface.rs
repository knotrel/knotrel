//! Error texts, debug output, accessors and edge branches of the public API.

use std::thread;
use std::time::Duration;

use knotrel_runtime::{
    AdmissionLimits, AdmitError, CreateError, DeleteError, DeletedWhileLoading, DrainOutcome,
    GraphId, GraphUnavailable, IdError, ImportBusy, Lane, LimitError, LookupError, Runtime,
    RuntimeConfig, TenantId,
};

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

fn limits() -> AdmissionLimits {
    AdmissionLimits::new(4, 2, 1).unwrap()
}

#[test]
fn every_error_has_a_message() {
    let errors: Vec<Box<dyn std::error::Error>> = vec![
        Box::new(AdmitError::Busy(Lane::Shared)),
        Box::new(AdmitError::Unavailable),
        Box::new(AdmitError::Loading),
        Box::new(AdmitError::Deleting),
        Box::new(GraphUnavailable),
        Box::new(CreateError::DefaultExists),
        Box::new(CreateError::Id(IdError::Entropy)),
        Box::new(LookupError::NotFound),
        Box::new(DeleteError::NotFound),
        Box::new(DeleteError::DefaultGraph),
        Box::new(ImportBusy),
        Box::new(DeletedWhileLoading),
        Box::new(IdError::Empty),
        Box::new(IdError::TooLong),
        Box::new(IdError::ControlCharacter),
        Box::new(IdError::InvalidGraphId),
        Box::new(IdError::Entropy),
        Box::new(LimitError::TooManyPermits),
        Box::new(LimitError::ZeroQueryLimit),
    ];
    let messages: Vec<String> = errors.iter().map(ToString::to_string).collect();
    assert!(messages.iter().all(|message| !message.is_empty()));
}

#[test]
fn identifiers_and_handles_describe_themselves() {
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let tenant = TenantId::new("acme").unwrap();
    assert_eq!(tenant.name(), Some("acme"));
    assert!(format!("{tenant:?}").contains("acme"));
    assert!(format!("{:?}", TenantId::local_default()).contains("local default"));

    let loading = runtime.create_loading(&tenant, limits()).unwrap();
    assert!(format!("{loading:?}").contains(loading.id().as_str()));
    let graph = loading.finish(1).unwrap();
    let id = graph.id().clone();
    assert_eq!(id.to_string(), id.as_str());
    assert!(format!("{id:?}").contains(id.as_str()));
    assert!(format!("{graph:?}").contains("Active"));
    assert!(format!("{runtime:?}").contains("graphs: 1"));
    assert_eq!(graph.limits(), limits());
    assert_eq!(runtime.config(), RuntimeConfig::default());

    let mut admitted = graph.admit(Lane::Shared).unwrap();
    assert!(format!("{admitted:?}").contains(id.as_str()));
    block_on(async {
        // Without a limiter, and when called twice, it returns at once.
        admitted.acquire_query_slot().await;
        admitted.acquire_query_slot().await;
    });
    let job = block_on(admitted.start());
    assert!(format!("{job:?}").contains(id.as_str()));
    drop(job);

    let deletion = runtime.delete(&tenant, &id).unwrap();
    assert!(format!("{deletion:?}").contains("drained: false"));
    assert_eq!(
        deletion.deadline(),
        RuntimeConfig::DEFAULT_DELETION_DRAIN_DEADLINE
    );
    drop(graph);
    assert!(deletion.is_drained());
}

#[test]
fn limits_reject_values_above_the_semaphore_maximum() {
    assert_eq!(
        AdmissionLimits::new(usize::MAX, 0, 0).unwrap_err(),
        LimitError::TooManyPermits
    );
    assert_eq!(
        limits()
            .with_max_concurrent_queries(Some(usize::MAX))
            .unwrap_err(),
        LimitError::TooManyPermits
    );
    let unlimited = limits()
        .with_max_concurrent_queries(Some(2))
        .unwrap()
        .with_max_concurrent_queries(None)
        .unwrap();
    assert_eq!(unlimited.max_concurrent_queries(), None);
}

#[test]
fn deleting_an_unpinned_graph_removes_it_at_once() {
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let tenant = TenantId::new("t").unwrap();
    let id = runtime.create(&tenant, limits(), 0).unwrap().id().clone();
    let deletion = runtime.delete(&tenant, &id).unwrap();
    assert!(deletion.is_drained());
    assert_eq!(deletion.wait(), DrainOutcome::Drained);
    assert_eq!(runtime.graph_count(), 0);
}

#[test]
fn a_loading_graph_holds_no_state_for_direct_jobs() {
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let loading = runtime
        .create_loading(&TenantId::new("t").unwrap(), limits())
        .unwrap();
    let handle = loading.handle();
    assert_eq!(handle.write_now(|n| *n), Err(GraphUnavailable));
    assert_eq!(handle.read_now(|n| *n), Err(GraphUnavailable));
}

#[test]
fn waiting_without_a_deadline_returns_once_drained() {
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let tenant = TenantId::new("t").unwrap();
    let graph = runtime.create(&tenant, limits(), 0).unwrap();
    let deletion = runtime.delete(&tenant, graph.id()).unwrap();
    let releaser = thread::spawn(move || {
        thread::sleep(Duration::from_millis(20));
        drop(graph);
    });
    // `Duration::MAX` overflows the deadline: the wait has none.
    assert_eq!(deletion.wait_timeout(Duration::MAX), DrainOutcome::Drained);
    releaser.join().unwrap();
}

#[test]
fn ids_round_trip_through_parse() {
    let default = GraphId::parse(GraphId::DEFAULT).unwrap();
    assert!(default.is_default());
    assert_eq!(default, GraphId::default_graph());
}

#[cfg(feature = "test-support")]
#[test]
fn test_support_accessors_reach_the_lock_and_permits() {
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let limited = limits().with_max_concurrent_queries(Some(1)).unwrap();
    let graph = runtime
        .create(&TenantId::new("t").unwrap(), limited, 3)
        .unwrap();
    *graph.raw_write() += 1;
    assert_eq!(*graph.raw_read(), 4);
    {
        let _reader = graph.try_raw_read().unwrap();
        assert!(graph.try_raw_write().is_none());
        assert!(graph.try_raw_read().is_some());
    }
    *graph.try_raw_write().unwrap() += 1;
    assert_eq!(
        graph
            .lane_semaphore_for_test(Lane::Shared)
            .available_permits(),
        4
    );
    assert_eq!(
        graph.query_limiter_for_test().unwrap().available_permits(),
        1
    );
    graph.set_failure_mark_for_test();
    // The mark is under the lock only: admission succeeds, the job is refused.
    let job = block_on(graph.admit(Lane::Shared).unwrap().start());
    assert_eq!(job.read(&(), |n| *n), Err(GraphUnavailable));
    assert!(graph.is_failed());
}
