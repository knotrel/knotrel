//! Functional tests of per-tenant quotas (issue #156, decision Q4 of
//! ADR 0015): one tenant's exhaustion leaves another tenant served, quotas
//! cover the total of a tenant's graphs, and only the default graph is
//! exempt (the local default tenant's other graphs count, #155). Functional checks only; no performance claim.

use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use knotrel_runtime::{
    AdmissionLimits, AdmitError, CreateError, GraphHandle, Lane, LimitError, Runtime,
    RuntimeConfig, TenantId, TenantQuotas,
};

const BOUND: Duration = Duration::from_secs(10);

fn runtime(quotas: TenantQuotas) -> Runtime<u32> {
    Runtime::new(RuntimeConfig::default().with_tenant_quotas(quotas))
}

fn limits() -> AdmissionLimits {
    AdmissionLimits::new(16, 4, 2).unwrap()
}

fn tenant(name: &str) -> TenantId {
    TenantId::new(name).unwrap()
}

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

#[test]
fn defaults_follow_the_maintainer_decision() {
    let quotas = TenantQuotas::default();
    assert_eq!(quotas.max_graphs(), 16);
    assert_eq!(quotas.max_pending_jobs(), 64);
    let cpus = thread::available_parallelism().map_or(1, |n| n.get());
    assert_eq!(quotas.max_executing_jobs(), cpus);
    assert_eq!(RuntimeConfig::default().tenant_quotas(), quotas);
    assert_eq!(
        TenantQuotas::new(1, 1, 0).unwrap_err(),
        LimitError::ZeroExecutingQuota
    );
}

#[test]
fn graph_quota_is_per_tenant_and_counts_deleting_graphs_until_removed() {
    let runtime = runtime(TenantQuotas::new(2, 8, 2).unwrap());
    let a = tenant("a");
    let b = tenant("b");
    let first = runtime.create(&a, limits(), 0).unwrap();
    let _second = runtime.create(&a, limits(), 0).unwrap();
    assert_eq!(
        runtime.create(&a, limits(), 0).unwrap_err(),
        CreateError::TenantQuota
    );
    assert_eq!(
        runtime.create_loading(&a, limits()).unwrap_err(),
        CreateError::TenantQuota
    );
    // Tenant `b` is unaffected by `a`'s exhaustion.
    let _b1 = runtime.create(&b, limits(), 0).unwrap();
    let _b2 = runtime.create(&b, limits(), 0).unwrap();
    assert_eq!(runtime.tenant_usage(&a).unwrap().graphs, 2);
    assert_eq!(runtime.tenant_usage(&b).unwrap().graphs, 2);

    // A graph still pinned while deleting keeps its slot.
    let deletion = runtime.delete(&a, first.id()).unwrap();
    assert_eq!(
        runtime.create(&a, limits(), 0).unwrap_err(),
        CreateError::TenantQuota
    );
    drop(first);
    assert!(deletion.is_drained());
    assert_eq!(runtime.tenant_usage(&a).unwrap().graphs, 1);
    assert!(runtime.create(&a, limits(), 0).is_ok());
}

#[test]
fn pending_quota_spans_all_graphs_of_a_tenant_and_spares_other_tenants() {
    let runtime = runtime(TenantQuotas::new(4, 3, 8).unwrap());
    let a = tenant("a");
    let a1 = runtime.create(&a, limits(), 0).unwrap();
    let a2 = runtime.create(&a, limits(), 0).unwrap();
    let b1 = runtime.create(&tenant("b"), limits(), 0).unwrap();

    // Three admissions across two graphs and two lanes exhaust tenant `a`.
    let held = [
        a1.admit(Lane::Shared).unwrap(),
        a2.admit(Lane::Shared).unwrap(),
        a2.admit(Lane::FeederData).unwrap(),
    ];
    assert_eq!(a1.admit(Lane::Shared).unwrap_err(), AdmitError::TenantQuota);
    assert_eq!(
        a2.admit(Lane::FeederControl).unwrap_err(),
        AdmitError::TenantQuota
    );
    let permit = runtime.try_acquire_import().unwrap();
    assert_eq!(
        a1.admit_import(&permit).unwrap_err(),
        AdmitError::TenantQuota
    );
    // A refusal by the tenant quota does not keep the lane permit.
    assert_eq!(a1.lane_occupancy(Lane::Shared), (1, 16));
    assert_eq!(runtime.tenant_usage(&a).unwrap().pending_jobs, 3);

    // Tenant `b` is served while `a` is exhausted.
    let job = block_on(b1.admit(Lane::Shared).unwrap().start());
    assert_eq!(
        job.write(&(), |n| {
            *n += 1;
            *n
        }),
        Ok(1)
    );
    assert!(b1.admit_import(&permit).is_ok());

    drop(held);
    assert_eq!(runtime.tenant_usage(&a).unwrap().pending_jobs, 0);
    assert!(a1.admit(Lane::Shared).is_ok());
}

/// Starts `handle`'s job on a worker that holds it until released; returns
/// once the worker runs.
fn hold_running(handle: &GraphHandle<u32>) -> (mpsc::Sender<()>, thread::JoinHandle<()>) {
    let job = block_on(handle.admit(Lane::Shared).unwrap().start());
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (running_tx, running_rx) = mpsc::channel::<()>();
    let worker = thread::spawn(move || {
        job.read(&(), |_| {
            running_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap();
    });
    running_rx.recv().unwrap();
    (release_tx, worker)
}

#[test]
fn executing_quota_makes_a_tenant_wait_while_another_runs() {
    let runtime = runtime(TenantQuotas::new(4, 8, 1).unwrap());
    let a = tenant("a");
    let a1 = runtime.create(&a, limits(), 0).unwrap();
    let a2 = runtime.create(&a, limits(), 0).unwrap();
    let b1 = runtime.create(&tenant("b"), limits(), 0).unwrap();

    // The caller of this job has gone (as after an HTTP timeout): only its
    // worker holds it, and it keeps counting until the worker ends.
    let (release, worker) = hold_running(&a1);
    assert_eq!(runtime.tenant_usage(&a).unwrap().executing_jobs, 1);

    block_on(async {
        // Another job of tenant `a`, on its other graph, waits for the slot.
        let waiting = a2.admit(Lane::Shared).unwrap();
        let started = tokio::time::timeout(Duration::from_millis(30), waiting.start()).await;
        assert!(started.is_err(), "tenant a has no free executing slot");
        // The abandoned wait released its pending slot.
        assert_eq!(runtime.tenant_usage(&a).unwrap().pending_jobs, 1);

        // Tenant `b` starts at once.
        let job = tokio::time::timeout(BOUND, b1.admit(Lane::Shared).unwrap().start())
            .await
            .expect("tenant b is not blocked by tenant a");
        assert_eq!(job.read(&(), |n| *n), Ok(0));

        let waiting = a2.admit(Lane::Shared).unwrap();
        release.send(()).unwrap();
        worker.join().unwrap();
        let job = tokio::time::timeout(BOUND, waiting.start())
            .await
            .expect("the slot is free once the worker ended");
        assert_eq!(job.read(&(), |n| *n), Ok(0));
    });
}

#[test]
fn only_the_default_graph_is_exempt() {
    let runtime = runtime(TenantQuotas::new(0, 0, 1).unwrap());
    let default = runtime.create_default(limits(), 0).unwrap();
    // No account and no quota: the default graph's lanes are the only bound.
    let held: Vec<_> = (0..16)
        .map(|_| default.admit(Lane::Shared).unwrap())
        .collect();
    assert_eq!(
        default.admit(Lane::Shared).unwrap_err(),
        AdmitError::Busy(Lane::Shared)
    );
    drop(held);
    let jobs: Vec<_> = (0..4)
        .map(|_| block_on(default.admit(Lane::Shared).unwrap().start()))
        .collect();
    assert_eq!(
        jobs.len(),
        4,
        "several jobs start despite an executing quota of 1"
    );
    assert!(runtime.tenant_usage(&TenantId::local_default()).is_none());
    // Further graphs of the local default tenant count against the graph
    // quota (zero here), and no account is left behind.
    assert_eq!(
        runtime
            .create(&TenantId::local_default(), limits(), 0)
            .unwrap_err(),
        CreateError::TenantQuota
    );
    assert!(runtime.tenant_usage(&TenantId::local_default()).is_none());
    // A named tenant with a zero graph quota gets nothing, and no account
    // is left behind.
    assert_eq!(
        runtime.create(&tenant("t"), limits(), 0).unwrap_err(),
        CreateError::TenantQuota
    );
    assert!(runtime.tenant_usage(&tenant("t")).is_none());
}

#[test]
fn a_tenant_account_disappears_with_its_last_graph() {
    let runtime = runtime(TenantQuotas::new(4, 8, 2).unwrap());
    let a = tenant("a");
    let graph = runtime.create(&a, limits(), 0).unwrap();
    assert!(runtime.tenant_usage(&a).is_some());
    runtime.delete(&a, graph.id()).unwrap();
    drop(graph);
    assert!(runtime.tenant_usage(&a).is_none());
    // A new graph starts a fresh account.
    let _graph = runtime.create(&a, limits(), 0).unwrap();
    assert_eq!(runtime.tenant_usage(&a).unwrap().graphs, 1);
}

#[test]
fn quota_refusals_have_messages_and_usage_is_debuggable() {
    for message in [
        AdmitError::TenantQuota.to_string(),
        CreateError::TenantQuota.to_string(),
        LimitError::ZeroExecutingQuota.to_string(),
    ] {
        assert!(message.contains("quota"), "{message}");
    }
    assert_eq!(
        TenantQuotas::new(1, usize::MAX, 1).unwrap_err(),
        LimitError::TooManyPermits
    );
    let runtime = runtime(TenantQuotas::new(2, 4, 1).unwrap());
    let a = tenant("a");
    let _graph = runtime.create(&a, limits(), 0).unwrap();
    let usage = runtime.tenant_usage(&a).unwrap();
    assert_eq!(usage.quotas.max_pending_jobs(), 4);
    assert!(format!("{usage:?}").contains("graphs: 1"));
    assert!(format!("{runtime:?}").contains("tenants: 1"));
}
