//! The write gate and the source's cutover, driven step by step.

use knotrel_cluster::{
    ClusterNodeId, ControlPlane, DestinationStatus, Fault, GraphId, MemoryControlPlane,
};
use serde_json::json;

use super::*;
use crate::migration::test_support::*;

fn gates() -> Arc<Gates> {
    Arc::default()
}

#[test]
fn a_closed_gate_refuses_writes_until_it_opens() {
    let gates = gates();
    let now = Instant::now();
    let epoch = Epoch::new(1);
    // Writes are admitted, and a graph without writes keeps no entry.
    let ticket = gates.admit("g", now).unwrap();
    assert_eq!(gates.in_flight("g"), 1);
    drop(ticket);
    assert!(gates.graphs.lock().is_empty());

    // In the cutover, writes wait for the bound, at least one second.
    let deadline = now + Duration::from_secs(3);
    gates.begin("g", epoch, deadline).unwrap();
    assert_eq!(gates.admit("g", now).unwrap_err(), Duration::from_secs(3));
    assert_eq!(
        gates.admit("g", deadline).unwrap_err(),
        UNSETTLED_RETRY_AFTER
    );
    // A second start of the same move reports its status.
    assert_eq!(
        gates.begin("g", epoch, deadline),
        Err(SourceStatus::Draining)
    );
    let position = CutoverPosition(7);
    gates.record("g", epoch, SourceStatus::Cutover { position }, deadline);
    assert_eq!(
        gates.begin("g", epoch, deadline),
        Err(SourceStatus::Cutover { position })
    );
    // An unknown outcome keeps writes refused.
    gates.record("g", epoch, SourceStatus::Uncertain, deadline);
    assert_eq!(gates.admit("g", now).unwrap_err(), UNSETTLED_RETRY_AFTER);
    // After the commit the runtime refuses writes: the gate admits them.
    gates.record("g", epoch, SourceStatus::HandedOver, deadline);
    drop(gates.admit("g", now).unwrap());
    // Writes resume, and the entry goes once the last ticket is back.
    let ticket = gates.admit("g", now).unwrap();
    gates.record("g", epoch, SourceStatus::Resumed, deadline);
    assert_eq!(gates.graphs.lock().len(), 1);
    drop(ticket);
    assert!(gates.graphs.lock().is_empty());
    for status in [SourceStatus::Released, SourceStatus::Lost] {
        gates.record("g", epoch, status, deadline);
        assert!(gates.graphs.lock().is_empty());
    }
    // A move at another epoch starts afresh.
    gates.record("g", epoch, SourceStatus::Draining, deadline);
    gates.begin("g", Epoch::new(2), deadline).unwrap();
}

#[test]
fn a_cutover_is_stuck_once_its_bound_passed_or_its_outcome_is_unknown() {
    let gates = gates();
    let now = Instant::now();
    let epoch = Epoch::new(1);
    // Writes in flight are no cutover.
    let ticket = gates.admit("g", now).unwrap();
    assert!(!gates.stuck(now));
    // Within its bound a cutover is not stuck; from the bound on it is.
    let deadline = now + Duration::from_secs(5);
    gates.begin("g", epoch, deadline).unwrap();
    assert!(!gates.stuck(now));
    assert!(gates.stuck(deadline));
    let position = CutoverPosition(7);
    gates.record("g", epoch, SourceStatus::Cutover { position }, deadline);
    assert!(gates.stuck(deadline + Duration::from_millis(1)));
    // An unknown outcome is stuck at once, until the move ends.
    gates.record("g", epoch, SourceStatus::Uncertain, deadline);
    assert!(gates.stuck(now));
    // Handed over, the graph's writes go to its new owner.
    gates.record("g", epoch, SourceStatus::HandedOver, deadline);
    assert!(!gates.stuck(deadline));
    gates.record("g", epoch, SourceStatus::Resumed, deadline);
    assert!(!gates.stuck(deadline));
    drop(ticket);
    assert!(gates.graphs.lock().is_empty());
}

#[tokio::test]
async fn draining_waits_for_the_last_ticket() {
    let gates = gates();
    let now = Instant::now();
    let first = gates.admit("g", now).unwrap();
    let second = gates.admit("g", now).unwrap();
    gates.begin("g", Epoch::new(1), now).unwrap();
    let waiting = {
        let gates = Arc::clone(&gates);
        tokio::spawn(async move { gates.drained("g").await })
    };
    drop(first);
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());
    drop(second);
    waiting.await.unwrap();
    // An idle graph is drained at once.
    gates.drained("h").await;
}

/// The node's view of `id`: the runtime tenant, the cluster graph and the
/// graph's handle.
fn parts(
    node: &Node,
    id: &str,
) -> (
    knotrel_runtime::TenantId,
    GraphId,
    knotrel_runtime::GraphHandle<crate::service::GraphState>,
) {
    let handle = node
        .service
        .runtime()
        .get(
            &knotrel_runtime::TenantId::local_default(),
            &crate::graphs::graph_id(id).unwrap(),
        )
        .unwrap();
    (handle.tenant().clone(), GraphId::new(id).unwrap(), handle)
}

#[tokio::test]
async fn an_undelivered_or_unknown_position_is_settled_by_the_follow_task() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;

    // Not delivered: recorded again by the follow task.
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    let (tenant, _, handle) = parts(&n0, &id);
    let (mut dest, request) = begin(&n1, &id).await;
    n0.client.inject(Fault::Unavailable);
    let status = cut_over(
        &n0.service,
        &n0.exports,
        dest.record().clone(),
        tenant,
        Final::Log(handle),
    )
    .await;
    assert_eq!(status, SourceStatus::Draining);
    // The route answers the cutover's status meanwhile.
    let (code, body) = internal(
        &n0.internal,
        "POST",
        &format!("/internal/v1/transfers/{id}/cutover"),
        &presented_headers(&request),
    )
    .await;
    assert_eq!(code, axum::http::StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["code"], "transfer_unavailable");
    let position = CutoverPosition(1);
    eventually(async || {
        dest.observe(&n1.client).await.unwrap() == DestinationStatus::Cutover { position }
    })
    .await;
    dest.abort(&n1.client).await.unwrap();

    // Recorded, but the answer was lost: writes wait one second at a time.
    let id = create(&n0, json!({"mode": "durable"})).await;
    let (tenant, _, handle) = parts(&n0, &id);
    let (mut dest, _) = begin(&n1, &id).await;
    n0.client.inject(Fault::LostAnswer);
    let status = cut_over(
        &n0.service,
        &n0.exports,
        dest.record().clone(),
        tenant,
        Final::Log(handle),
    )
    .await;
    assert_eq!(status, SourceStatus::Uncertain);
    let (code, retry_after, _) = try_link(&n0, &id, 0).await;
    assert_eq!(code, axum::http::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(retry_after.as_deref(), Some("1"));
    let position = CutoverPosition(0);
    assert_eq!(
        dest.observe(&n1.client).await.unwrap(),
        DestinationStatus::Cutover { position }
    );
    dest.commit(&n1.client, position).await.unwrap();
    let graph = GraphId::new(&id).unwrap();
    eventually(async || n1.client.claim_of(graph.clone()).await.unwrap().is_none()).await;
}

#[tokio::test]
async fn only_the_source_of_a_copying_move_cuts_over() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let (tenant, _, handle) = parts(&n0, &id);
    let (dest, _) = begin(&n1, &id).await;
    let status = cut_over(
        &n1.service,
        &n1.exports,
        dest.record().clone(),
        tenant,
        Final::Log(handle),
    )
    .await;
    assert_eq!(status, SourceStatus::Lost);
}

#[tokio::test]
async fn the_claim_is_released_once_the_control_plane_answers() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let cluster = n0.service.cluster().unwrap();
    let id = create(&n0, json!({"mode": "durable"})).await;
    let (tenant, graph, handle) = parts(&n0, &id);
    let (mut dest, _) = begin(&n1, &id).await;
    // The cutover is recorded by hand, so no follow task runs.
    let n0_id = ClusterNodeId::new("n0").unwrap();
    let bound = CutoverBound::default();
    let mut source =
        SourceMove::suspend(dest.record().clone(), &n0_id, bound, cluster.now()).unwrap();
    let position = CutoverPosition(0);
    source
        .enter_cutover(&n0.client, position, cluster.now())
        .await
        .unwrap();
    dest.observe(&n1.client).await.unwrap();
    dest.commit(&n1.client, position).await.unwrap();
    source.reconcile(&n0.client, cluster.now()).await.unwrap();
    assert_eq!(source.status(), SourceStatus::HandedOver);

    let cutover = Cutover {
        service: n0.service.downgrade(),
        cluster: cluster.clone(),
        exports: Arc::clone(&n0.exports),
        tenant: tenant.clone(),
        graph: graph.clone(),
        epoch: source.record().value.epoch,
        last: Some(Final::Log(handle)),
    };
    let catalogued = || cluster.data_dir().catalog().snapshot().graph(&id).is_some();
    n0.client.set_reachable(false);
    assert!(!cutover.settle(&mut source).await);
    assert!(n0.client.claim_of(graph.clone()).await.is_err());
    // Until the claim is released the copy is kept, quarantined.
    assert!(catalogued());
    assert_eq!(cluster.capacity().kept_copies, 1);
    assert_eq!(cluster.capacity().graphs, 0);
    n0.client.set_reachable(true);
    assert!(n1.client.claim_of(graph.clone()).await.unwrap().is_some());
    assert!(cutover.settle(&mut source).await);
    // As the follow task does once it settled: its handle pins the graph.
    drop(cutover);
    assert!(n1.client.claim_of(graph).await.unwrap().is_none());
    // Released, the copy stays quarantined while the destination has not
    // claimed the graph: it may not have installed its own yet.
    tokio::time::sleep(FOLLOW_EVERY * 4).await;
    assert!(catalogued());
    assert_eq!(cluster.capacity().kept_copies, 1);
    // Then it is deleted: the new owner claimed the graph.
    let claimed = n1.cluster().take_over(&tenant, &mut dest).await.unwrap();
    assert_eq!(claimed, Some(Epoch::new(2)));
    eventually(async || !catalogued()).await;
    assert_eq!(cluster.capacity().kept_copies, 0);
    assert!(cluster.copies().is_empty());
}

#[tokio::test]
async fn a_handed_over_copy_is_not_deleted_once_the_service_is_gone() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let cluster = n0.service.cluster().unwrap().clone();
    let id = create(&n0, json!({"mode": "durable"})).await;
    let (tenant, graph, handle) = parts(&n0, &id);
    let gone = node(&plane, "n9").await.service.downgrade();
    assert!(gone.upgrade().is_none());
    let cutover = Cutover {
        service: gone,
        cluster,
        exports: Arc::clone(&n0.exports),
        tenant,
        graph,
        epoch: Epoch::new(1),
        last: Some(Final::Log(handle)),
    };
    cutover.remove_copy();
    tokio::task::yield_now().await;
    let tenant = knotrel_runtime::TenantId::local_default();
    assert!(n0.service.runtime().get(&tenant, &parse(&id)).is_ok());
}

/// `id` as a local graph identifier.
fn parse(id: &str) -> knotrel_runtime::GraphId {
    crate::graphs::graph_id(id).unwrap()
}

#[tokio::test]
async fn a_replace_waits_for_the_move_to_end() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let cluster = n0.service.cluster().unwrap();
    let id = create(&n0, json!({"mode": "durable"})).await;
    let graph = crate::graphs::graph_id(&id).unwrap();
    let status = |refused: Box<axum::response::Response>| refused.status();

    drop(admit_replace(cluster, &graph).await.unwrap());
    // While a move is open, copying included.
    let (mut dest, _) = begin(&n1, &id).await;
    let refused = admit_replace(cluster, &graph).await.unwrap_err();
    assert_eq!(status(refused), axum::http::StatusCode::SERVICE_UNAVAILABLE);
    dest.abort(&n1.client).await.unwrap();
    drop(admit_replace(cluster, &graph).await.unwrap());
    // During a cutover the gate refuses it first.
    cluster
        .gates()
        .begin(&id, Epoch::new(9), cluster.now() + Duration::from_secs(5))
        .unwrap();
    let refused = admit_replace(cluster, &graph).await.unwrap_err();
    assert_eq!(status(refused), axum::http::StatusCode::SERVICE_UNAVAILABLE);
    cluster
        .gates()
        .record(&id, Epoch::new(9), SourceStatus::Resumed, cluster.now());
    // Without the control plane nothing is replaced.
    n0.client.set_reachable(false);
    let refused = admit_replace(cluster, &graph).await.unwrap_err();
    n0.client.set_reachable(true);
    assert_eq!(status(refused), axum::http::StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn the_replace_route_answers_graph_moving_during_a_move() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let path = format!("/v1/graphs/{id}/replace");
    let body = json!({"backup_id": "b"});
    let (status, _) = post_json(&n0.app, &path, body.clone()).await;
    assert_ne!(status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
    let _move = begin(&n1, &id).await;
    let (status, body) = post_json(&n0.app, &path, body).await;
    assert_eq!(
        status,
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "{body}"
    );
    assert_eq!(body["code"], "graph_moving");
}
