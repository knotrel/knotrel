//! Fault injection on cluster nodes of one process (#161): a partitioned
//! control plane, a cutover bound that passes while the control plane is
//! unreachable, a copy from an earlier claim at restart, membership churn,
//! and delayed requests of an earlier move. Moves of the migration tests
//! and the cluster contract tests cover the other cases of the plan.
//!
//! Every test checks that no two nodes serve a graph, and that every
//! no-effect answer was truthful (see [`super::lost_lease_tests`]).

use axum::http::StatusCode;
use knotrel_cluster::{ClusterNodeId, ControlPlane, MemoryControlPlane, MigrationState};
use knotrel_runtime::LeaseClock;
use knotrel_storage::catalog::{GraphLifecycle, OwnershipStamp};
use serde_json::json;

use super::lost_lease_tests::{Ledger, Renewing, owner};
use super::tests::{graph, internal_url, prepared, root};
use super::*;
use crate::migration::recovery::Recovery;
use crate::migration::test_support::*;

/// Whether `node` has a local copy of `id` it serves.
fn serves(node: &Node, id: &str) -> bool {
    node.cluster()
        .serves(&knotrel_runtime::GraphId::parse(id).unwrap())
}

/// The nodes that serve `id`: at most one, always.
fn serving<'a>(nodes: &[&'a Node], id: &str) -> Vec<&'a Node> {
    let serving: Vec<_> = nodes
        .iter()
        .copied()
        .filter(|node| serves(node, id))
        .collect();
    assert!(serving.len() <= 1, "{id} is served by two nodes");
    serving
}

// ----- A partitioned control plane --------------------------------------------

#[tokio::test]
async fn a_partitioned_owner_serves_until_its_deadline_and_no_node_takes_its_graph() {
    let plane = MemoryControlPlane::new();
    let clock = TripClock::new();
    let build = Build {
        clock: Some(Arc::clone(&clock) as Arc<dyn LeaseClock>),
        ..Build::default()
    };
    let n1 = node_built(&plane, "n1", build).await;
    let n2 = node(&plane, "n2").await;
    keep_lease(&n2);
    let id = create(&n1, json!({"mode": "durable"})).await;
    let mut ledger = Ledger::default();

    // Cut off from the control plane, n1 cannot renew, and serves until its
    // lease deadline, which passes before the control plane's expiry.
    n1.client.set_reachable(false);
    assert!(n1.cluster().renew().await.is_err());
    let (status, body) = ledger.write(&n1, &id, "within-deadline").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    clock.arm(0);
    assert!(!n1.cluster().has_valid_lease());
    clock.disarm();
    let (status, body) = ledger.write(&n1, &id, "past-deadline").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "graph_owner_unavailable");
    // n2 still sees n1's claim: it sends the client there.
    let (status, body) = ledger.write(&n2, &id, "elsewhere").await;
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{body}");
    assert_eq!(serving(&[&n1, &n2], &id).len(), 0);

    // The control plane expires n1's lease: its claim goes, the graph has
    // no owner, and n2 cannot claim a graph the catalog gives to n1.
    for _ in 0..2 {
        n2.cluster().renew().await.unwrap();
        plane.advance(Duration::from_secs(6));
    }
    n2.cluster().renew().await.unwrap();
    assert!(
        plane
            .connect()
            .claim_of(graph(&id))
            .await
            .unwrap()
            .is_none()
    );
    let (status, body) = ledger.write(&n2, &id, "no-owner").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "graph_owner_unavailable");
    let tenant = knotrel_runtime::TenantId::local_default();
    let refused = n2
        .cluster()
        .claim(&tenant, &graph(&id), knotrel_cluster::Epoch::new(1))
        .await;
    assert!(refused.is_err(), "{refused:?}");
    assert_eq!(owner(&n2, &id).await, ("n1".into(), 1));

    // Healed, n1 learns that its lease is gone, joins again and claims the
    // next epoch with the data it had.
    n1.client.set_reachable(true);
    n1.cluster().renew().await.unwrap();
    assert!(!n1.cluster().has_valid_lease());
    n1.cluster().join().await.unwrap();
    assert_eq!(owner(&n2, &id).await, ("n1".into(), 2));
    assert_eq!(serving(&[&n1, &n2], &id).len(), 1);
    ledger.check(&n1, &id).await;
}

// ----- A cutover bound passing while the control plane is unreachable ------------

/// The cutover bound of [`source`]: long enough that it does not pass
/// before a test cuts the source off from the control plane, even on a
/// slow runner, short enough to wait for it to pass several times.
const UNREACHABLE_BOUND: Duration = Duration::from_secs(1);

/// A source with a short cutover bound, serving its internal routes.
fn source() -> Build {
    Build {
        settings: Some(Box::new(|settings: crate::ClusterSettings| {
            settings.with_cutover_timeout(UNREACHABLE_BOUND).unwrap()
        })),
        listening: true,
        ..Build::default()
    }
}

#[tokio::test]
async fn a_bound_passing_while_the_control_plane_is_unreachable_keeps_writes_suspended() {
    let plane = MemoryControlPlane::new();
    let n0 = node_built(&plane, "n0", source()).await;
    let n1 = node(&plane, "n1").await;
    let _renewing = (Renewing::start(&n0), Renewing::start(&n1));
    let inspector = plane.connect();
    let (graphs, root) = (Graphs::new(&n1.config), root(&n1));
    // The destination commits meanwhile, or not.
    for committed in [false, true] {
        let id = create(&n0, json!({"mode": "durable"})).await;
        let mut ledger = Ledger::default();
        ledger.write(&n0, &id, "before").await;
        let this = prepared(&n1, &graphs, &id, &root).await;
        let (mut mv, request) = begin(&n1, &id).await;
        let peer = Arc::new(
            HttpPeer::new(
                &crate::internal::InternalClient::plain(),
                &internal_url(&n1).await,
                request,
            )
            .unwrap(),
        );
        let mut copy = this
            .catch_up(&mv, Arc::clone(&peer) as Arc<dyn TransferPeer>)
            .await
            .unwrap();
        let position = this.cut_over(&mut mv, &peer).await.unwrap();
        // The source cannot reach the control plane from the start of its
        // cutover, before its bound can pass (on a slow runner, finishing
        // the copy alone can take longer than the bound).
        n0.client.set_reachable(false);
        copy.finish(CommitPosition::new(position.0)).await.unwrap();
        drop(copy);
        if committed {
            this.commit(&mut mv, position).await.unwrap();
        }

        // The bound passes several times over: the source cannot learn
        // whether the move committed, so its writes stay suspended, and
        // nobody takes the graph.
        tokio::time::sleep(UNREACHABLE_BOUND * 5 / 2).await;
        for node in [&n0, &n1] {
            let (status, body) = ledger.write(node, &id, "unreachable").await;
            assert_ne!(status, StatusCode::OK, "{body}");
        }
        let (status, body) = ledger.write(&n0, &id, "unreachable").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["code"], "graph_moving");
        let claim = inspector.claim_of(graph(&id)).await.unwrap().unwrap();
        assert_eq!(claim.value.owner.as_str(), "n0");
        let record = inspector.migration(graph(&id)).await.unwrap().unwrap();
        let expected = if committed {
            MigrationState::Committed { position }
        } else {
            MigrationState::Cutover { position }
        };
        assert_eq!(record.value.state, expected);
        // The source still serves reads, the destination nothing.
        assert!(!serves(&n1, &id));

        // Reachable again, the source learns the outcome.
        n0.client.set_reachable(true);
        if committed {
            // It hands the graph over: the destination claims e + 1.
            assert_eq!(this.take_over(&mut mv).await.unwrap(), Epoch::new(2));
            // The source stops serving once it learns the commit.
            eventually(async || !serves(&n0, &id)).await;
            assert_eq!(owner(&n1, &id).await, ("n1".into(), 2));
            ledger.check(&n1, &id).await;
        } else {
            // It aborts, the bound being past, and serves writes again.
            eventually(async || {
                let record = inspector.migration(graph(&id)).await.unwrap();
                record.is_some_and(|record| record.value.state == MigrationState::Aborted)
            })
            .await;
            let error = this.commit(&mut mv, position).await.unwrap_err();
            assert!(matches!(error, MoveError::Ended), "{error}");
            this.give_up(&mut mv, error).await;
            assert!(!copy_dir(&root, &id).exists());
            eventually(async || ledger.write(&n0, &id, "resumed").await.0 == StatusCode::OK).await;
            assert_eq!(owner(&n1, &id).await, ("n0".into(), 1));
            ledger.check(&n0, &id).await;
        }
        assert_eq!(serving(&[&n0, &n1], &id).len(), 1);
    }
}

// ----- A copy from an earlier claim ----------------------------------------------

/// Runs recovery rounds on `node` until nothing is left.
async fn recover(node: &Node) {
    let graphs = Graphs::new(&node.config);
    let mut recovery = Recovery::scan(&graphs);
    for _ in 0..50 {
        if recovery.round(&node.service, &graphs).await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("recovery did not finish: {recovery:?}");
}

/// The local lifecycle of `id` on `node`.
fn lifecycle(node: &Node, id: &str) -> Option<GraphLifecycle> {
    let catalog = node.config.persistence().unwrap().catalog().snapshot();
    catalog.graph(id).map(|entry| entry.lifecycle)
}

#[tokio::test]
async fn a_copy_from_an_earlier_claim_is_quarantined_at_restart() {
    let plane = MemoryControlPlane::new();
    let mut n1 = Process::start(&plane, "n1", Build::default).await;
    let id = create(n1.node(), json!({"mode": "durable"})).await;
    link(n1.node(), &id, 0).await;
    // A restart claims epoch 2, after recording it.
    n1.crash().await;
    n1.restart().await;
    recover(n1.node()).await;
    assert_eq!(owner(n1.node(), &id).await, ("n1".into(), 2));
    {
        // The data directory goes back to a copy taken at epoch 1 (a
        // restored backup of it, for example).
        let persistence = n1.node().config.persistence().unwrap();
        let mut txn = persistence.catalog().transaction();
        let local = knotrel_runtime::GraphId::parse(&id).unwrap();
        let stamp = OwnershipStamp {
            node: "n1".into(),
            epoch: 1,
        };
        txn.publish_ownership(&local, stamp).unwrap();
    }
    n1.crash().await;
    n1.restart().await;
    let node = n1.node();
    recover(node).await;
    // The catalog gave epoch 2 to another copy: this one is never served.
    assert_eq!(lifecycle(node, &id), Some(GraphLifecycle::Quarantined));
    assert!(node.client.claim_of(graph(&id)).await.unwrap().is_none());
    assert_eq!(owner(node, &id).await, ("n1".into(), 2));
    assert_ne!(try_link(node, &id, 10).await.0, StatusCode::OK);
    assert!(!serves(node, &id));
}

// ----- Membership churn ----------------------------------------------------------

#[tokio::test]
async fn membership_churn_keeps_one_owner_per_graph_and_every_write() {
    let plane = MemoryControlPlane::new();
    let nodes = [
        node(&plane, "n1").await,
        node(&plane, "n2").await,
        node(&plane, "n3").await,
    ];
    let all: Vec<&Node> = nodes.iter().collect();
    // The nodes renew their leases as their background tasks would: the
    // creations and durable writes of a round take longer than an
    // unrenewed lease lasts (about nine seconds) on a slow runner. Only
    // the node that leaves stops renewing, until it comes back.
    let mut renewing: Vec<_> = nodes.iter().map(keep_lease).collect();
    let mut graphs = Vec::new();
    let mut ledgers: std::collections::BTreeMap<String, Ledger> = Default::default();
    for round in 0..6 {
        // Each round a node leaves: its lease expires while the others
        // renew. A graph is created on each node first, and written to.
        for node in &nodes {
            let id = create(node, json!({"mode": "durable"})).await;
            graphs.push((id, node.cluster().node_id().as_str().to_owned()));
        }
        for (n, (id, home)) in graphs.iter().enumerate() {
            let owner = all
                .iter()
                .find(|node| node.cluster().node_id().as_str() == home)
                .unwrap();
            let ledger = ledgers.entry(id.clone()).or_default();
            let (status, body) = ledger.write(owner, id, &format!("w-{round}-{n}")).await;
            assert_eq!(status, StatusCode::OK, "{body}");
        }
        let gone = &nodes[round % nodes.len()];
        let renewal = &mut renewing[round % nodes.len()];
        renewal.abort();
        let _ = renewal.await;
        let staying: Vec<_> = all
            .iter()
            .copied()
            .filter(|n| !std::ptr::eq(*n, gone))
            .collect();
        for _ in 0..2 {
            for node in &staying {
                node.cluster().renew().await.unwrap();
            }
            plane.advance(Duration::from_secs(6));
        }
        for node in &all {
            node.cluster().renew().await.unwrap();
        }
        assert!(!gone.cluster().has_valid_lease());
        let gone_name = gone.cluster().node_id().as_str().to_owned();
        assert!(
            plane
                .connect()
                .node(ClusterNodeId::new(&gone_name).unwrap())
                .await
                .unwrap()
                .is_none()
        );
        // Its graphs have no owner meanwhile; the others are unaffected.
        for (n, (id, home)) in graphs.iter().enumerate() {
            let key = format!("x-{round}-{n}");
            let ledger = ledgers.entry(id.clone()).or_default();
            let (status, body) = ledger.write(staying[0], id, &key).await;
            if *home == gone_name {
                assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
                assert_eq!(body["code"], "graph_owner_unavailable");
                assert!(serving(&all, id).is_empty());
            } else {
                assert_eq!(serving(&all, id).len(), 1);
            }
        }
        // A creation lands on a node that is there.
        let placed = create(staying[1], json!({"mode": "durable"})).await;
        let (placed_owner, _) = owner(staying[1], &placed).await;
        assert_ne!(placed_owner, gone_name);
        graphs.push((placed, placed_owner));
        // The node comes back and serves its graphs at the next epoch.
        gone.cluster().join().await.unwrap();
        renewing[round % nodes.len()] = keep_lease(gone);
    }
    for (id, home) in &graphs {
        let served = serving(&all, id);
        assert_eq!(served.len(), 1, "{id}");
        assert_eq!(served[0].cluster().node_id().as_str(), home);
    }
    // Each write applied once, and each no-effect answer was truthful.
    for (id, home) in &graphs {
        let owner = all
            .iter()
            .find(|node| node.cluster().node_id().as_str() == home)
            .unwrap();
        ledgers
            .entry(id.clone())
            .or_default()
            .check(owner, id)
            .await;
    }
}

// ----- Delayed requests of an earlier move ------------------------------------------

#[tokio::test]
async fn delayed_requests_of_an_ended_move_are_refused() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    let path = format!("/internal/v1/transfers/{id}");
    // A first move is opened, then aborted; a second one is opened.
    let (mut first, old) = begin(&n1, &id).await;
    let (status, body) = internal(&n0.internal, "POST", &path, &presented_headers(&old)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    first.abort(&n1.client).await.unwrap();
    first.clear(&n1.client).await.unwrap();
    let (_second, new) = begin(&n1, &id).await;
    assert_eq!(new.epoch, old.epoch);
    assert_ne!(new.token, old.token);

    // Requests of the first move arrive late. Neither its opening nor its
    // cutover is accepted: the source keeps admitting writes.
    let headers = presented_headers(&old);
    for route in [format!("{path}/cutover"), path.clone()] {
        let (status, body) = internal(&n0.internal, "POST", &route, &headers).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{route}: {body}");
        assert_eq!(body["error"]["code"], "transfer_refused");
    }
    assert_eq!(try_link(&n0, &id, 2).await.0, StatusCode::OK);
    // A request at an epoch the graph is not at is refused too.
    let mut stale = new.clone();
    stale.epoch = knotrel_cluster::Epoch::new(new.epoch.get() + 1);
    let (status, _) = internal(&n0.internal, "POST", &path, &presented_headers(&stale)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // Once the second move's export is open, the first move's reads are
    // refused as well.
    let (status, body) = internal(&n0.internal, "POST", &path, &presented_headers(&new)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    for route in [
        format!("{path}/checkpoint"),
        format!("{path}/records?after=0"),
    ] {
        let (status, body) = internal(&n0.internal, "GET", &route, &headers).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{route}: {body}");
    }
    let (status, body) = internal(
        &n0.internal,
        "GET",
        &format!("{path}/checkpoint"),
        &presented_headers(&new),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

// ----- A creation deleted before its owner confirms ----------------------------------

/// Places a durable creation of `id` on `owner` as another node's
/// placement does: a `loading` entry naming it, with a reservation.
async fn placed(plane: &MemoryControlPlane, owner: &str, id: &str) {
    let client = plane.connect();
    let owner = ClusterNodeId::new(owner).unwrap();
    let registration = client.node(owner.clone()).await.unwrap().unwrap();
    let record = knotrel_runtime::GraphRecord::new(1)
        .with_engine("compact-bfs")
        .and_then(|record| record.with_mode(crate::durable::MODE))
        .and_then(|record| record.with_persistence("wal"))
        .unwrap();
    client
        .create_graph(knotrel_cluster::NewGraph {
            graph: graph(id),
            tenant: knotrel_cluster::TenantId::local_default(),
            record: crate::cluster::encode_record(&record, knotrel_runtime::Residency::Resident),
            owner,
            creation: None,
            tenant_max_graphs: None,
            reservation: knotrel_cluster::ReservationRequest {
                bytes: 0,
                registration: registration.revision,
                room: knotrel_cluster::Room::UNBOUNDED,
            },
            now_ms: 0,
        })
        .await
        .unwrap();
}

/// Marks `id` deleting, as a client's deletion on any node does.
async fn mark_deleting(plane: &MemoryControlPlane, id: &str) {
    let client = plane.connect();
    let entry = client.graph(graph(id)).await.unwrap().unwrap();
    client
        .mark_deleting(graph(id), entry.revision)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_creation_deleted_before_its_owner_confirms_is_never_finished() {
    const BEFORE_CLAIM: &str = "g_00000000-0000-4000-8000-0000000000a1";
    const BEFORE_CONFIRM: &str = "g_00000000-0000-4000-8000-0000000000a2";
    let plane = MemoryControlPlane::new();
    let script = Arc::new(crate::scripted_plane::ScriptedPlane::new(plane.connect()));
    let build = Build {
        plane: Some(Arc::clone(&script) as Arc<dyn ControlPlane>),
        background: true,
        ..Build::default()
    };
    let n2 = node_built(&plane, "n2", build).await;
    let graphs = Arc::new(Graphs::new(&n2.config));
    let inspector = plane.connect();
    let state = async |id: &str| {
        let entry = inspector.graph(graph(id)).await.unwrap();
        entry.map(|entry| entry.value.state)
    };
    let local = |id: &str| {
        let tenant = knotrel_runtime::TenantId::local_default();
        let id = knotrel_runtime::GraphId::parse(id).unwrap();
        n2.service.runtime().get(&tenant, &id).is_ok()
    };

    // Deleted before the owner claims it: the owner creates nothing.
    placed(&plane, "n2", BEFORE_CLAIM).await;
    mark_deleting(&plane, BEFORE_CLAIM).await;
    crate::graphs::finish_cluster_creation(&n2.service, &graphs, graph(BEFORE_CLAIM)).await;
    assert!(!local(BEFORE_CLAIM));
    assert_ne!(
        state(BEFORE_CLAIM).await,
        Some(knotrel_cluster::GraphState::Active)
    );
    assert!(
        inspector
            .claim_of(graph(BEFORE_CLAIM))
            .await
            .unwrap()
            .is_none()
    );

    // Deleted after the owner claimed it and created its copy, before the
    // confirmation (which fails here, as if the deletion came first): the
    // owner completes the deletion, and the creation is never finished.
    placed(&plane, "n2", BEFORE_CONFIRM).await;
    script.fail(
        "activate_graph",
        knotrel_cluster::ControlPlaneError::Unavailable("scripted".into()),
        1,
    );
    crate::graphs::finish_cluster_creation(&n2.service, &graphs, graph(BEFORE_CONFIRM)).await;
    assert!(local(BEFORE_CONFIRM));
    assert_eq!(
        state(BEFORE_CONFIRM).await,
        Some(knotrel_cluster::GraphState::Loading)
    );
    mark_deleting(&plane, BEFORE_CONFIRM).await;
    let activated = n2
        .cluster()
        .confirm(graph(BEFORE_CONFIRM), knotrel_cluster::Epoch::new(1))
        .await;
    assert!(activated.is_err(), "{activated:?}");
    eventually(async || state(BEFORE_CONFIRM).await.is_none() && !local(BEFORE_CONFIRM)).await;
    crate::graphs::finish_cluster_creation(&n2.service, &graphs, graph(BEFORE_CONFIRM)).await;
    assert!(!local(BEFORE_CONFIRM));
    for id in [BEFORE_CLAIM, BEFORE_CONFIRM] {
        let reply = stats(&n2, id).await;
        assert_eq!(reply.status, StatusCode::NOT_FOUND, "{}", reply.body);
    }
}

// ----- Another tenant's graph on a node that does not own it ------------------------

/// A node whose clients authenticate through a gateway (tenant, subject and
/// roles in headers).
fn gateway() -> Build {
    Build {
        server: Some(Box::new(|config: crate::ServerConfig| {
            config.with_authentication(crate::auth::Authentication::gateway_identity(
                crate::auth::GatewayIdentity::new(),
            ))
        })),
        ..Build::default()
    }
}

/// `method path` on `node` as a client of `tenant` with every role: its
/// status and body.
async fn as_tenant(
    node: &Node,
    tenant: &str,
    method: &str,
    path: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    use axum::body::{Body, to_bytes};
    use tower::ServiceExt;
    let roles = "probe,metrics,read,inspect,mutate,feeder-control,feeder-data,import,graph-admin,tenant-admin";
    let request = axum::http::Request::builder()
        .method(method)
        .uri(path)
        .header("x-knotrel-auth-subject", "client")
        .header("x-knotrel-auth-tenant", tenant)
        .header("x-knotrel-auth-roles", roles);
    let request = match body {
        Some(body) => request
            .header("content-type", "application/json")
            .body(Body::from(body.to_string())),
        None => request.body(Body::empty()),
    }
    .unwrap();
    let response = node.app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap_or_default())
}

/// What a client of `tenant` is told about graph `id` on `node`, on a data
/// route and on the resource routes.
async fn answers(node: &Node, tenant: &str, id: &str) -> Vec<(StatusCode, serde_json::Value)> {
    let link = json!({"op": "link", "source": "1", "target": "2"});
    let mut seen = Vec::new();
    for (method, path, body) in [
        ("POST", format!("/v1/graphs/{id}/operations"), Some(link)),
        ("GET", format!("/v1/graphs/{id}/stats"), None),
        ("GET", format!("/v1/graphs/{id}"), None),
        ("DELETE", format!("/v1/graphs/{id}"), None),
    ] {
        seen.push(as_tenant(node, tenant, method, &path, body).await);
    }
    seen
}

/// Every answer is 404 `graph_not_found`, with nothing about an owner.
fn all_not_found(seen: &[(StatusCode, serde_json::Value)]) {
    for (status, body) in seen {
        assert_eq!(*status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(body["code"], "graph_not_found", "{body}");
        assert!(body.get("owner").is_none(), "{body}");
    }
}

#[tokio::test]
async fn another_tenants_graph_is_not_found_on_a_node_that_does_not_own_it() {
    let plane = MemoryControlPlane::new();
    let n1 = node_built(&plane, "n1", gateway()).await;
    let n2 = node_built(&plane, "n2", gateway()).await;
    let n3 = node_built(&plane, "n3", gateway()).await;
    let (status, body) = as_tenant(
        &n1,
        "acme",
        "POST",
        "/v1/graphs",
        Some(json!({"mode": "durable"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let id = body["id"].as_str().unwrap().to_owned();
    let unknown = "g_00000000-0000-4000-8000-0000000000ff";

    // The owner is elsewhere: its tenant gets the hint, another tenant the
    // answer of a graph that does not exist, on the owner too.
    let (status, body) =
        as_tenant(&n2, "acme", "GET", &format!("/v1/graphs/{id}/stats"), None).await;
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{body}");
    assert_eq!(body["owner"]["node"], "n1");
    let missing = answers(&n2, "other", unknown).await;
    all_not_found(&missing);
    for node in [&n2, &n1] {
        let seen = answers(node, "other", &id).await;
        all_not_found(&seen);
        assert_eq!(seen[0].1, missing[0].1, "the same body as an unknown graph");
    }

    // A committed move to n3 that n3 has not claimed yet: 503 graph_moving
    // for the tenant, 404 for another.
    let client = plane.connect();
    let record = client
        .begin_migration(knotrel_cluster::NewMigration {
            graph: graph(&id),
            source: ClusterNodeId::new("n1").unwrap(),
            destination: ClusterNodeId::new("n3").unwrap(),
            token: knotrel_cluster::TransferToken::generate().unwrap(),
        })
        .await
        .unwrap();
    let position = knotrel_cluster::CutoverPosition(0);
    let record = client
        .enter_cutover(graph(&id), record.revision, position)
        .await
        .unwrap();
    client
        .commit_migration(graph(&id), record.revision)
        .await
        .unwrap();
    let (status, body) =
        as_tenant(&n3, "acme", "GET", &format!("/v1/graphs/{id}/stats"), None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "graph_moving");
    all_not_found(&answers(&n3, "other", &id).await);

    // No live owner: 503 graph_owner_unavailable for the tenant, 404 for
    // another.
    for _ in 0..2 {
        n2.cluster().renew().await.unwrap();
        plane.advance(Duration::from_secs(6));
    }
    n2.cluster().renew().await.unwrap();
    n1.cluster().renew().await.unwrap();
    assert!(!n1.cluster().has_valid_lease());
    let (status, body) =
        as_tenant(&n2, "acme", "GET", &format!("/v1/graphs/{id}/stats"), None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "graph_owner_unavailable");
    all_not_found(&answers(&n2, "other", &id).await);
    // Nothing another tenant sent changed the graph.
    assert!(client.graph(graph(&id)).await.unwrap().is_some());
}
