//! The etcd control plane against a real etcd with TLS client certificates.
//!
//! These tests run only when `KNOTREL_TEST_ETCD_ENDPOINTS` (comma-separated
//! `https://` URLs), `KNOTREL_TEST_ETCD_CA`, `KNOTREL_TEST_ETCD_CERT` and
//! `KNOTREL_TEST_ETCD_KEY` are set; otherwise each test returns at once.
//! With `KNOTREL_TEST_ETCD_REQUIRED=1` a missing setting fails instead. Each
//! test works under a key prefix of its own, so they run in parallel and
//! leave the rest of the store alone.
//!
//! The preconditions themselves are tested on the in-memory control plane,
//! which shares their code; these tests check the etcd encoding, the
//! guarded transactions, leases and watches.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use knotrel_cluster::{
    Change, ClaimRequest, ClusterNodeId, Conflict, ControlPlane, ControlPlaneError, CreateOutcome,
    CreationKey, CreationRequest, CutoverPosition, Drain, EtcdConfig, EtcdControlPlane, GraphId,
    GraphState, LeaseId, LeaseTtl, MigrationState, MoveRequestState, NewGraph, NewMigration,
    NewMoveRequest, NodeRegistration, RequestDigest, ReservationRequest, Revision, Room, TenantId,
    TransferRequest, TransferToken, WatchScope,
};

const NOW: u64 = 1_700_000_000_000;

fn setting(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// A client under a fresh prefix, or `None` when no etcd is configured.
fn plane(test: &str) -> Option<EtcdControlPlane> {
    let endpoints = setting("KNOTREL_TEST_ETCD_ENDPOINTS");
    let ca = setting("KNOTREL_TEST_ETCD_CA");
    let cert = setting("KNOTREL_TEST_ETCD_CERT");
    let key = setting("KNOTREL_TEST_ETCD_KEY");
    let (Some(endpoints), Some(ca), Some(cert), Some(key)) = (endpoints, ca, cert, key) else {
        assert!(
            setting("KNOTREL_TEST_ETCD_REQUIRED").is_none(),
            "KNOTREL_TEST_ETCD_REQUIRED is set but the etcd settings are missing"
        );
        eprintln!("skipping {test}: no etcd configured");
        return None;
    };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let mut config = EtcdConfig::new(
        endpoints.split(',').map(str::to_owned).collect(),
        ca,
        cert,
        key,
    );
    config.prefix = format!("/knotrel-test/{test}-{nanos}/");
    Some(EtcdControlPlane::connect(config).expect("valid etcd settings"))
}

fn node(id: &str) -> ClusterNodeId {
    ClusterNodeId::new(id).unwrap()
}

fn graph(id: &str) -> GraphId {
    GraphId::new(id).unwrap()
}

fn acme() -> TenantId {
    TenantId::named("acme").unwrap()
}

fn conflict_of<T: std::fmt::Debug>(result: Result<T, ControlPlaneError>) -> Conflict {
    match result {
        Err(ControlPlaneError::Conflict(conflict)) => conflict,
        other => panic!("expected a conflict, got {other:?}"),
    }
}

async fn join(cp: &EtcdControlPlane, id: &str, ttl: u64) -> (ClusterNodeId, LeaseId) {
    let id = node(id);
    let lease = cp
        .grant_lease(LeaseTtl::from_secs(ttl).unwrap())
        .await
        .unwrap()
        .lease;
    cp.register_node(NodeRegistration {
        node: id.clone(),
        lease,
        client_url: format!("https://{id}.example:8080"),
        internal_url: format!("http://{id}.internal:9090"),
        advertised: "{\"memory\":1}".into(),
    })
    .await
    .unwrap();
    (id, lease)
}

/// A creation on `owner`, reserving room without a bound at the owner's
/// current registration.
async fn new_graph(cp: &EtcdControlPlane, id: &GraphId, owner: &ClusterNodeId) -> NewGraph {
    let registration = cp
        .node(owner.clone())
        .await
        .unwrap()
        .expect("the owner is registered");
    NewGraph {
        graph: id.clone(),
        tenant: acme(),
        record: "{\"name\":\"g\"}".into(),
        owner: owner.clone(),
        creation: None,
        tenant_max_graphs: None,
        reservation: ReservationRequest {
            bytes: 1,
            registration: registration.revision,
            room: Room::UNBOUNDED,
        },
        replica_set: None,
        now_ms: NOW,
    }
}

fn claim_request(id: &GraphId, node: &ClusterNodeId, lease: LeaseId, epoch: u64) -> ClaimRequest {
    ClaimRequest {
        graph: id.clone(),
        node: node.clone(),
        lease,
        expected_epoch: knotrel_cluster::Epoch::new(epoch),
    }
}

#[tokio::test]
async fn leases_and_registrations() {
    let Some(cp) = plane("leases") else { return };
    let (n1, lease) = join(&cp, "n1", 30).await;
    assert!(cp.keep_alive(lease).await.unwrap().as_secs() > 0);
    let registration = cp.node(n1.clone()).await.unwrap().unwrap();
    assert_eq!(registration.value.lease, lease);
    assert_eq!(registration.value.advertised, "{\"memory\":1}");
    assert_eq!(cp.nodes().await.unwrap().len(), 1);
    // The creation revision (ADR 0033 decision 3) survives an update.
    let created = cp.nodes_with_creation().await.unwrap()[0].1.unwrap();
    assert!(created <= registration.revision);
    let mut updated = registration.value.clone();
    updated.advertised = "{\"memory\":2}".into();
    let update = cp.register_node(updated).await.unwrap();
    assert!(update.revision > created);
    let (now, again) = cp.nodes_with_creation().await.unwrap().remove(0);
    assert_eq!(again, Some(created));
    assert_eq!(now.revision, update.revision);
    let registration = now;

    // Another lease cannot take the registration while the first lives.
    let other = cp
        .grant_lease(LeaseTtl::from_secs(30).unwrap())
        .await
        .unwrap()
        .lease;
    let mut stolen = registration.value.clone();
    stolen.lease = other;
    assert_eq!(
        conflict_of(cp.register_node(stolen).await),
        Conflict::NodeRegistered { lease }
    );

    // Revoking the lease removes the registration; revoking twice is fine.
    cp.revoke_lease(lease).await.unwrap();
    cp.revoke_lease(lease).await.unwrap();
    assert!(cp.node(n1).await.unwrap().is_none());
    assert_eq!(
        conflict_of(cp.keep_alive(lease).await),
        Conflict::LeaseNotFound { lease }
    );
    cp.revoke_lease(other).await.unwrap();
}

#[tokio::test]
async fn graph_lifecycle_and_claims() {
    let Some(cp) = plane("lifecycle") else { return };
    let (n1, l1) = join(&cp, "n1", 30).await;
    let (n2, l2) = join(&cp, "n2", 30).await;
    let id = graph("orders");

    let mut request = new_graph(&cp, &id, &n1).await;
    request.creation = Some(CreationRequest {
        key: CreationKey::new("key-1").unwrap(),
        digest: RequestDigest::new("d1").unwrap(),
    });
    let CreateOutcome::Created(entry) = cp.create_graph(request.clone()).await.unwrap() else {
        panic!("expected Created");
    };
    assert_eq!(entry.value.state, GraphState::Loading);
    assert!(matches!(
        cp.create_graph(request).await.unwrap(),
        CreateOutcome::Replay(replayed) if replayed.value.graph == id
    ));
    assert_eq!(
        conflict_of(cp.create_graph(new_graph(&cp, &id, &n1).await).await),
        Conflict::GraphExists
    );

    let claim = cp.claim(claim_request(&id, &n1, l1, 0)).await.unwrap();
    assert_eq!(claim.value.epoch.get(), 1);
    assert_eq!(
        cp.claim_of(id.clone()).await.unwrap().unwrap().value.lease,
        l1
    );
    // Another node may not take a graph whose owner still holds its claim.
    assert!(matches!(
        conflict_of(cp.claim(claim_request(&id, &n2, l2, 1)).await),
        Conflict::NotOwner { .. }
    ));
    assert!(matches!(
        conflict_of(cp.adopt(claim_request(&id, &n2, l2, 1), n1.clone()).await),
        Conflict::ClaimHeld { .. }
    ));
    let active = cp
        .activate_graph(id.clone(), n1.clone(), claim.value.epoch)
        .await
        .unwrap();
    assert_eq!(active.value.state, GraphState::Active);

    // When the owner's lease ends, etcd removes the claim and another node
    // adopts the graph at the next epoch.
    cp.revoke_lease(l1).await.unwrap();
    assert!(cp.claim_of(id.clone()).await.unwrap().is_none());
    assert_eq!(
        conflict_of(cp.claim(claim_request(&id, &n1, l1, 1)).await),
        Conflict::LeaseNotFound { lease: l1 }
    );
    let adopted = cp
        .adopt(claim_request(&id, &n2, l2, 1), n1.clone())
        .await
        .unwrap();
    assert_eq!(adopted.value.epoch.get(), 2);
    // Releasing and claiming again takes the next epoch.
    cp.release(id.clone(), n2.clone(), adopted.value.epoch)
        .await
        .unwrap();
    assert!(cp.claim_of(id.clone()).await.unwrap().is_none());
    let reclaimed = cp.claim(claim_request(&id, &n2, l2, 2)).await.unwrap();
    assert_eq!(reclaimed.value.epoch.get(), 3);
    let entry = cp.graph(id.clone()).await.unwrap().unwrap();
    assert_eq!(entry.value.owner, n2);

    let entry = cp
        .update_record(id.clone(), entry.revision, "{\"name\":\"h\"}".into())
        .await
        .unwrap();
    assert_eq!(
        conflict_of(
            cp.update_record(id.clone(), Revision::new(1), String::new())
                .await
        ),
        Conflict::RevisionMismatch {
            current: Some(entry.revision)
        }
    );
    let deleting = cp.mark_deleting(id.clone(), entry.revision).await.unwrap();
    cp.remove_graph(id.clone(), deleting.revision, n2.clone())
        .await
        .unwrap();
    assert!(cp.graph(id.clone()).await.unwrap().is_none());
    assert!(cp.claim_of(id.clone()).await.unwrap().is_none());

    // The creation key now reports the deletion.
    let mut again = new_graph(&cp, &graph("orders-2"), &n2).await;
    again.creation = Some(CreationRequest {
        key: CreationKey::new("key-1").unwrap(),
        digest: RequestDigest::new("d1").unwrap(),
    });
    assert!(matches!(
        cp.create_graph(again).await.unwrap(),
        CreateOutcome::Deleted { graph } if graph == id
    ));
    cp.revoke_lease(l2).await.unwrap();
}

#[tokio::test]
async fn concurrent_claims_have_one_winner() {
    let Some(cp) = plane("race") else { return };
    let cp = Arc::new(cp);
    let id = graph("contended");
    let mut nodes = Vec::new();
    for index in 0..6 {
        nodes.push(join(&cp, &format!("n{index}"), 30).await);
    }
    cp.create_graph(new_graph(&cp, &id, &nodes[0].0).await)
        .await
        .unwrap();
    let tasks: Vec<_> = nodes
        .iter()
        .map(|(node, lease)| {
            let cp = Arc::clone(&cp);
            let request = claim_request(&id, node, *lease, 0);
            let previous = nodes[0].0.clone();
            tokio::spawn(async move { cp.adopt(request, previous).await })
        })
        .collect();
    let mut winners = 0;
    for task in tasks {
        match task.await.unwrap() {
            Ok(claim) => {
                assert_eq!(claim.value.epoch.get(), 1);
                winners += 1;
            }
            Err(ControlPlaneError::Conflict(_)) => {}
            Err(other) => panic!("unexpected error {other}"),
        }
    }
    assert_eq!(winners, 1);
    for (_, lease) in nodes {
        cp.revoke_lease(lease).await.unwrap();
    }
}

#[tokio::test]
async fn reservations_follow_creations_until_confirmed_or_removed() {
    let Some(cp) = plane("reservations") else {
        return;
    };
    let (n1, l1) = join(&cp, "n1", 30).await;
    let (n2, l2) = join(&cp, "n2", 30).await;
    let held = |node: &ClusterNodeId| {
        let cp = &cp;
        let node = node.clone();
        async move {
            cp.reservations(node)
                .await
                .unwrap()
                .into_iter()
                .map(|reservation| reservation.graph.as_str().to_owned())
                .collect::<Vec<_>>()
        }
    };
    let mut bounded = new_graph(&cp, &graph("g_b"), &n1).await;
    bounded.reservation.room = Room {
        graphs: Some(2),
        bytes: None,
    };
    cp.create_graph(bounded.clone()).await.unwrap();
    let mut second = bounded.clone();
    second.graph = graph("g_a");
    cp.create_graph(second).await.unwrap();
    assert_eq!(held(&n1).await, ["g_a", "g_b"]);
    let mut third = bounded.clone();
    third.graph = graph("g_c");
    assert_eq!(
        conflict_of(cp.create_graph(third.clone()).await),
        Conflict::CapacityExceeded { reservations: 2 }
    );
    // A stale registration revision, then an unregistered owner.
    third.reservation.registration = Revision::new(1);
    assert!(matches!(
        conflict_of(cp.create_graph(third.clone()).await),
        Conflict::RevisionMismatch { current: Some(_) }
    ));
    third.owner = node("n9");
    assert_eq!(
        conflict_of(cp.create_graph(third).await),
        Conflict::NodeNotRegistered
    );

    // The owner confirms g_a: its reservation ends.
    let claim = cp
        .claim(claim_request(&graph("g_a"), &n1, l1, 0))
        .await
        .unwrap();
    cp.activate_graph(graph("g_a"), n1.clone(), claim.value.epoch)
        .await
        .unwrap();
    assert_eq!(held(&n1).await, ["g_b"]);
    // n1 is lost before confirming g_b; n2 adopts it with its reservation.
    cp.revoke_lease(l1).await.unwrap();
    cp.adopt(claim_request(&graph("g_b"), &n2, l2, 0), n1.clone())
        .await
        .unwrap();
    assert!(held(&n1).await.is_empty());
    assert_eq!(held(&n2).await, ["g_b"]);
    // Removing the unconfirmed creation ends the reservation.
    let entry = cp.graph(graph("g_b")).await.unwrap().unwrap();
    let deleting = cp
        .mark_deleting(graph("g_b"), entry.revision)
        .await
        .unwrap();
    cp.remove_graph(graph("g_b"), deleting.revision, n2.clone())
        .await
        .unwrap();
    assert!(held(&n2).await.is_empty());
}

#[tokio::test]
async fn move_requests_reserve_on_their_destination_until_they_end() {
    let Some(cp) = plane("moves") else {
        return;
    };
    let (n1, l1) = join(&cp, "n1", 30).await;
    let (n2, _) = join(&cp, "n2", 30).await;
    let held = |node: &ClusterNodeId| {
        let cp = &cp;
        let node = node.clone();
        async move {
            cp.reservations(node)
                .await
                .unwrap()
                .into_iter()
                .map(|reservation| reservation.graph.as_str().to_owned())
                .collect::<Vec<_>>()
        }
    };
    let mut ids = Vec::new();
    for id in ["g_1", "g_2"] {
        let id = graph(id);
        cp.create_graph(new_graph(&cp, &id, &n1).await)
            .await
            .unwrap();
        let claim = cp.claim(claim_request(&id, &n1, l1, 0)).await.unwrap();
        cp.activate_graph(id.clone(), n1.clone(), claim.value.epoch)
            .await
            .unwrap();
        ids.push(id);
    }
    let registration = cp.node(n2.clone()).await.unwrap().unwrap().revision;
    let request = |id: &GraphId| NewMoveRequest {
        graph: id.clone(),
        destination: n2.clone(),
        reservation: ReservationRequest {
            bytes: 4,
            registration,
            room: Room {
                graphs: Some(1),
                bytes: None,
            },
        },
        now_ms: NOW,
    };
    let pending = cp.request_move(request(&ids[0])).await.unwrap();
    assert_eq!(pending.value.source, n1);
    assert_eq!(held(&n2).await, ["g_1"]);
    assert_eq!(
        cp.move_request(ids[0].clone()).await.unwrap(),
        Some(pending.clone())
    );
    assert_eq!(cp.move_request(ids[1].clone()).await.unwrap(), None);
    assert_eq!(
        cp.move_requests(n2.clone()).await.unwrap(),
        std::slice::from_ref(&pending)
    );
    assert!(cp.move_requests(n1.clone()).await.unwrap().is_empty());
    assert_eq!(
        conflict_of(cp.request_move(request(&ids[1])).await),
        Conflict::CapacityExceeded { reservations: 1 }
    );
    // Failing it ends the reservation and keeps the reason.
    let failed = cp
        .fail_move(ids[0].clone(), pending.revision, "no copy".into())
        .await
        .unwrap();
    assert_eq!(
        failed.value.state,
        MoveRequestState::Failed {
            reason: "no copy".into()
        }
    );
    assert_eq!(
        cp.move_request(ids[0].clone()).await.unwrap(),
        Some(failed.clone())
    );
    assert!(held(&n2).await.is_empty());
    // Removing a request ends it; removing the graph ends a pending one.
    let second = cp.request_move(request(&ids[1])).await.unwrap();
    cp.remove_move(ids[0].clone(), failed.revision)
        .await
        .unwrap();
    assert_eq!(
        conflict_of(cp.remove_move(ids[0].clone(), failed.revision).await),
        Conflict::MoveRequestNotFound
    );
    assert_eq!(held(&n2).await, ["g_2"]);
    let entry = cp.graph(ids[1].clone()).await.unwrap().unwrap();
    let deleting = cp
        .mark_deleting(ids[1].clone(), entry.revision)
        .await
        .unwrap();
    cp.remove_graph(ids[1].clone(), deleting.revision, n1.clone())
        .await
        .unwrap();
    assert!(held(&n2).await.is_empty());
    assert_eq!(cp.move_request(second.value.graph).await.unwrap(), None);
}

#[tokio::test]
async fn drains_refuse_reservations_until_cleared() {
    let Some(cp) = plane("drains") else {
        return;
    };
    let (n1, _) = join(&cp, "n1", 30).await;
    let drain = Drain {
        node: n1.clone(),
        force: false,
        requested_at_ms: NOW,
    };
    let marked = cp.mark_drain(drain.clone()).await.unwrap();
    assert_eq!(marked.value, drain);
    assert_eq!(cp.drain(n1.clone()).await.unwrap(), Some(marked.clone()));
    assert_eq!(cp.drains().await.unwrap(), [marked]);
    let request = new_graph(&cp, &graph("g_1"), &n1).await;
    assert_eq!(
        conflict_of(cp.create_graph(request.clone()).await),
        Conflict::NodeDraining
    );
    cp.clear_drain(n1.clone()).await.unwrap();
    cp.clear_drain(n1.clone()).await.unwrap();
    assert_eq!(cp.drain(n1.clone()).await.unwrap(), None);
    assert!(cp.drains().await.unwrap().is_empty());
    cp.create_graph(request).await.unwrap();
    assert_eq!(
        conflict_of(
            cp.mark_drain(Drain {
                node: node("n9"),
                ..drain
            })
            .await
        ),
        Conflict::NodeNotRegistered
    );
}

#[tokio::test]
async fn concurrent_creations_share_the_tenant_count() {
    let Some(cp) = plane("tenant") else { return };
    let cp = Arc::new(cp);
    let (owner, _) = join(&cp, "n1", 30).await;
    let mut tasks = Vec::new();
    for index in 0..8 {
        let mut request = new_graph(&cp, &graph(&format!("g{index}")), &owner).await;
        request.tenant_max_graphs = Some(5);
        let cp = Arc::clone(&cp);
        tasks.push(tokio::spawn(async move { cp.create_graph(request).await }));
    }
    let mut created = 0;
    for task in tasks {
        match task.await.unwrap() {
            Ok(CreateOutcome::Created(_)) => created += 1,
            Err(ControlPlaneError::Conflict(Conflict::TenantQuotaExceeded { limit: 5 })) => {}
            other => panic!("unexpected outcome {other:?}"),
        }
    }
    assert_eq!(created, 5);

    // Pages follow identifier order.
    let first = cp.list_graphs(acme(), None, 3).await.unwrap();
    assert_eq!(first.entries.len(), 3);
    let after = first.next_after.clone().expect("a second page");
    let second = cp.list_graphs(acme(), Some(after), 3).await.unwrap();
    assert_eq!(second.entries.len(), 2);
    assert!(second.next_after.is_none());
    let mut names: Vec<String> = first
        .entries
        .iter()
        .chain(&second.entries)
        .map(|entry| entry.value.graph.as_str().to_owned())
        .collect();
    let sorted = {
        let mut sorted = names.clone();
        sorted.sort();
        sorted
    };
    assert_eq!(names, sorted);
    names.dedup();
    assert_eq!(names.len(), 5);
    assert!(
        cp.list_graphs(TenantId::local_default(), None, 10)
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    // The whole catalog, every tenant's entries, in the same order.
    let mut other = new_graph(&cp, &graph("g_other"), &owner).await;
    other.tenant = TenantId::named("other").unwrap();
    assert!(matches!(
        cp.create_graph(other).await.unwrap(),
        CreateOutcome::Created(_)
    ));
    let all = cp.all_graphs(None, 4).await.unwrap();
    assert_eq!(all.entries.len(), 4);
    let rest = cp.all_graphs(all.next_after.clone(), 4).await.unwrap();
    assert_eq!(rest.entries.len(), 2);
    assert!(rest.next_after.is_none());
    let everything: Vec<String> = all
        .entries
        .iter()
        .chain(&rest.entries)
        .map(|entry| entry.value.graph.as_str().to_owned())
        .collect();
    let mut expected = sorted.clone();
    expected.push("g_other".to_owned());
    expected.sort();
    assert_eq!(everything, expected);
    assert!(
        rest.entries
            .iter()
            .chain(&all.entries)
            .all(|entry| entry.revision.get() > 0)
    );
}

#[tokio::test]
async fn migration_commit_and_abort_exclude_each_other() {
    let Some(cp) = plane("migration") else { return };
    let (source, l1) = join(&cp, "source", 30).await;
    let (destination, l2) = join(&cp, "destination", 30).await;
    let id = graph("moving");
    cp.create_graph(new_graph(&cp, &id, &source).await)
        .await
        .unwrap();
    let claim = cp.claim(claim_request(&id, &source, l1, 0)).await.unwrap();
    cp.activate_graph(id.clone(), source.clone(), claim.value.epoch)
        .await
        .unwrap();

    let token = TransferToken::generate().unwrap();
    let record = cp
        .begin_migration(NewMigration {
            graph: id.clone(),
            source: source.clone(),
            destination: destination.clone(),
            token: token.clone(),
        })
        .await
        .unwrap();
    let verified = cp
        .verify_transfer(TransferRequest {
            graph: id.clone(),
            epoch: claim.value.epoch,
            destination: destination.clone(),
            token: token.expose_hex(),
        })
        .await
        .unwrap();
    assert_eq!(verified.revision, record.revision);
    assert_eq!(
        conflict_of(
            cp.verify_transfer(TransferRequest {
                graph: id.clone(),
                epoch: claim.value.epoch,
                destination: destination.clone(),
                token: TransferToken::generate().unwrap().expose_hex(),
            })
            .await
        ),
        Conflict::TransferRefused
    );

    let cutover = cp
        .enter_cutover(id.clone(), record.revision, CutoverPosition(7))
        .await
        .unwrap();
    let committed = cp
        .commit_migration(id.clone(), cutover.revision)
        .await
        .unwrap();
    assert_eq!(
        committed.value.state,
        MigrationState::Committed {
            position: CutoverPosition(7)
        }
    );
    assert_eq!(
        conflict_of(cp.abort_migration(id.clone(), cutover.revision).await),
        Conflict::MigrationCommitted
    );
    cp.clear_migration(id.clone(), committed.revision)
        .await
        .unwrap();
    assert!(cp.migration(id.clone()).await.unwrap().is_none());
    cp.revoke_lease(l1).await.unwrap();
    cp.revoke_lease(l2).await.unwrap();
}

#[tokio::test]
async fn watches_deliver_changes_in_order() {
    let Some(cp) = plane("watch") else { return };
    let start = cp.current_revision().await.unwrap();
    // The cluster ID is etcd's own, the same on every request.
    let cluster = cp.cluster_id().await.unwrap();
    assert_eq!(cp.cluster_id().await.unwrap(), cluster);
    let mut catalog = cp.watch(WatchScope::Catalog, start).await.unwrap();
    let mut claims = cp.watch(WatchScope::Claims, start).await.unwrap();
    let (n1, lease) = join(&cp, "n1", 30).await;
    let id = graph("watched");
    cp.create_graph(new_graph(&cp, &id, &n1).await)
        .await
        .unwrap();
    let claim = cp.claim(claim_request(&id, &n1, lease, 0)).await.unwrap();

    let created = next(&mut catalog).await;
    assert!(matches!(&created.change, Change::Graph(entry) if entry.value.epoch.get() == 0));
    let claimed = next(&mut catalog).await;
    assert!(matches!(&claimed.change, Change::Graph(entry) if entry.value.epoch.get() == 1));
    assert!(claimed.revision > created.revision);
    let event = next(&mut claims).await;
    assert_eq!(event.change, Change::Claim(claim.clone()));
    assert_eq!(event.revision, claim.revision);

    // The lease's end removes the claim, and the watch says so.
    cp.revoke_lease(lease).await.unwrap();
    assert_eq!(next(&mut claims).await.change, Change::ClaimRemoved(id));
}

async fn next(watcher: &mut Box<dyn knotrel_cluster::Watcher>) -> knotrel_cluster::WatchEvent {
    tokio::time::timeout(Duration::from_secs(10), watcher.next())
        .await
        .expect("an event within 10 seconds")
        .unwrap()
}

/// The settings of `plane`, with other endpoints or timeout.
fn variant(test: &str, endpoints: Vec<String>, timeout: Duration) -> Option<EtcdControlPlane> {
    plane(test)?;
    let mut config = EtcdConfig::new(
        endpoints,
        setting("KNOTREL_TEST_ETCD_CA")?,
        setting("KNOTREL_TEST_ETCD_CERT")?,
        setting("KNOTREL_TEST_ETCD_KEY")?,
    );
    config.prefix = format!("/knotrel-test/{test}/");
    config.request_timeout = timeout;
    Some(EtcdControlPlane::connect(config).expect("valid etcd settings"))
}

fn real_endpoints() -> Vec<String> {
    setting("KNOTREL_TEST_ETCD_ENDPOINTS")
        .unwrap_or_default()
        .split(',')
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn unreachable_endpoints_are_skipped_or_reported() {
    // Port 1 refuses connections: the request moves on to the next endpoint.
    let mut endpoints = vec!["https://127.0.0.1:1".to_owned()];
    endpoints.extend(real_endpoints());
    let Some(cp) = variant("failover", endpoints, Duration::from_secs(5)) else {
        return;
    };
    let lease = cp
        .grant_lease(LeaseTtl::from_secs(30).unwrap())
        .await
        .unwrap()
        .lease;
    assert!(cp.current_revision().await.unwrap() > Revision::ZERO);
    cp.revoke_lease(lease).await.unwrap();

    let Some(down) = variant(
        "down",
        vec!["https://127.0.0.1:1".to_owned()],
        Duration::from_secs(5),
    ) else {
        return;
    };
    // Nothing was sent, so even a write reports that nothing changed.
    let error = down
        .grant_lease(LeaseTtl::from_secs(30).unwrap())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlPlaneError::Unavailable(_)),
        "{error}"
    );
    assert!(matches!(
        down.graph(graph("g")).await,
        Err(ControlPlaneError::Unavailable(_))
    ));
    assert!(matches!(
        down.watch(WatchScope::All, Revision::ZERO).await,
        Err(ControlPlaneError::Unavailable(_))
    ));
}

#[tokio::test]
async fn a_write_without_an_answer_has_an_unknown_outcome() {
    let Some(cp) = variant("timeout", real_endpoints(), Duration::from_nanos(1)) else {
        return;
    };
    let error = cp
        .grant_lease(LeaseTtl::from_secs(30).unwrap())
        .await
        .unwrap_err();
    assert!(error.may_have_applied(), "{error}");
    assert!(matches!(
        cp.current_revision().await,
        Err(ControlPlaneError::Unavailable(_))
    ));
}

#[tokio::test]
async fn writes_bound_to_an_ended_lease_are_refused() {
    let Some(cp) = plane("ended") else { return };
    let lease = cp
        .grant_lease(LeaseTtl::from_secs(30).unwrap())
        .await
        .unwrap()
        .lease;
    cp.revoke_lease(lease).await.unwrap();
    let registration = NodeRegistration {
        node: node("n1"),
        lease,
        client_url: "https://n1.example:8080".into(),
        internal_url: "http://n1.internal:9090".into(),
        advertised: String::new(),
    };
    assert_eq!(
        conflict_of(cp.register_node(registration).await),
        Conflict::LeaseNotFound { lease }
    );
    assert!(cp.nodes().await.unwrap().is_empty());
}
