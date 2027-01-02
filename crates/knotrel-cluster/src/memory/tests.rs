//! Preconditions of every transaction of the in-memory control plane, and
//! the races the ADRs name: commit against abort, a claim while an old claim
//! lives, a re-claim incrementing the epoch.

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use super::*;
use crate::model::Drain;
use crate::{
    CREATION_WINDOW_MS, CreationKey, CreationRequest, GraphState, MAX_CREATION_ENTRIES_PER_TENANT,
    MAX_MOVE_REASON_BYTES, MAX_RECORD_BYTES, MAX_RESERVATIONS_PER_NODE, MigrationState,
    MoveRequestState, ReplicaAck, ReplicaSet, RequestDigest, ReservationRequest, Room,
};

/// Completes an in-memory operation, which is ready at once.
fn ready<T>(future: impl Future<Output = T>) -> T {
    poll_once(future).expect("in-memory operations complete at once")
}

/// Polls a future once.
fn poll_once<T>(future: impl Future<Output = T>) -> Option<T> {
    let mut future = pin!(future);
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(value) => Some(value),
        Poll::Pending => None,
    }
}

fn conflict_of<T: std::fmt::Debug>(result: ControlPlaneResult<T>) -> Conflict {
    let error = result.expect_err("expected a conflict");
    error.conflict().cloned().expect("expected a conflict")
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

const TTL: u64 = 10;
const NOW: u64 = 1_700_000_000_000;

/// One simulated node: its connection, identifier and lease.
struct Node {
    cp: MemoryClient,
    id: ClusterNodeId,
    lease: LeaseId,
}

impl Node {
    fn join(plane: &MemoryControlPlane, id: &str) -> Self {
        let cp = plane.connect();
        let id = node(id);
        let lease = ready(cp.grant_lease(LeaseTtl::from_secs(TTL).unwrap()))
            .unwrap()
            .lease;
        ready(cp.register_node(registration(&id, lease))).unwrap();
        Self { cp, id, lease }
    }

    /// Takes a new lease and registers again, as after an expiry.
    fn rejoin(&mut self) {
        self.lease = ready(self.cp.grant_lease(LeaseTtl::from_secs(TTL).unwrap()))
            .unwrap()
            .lease;
        ready(self.cp.register_node(registration(&self.id, self.lease))).unwrap();
    }

    fn claim_request(&self, graph: &GraphId, expected: u64) -> ClaimRequest {
        ClaimRequest {
            graph: graph.clone(),
            node: self.id.clone(),
            lease: self.lease,
            expected_epoch: Epoch::new(expected),
        }
    }

    fn claim(&self, graph: &GraphId, expected: u64) -> ControlPlaneResult<Versioned<Claim>> {
        ready(self.cp.claim(self.claim_request(graph, expected)))
    }

    fn renew(&self) -> ControlPlaneResult<LeaseTtl> {
        ready(self.cp.keep_alive(self.lease))
    }
}

fn registration(id: &ClusterNodeId, lease: LeaseId) -> NodeRegistration {
    NodeRegistration {
        node: id.clone(),
        lease,
        client_url: format!("https://{id}.example:8080"),
        internal_url: format!("http://{id}.internal:9090"),
        advertised: String::new(),
    }
}

/// Reserves room without a bound on `owner`, at its current registration.
fn unbounded(owner: &Node) -> ReservationRequest {
    ReservationRequest {
        bytes: 1,
        registration: ready(owner.cp.node(owner.id.clone()))
            .unwrap()
            .expect("the owner is registered")
            .revision,
        room: Room::UNBOUNDED,
    }
}

fn new_graph(id: &GraphId, owner: &Node) -> NewGraph {
    NewGraph {
        graph: id.clone(),
        tenant: acme(),
        record: "{\"name\":\"g\"}".into(),
        owner: owner.id.clone(),
        creation: None,
        tenant_max_graphs: None,
        reservation: unbounded(owner),
        replica_set: None,
        now_ms: NOW,
    }
}

fn created(outcome: CreateOutcome) -> Versioned<CatalogEntry> {
    match outcome {
        CreateOutcome::Created(entry) => entry,
        other => panic!("expected Created, got {other:?}"),
    }
}

/// A graph created on `owner`, claimed at epoch 1 and active.
fn active_graph(owner: &Node, id: &str) -> GraphId {
    let id = graph(id);
    created(ready(owner.cp.create_graph(new_graph(&id, owner))).unwrap());
    owner.claim(&id, 0).unwrap();
    ready(
        owner
            .cp
            .activate_graph(id.clone(), owner.id.clone(), Epoch::new(1)),
    )
    .unwrap();
    id
}

fn entry(cp: &MemoryClient, id: &GraphId) -> Versioned<CatalogEntry> {
    ready(cp.graph(id.clone())).unwrap().unwrap()
}

fn record(cp: &MemoryClient, id: &GraphId) -> Versioned<MigrationRecord> {
    ready(cp.migration(id.clone())).unwrap().unwrap()
}

fn begin(
    source: &Node,
    destination: &Node,
    id: &GraphId,
) -> (Versioned<MigrationRecord>, TransferToken) {
    let token = TransferToken::generate().unwrap();
    let record = ready(destination.cp.begin_migration(NewMigration {
        graph: id.clone(),
        source: source.id.clone(),
        destination: destination.id.clone(),
        token: token.clone(),
    }))
    .unwrap();
    (record, token)
}

// ----- Leases and registrations ---------------------------------------------

#[test]
fn leases_expire_by_the_control_plane_clock_and_renewals_extend_them() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    plane.advance(Duration::from_secs(TTL - 1));
    assert_eq!(n1.renew().unwrap().as_secs(), TTL);
    plane.advance(Duration::from_secs(TTL - 1));
    assert!(n1.renew().is_ok(), "the renewal restarted the time-to-live");
    assert_eq!(plane.advance(Duration::from_secs(TTL)), 1);
    assert_eq!(
        conflict_of(n1.renew()),
        Conflict::LeaseNotFound { lease: n1.lease }
    );
    assert_eq!(
        ready(n1.cp.node(n1.id.clone())).unwrap(),
        None,
        "the registration went with the lease"
    );
}

#[test]
fn a_renewal_does_not_change_the_revision() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let before = ready(n1.cp.current_revision()).unwrap();
    n1.renew().unwrap();
    assert_eq!(ready(n1.cp.current_revision()).unwrap(), before);
}

#[test]
fn registrations_keep_their_creation_revision_until_their_key_goes() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let mut n2 = Node::join(&plane, "n2");
    let created = |cp: &MemoryClient| {
        ready(cp.nodes_with_creation())
            .unwrap()
            .into_iter()
            .map(|(registration, created)| (registration.value.node, created.unwrap()))
            .collect::<Vec<_>>()
    };
    let before = created(&n1.cp);
    assert_eq!(before.len(), 2);
    assert!(before[0].1 < before[1].1, "n1 registered first: {before:?}");
    // An update under the same lease keeps it, as etcd's create_revision.
    let mut updated = registration(&n1.id, n1.lease);
    updated.advertised = "{\"free\":1}".into();
    let update = ready(n1.cp.register_node(updated)).unwrap();
    assert!(update.revision > before[1].1);
    assert_eq!(created(&n1.cp), before);
    // A registration that went with its lease is created again, younger.
    ready(n2.cp.revoke_lease(n2.lease)).unwrap();
    assert_eq!(created(&n1.cp).len(), 1);
    n2.rejoin();
    let after = created(&n1.cp);
    assert_eq!(after[0], before[0]);
    assert!(after[1].1 > update.revision);
}

#[test]
fn registration_needs_a_live_lease_and_excludes_a_second_process() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    // The same lease may update its registration.
    let mut updated = registration(&n1.id, n1.lease);
    updated.advertised = "{\"free\":1}".into();
    assert_eq!(
        ready(n1.cp.register_node(updated))
            .unwrap()
            .value
            .advertised,
        "{\"free\":1}"
    );
    // Another process with the same node identifier and its own lease is refused.
    let impostor = plane.connect();
    let lease = ready(impostor.grant_lease(LeaseTtl::from_secs(TTL).unwrap()))
        .unwrap()
        .lease;
    assert_eq!(
        conflict_of(ready(impostor.register_node(registration(&n1.id, lease)))),
        Conflict::NodeRegistered { lease: n1.lease }
    );
    // An unknown lease is refused.
    let unknown = LeaseId::new(999);
    assert_eq!(
        conflict_of(ready(
            impostor.register_node(registration(&node("n9"), unknown))
        )),
        Conflict::LeaseNotFound { lease: unknown }
    );
    // Out-of-bounds fields are refused before anything is sent.
    let mut bad = registration(&node("n2"), lease);
    bad.client_url.clear();
    assert!(matches!(
        ready(impostor.register_node(bad)),
        Err(ControlPlaneError::Invalid(_))
    ));
    // Once n1's lease expires, the identifier is free again.
    plane.advance(Duration::from_secs(TTL));
    let lease = ready(impostor.grant_lease(LeaseTtl::from_secs(TTL).unwrap()))
        .unwrap()
        .lease;
    assert!(ready(impostor.register_node(registration(&n1.id, lease))).is_ok());
}

#[test]
fn revoking_a_lease_removes_its_registration_and_claims_in_one_revision() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let a = active_graph(&n1, "g_a");
    let b = active_graph(&n1, "g_b");
    let before = ready(n1.cp.current_revision()).unwrap();
    ready(n1.cp.revoke_lease(n1.lease)).unwrap();
    assert_eq!(
        ready(n1.cp.current_revision()).unwrap(),
        Revision::new(before.get() + 1)
    );
    assert_eq!(ready(n1.cp.claim_of(a.clone())).unwrap(), None);
    assert_eq!(ready(n1.cp.claim_of(b)).unwrap(), None);
    assert_eq!(ready(n1.cp.nodes()).unwrap(), vec![]);
    // The catalog keeps naming n1 at epoch 1: nothing reassigns the graph.
    assert_eq!(entry(&n1.cp, &a).value.owner, n1.id);
    assert_eq!(entry(&n1.cp, &a).value.epoch, Epoch::new(1));
    // Revoking again succeeds and changes nothing.
    ready(n1.cp.revoke_lease(n1.lease)).unwrap();
}

// ----- Creation ---------------------------------------------------------------

#[test]
fn creation_starts_loading_at_epoch_zero_and_refuses_a_taken_id() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let id = graph("g_1");
    let entry = created(ready(n1.cp.create_graph(new_graph(&id, &n1))).unwrap());
    assert_eq!(entry.value.state, GraphState::Loading);
    assert_eq!(entry.value.epoch, Epoch::ZERO);
    assert_eq!(entry.value.owner, n1.id);
    assert_eq!(entry.value.created_at_ms, NOW);
    assert_eq!(
        conflict_of(ready(n1.cp.create_graph(new_graph(&id, &n1)))),
        Conflict::GraphExists
    );
    let mut too_long = new_graph(&graph("g_2"), &n1);
    too_long.record = "x".repeat(MAX_RECORD_BYTES + 1);
    assert!(matches!(
        ready(n1.cp.create_graph(too_long)),
        Err(ControlPlaneError::Invalid(_))
    ));
}

fn keyed(id: &str, key: &str, digest: u8, now_ms: u64, owner: &Node) -> NewGraph {
    NewGraph {
        creation: Some(CreationRequest {
            key: CreationKey::new(key).unwrap(),
            digest: RequestDigest::new([digest; 32]).unwrap(),
        }),
        now_ms,
        ..new_graph(&graph(id), owner)
    }
}

#[test]
fn a_retried_creation_returns_the_same_graph_on_any_node() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let first = created(ready(n1.cp.create_graph(keyed("g_1", "k", 7, NOW, &n1))).unwrap());
    // The retry reaches another node, which generated another identifier.
    match ready(n2.cp.create_graph(keyed("g_2", "k", 7, NOW + 1, &n2))).unwrap() {
        CreateOutcome::Replay(entry) => assert_eq!(entry, first),
        other => panic!("expected Replay, got {other:?}"),
    }
    assert_eq!(
        ready(n2.cp.graph(graph("g_2"))).unwrap(),
        None,
        "nothing was created"
    );
    // The same key with another request is refused.
    assert_eq!(
        conflict_of(ready(n2.cp.create_graph(keyed("g_3", "k", 8, NOW, &n2)))),
        Conflict::CreationKeyReused {
            graph: graph("g_1")
        }
    );
    // Keys are per tenant.
    let mut other_tenant = keyed("g_4", "k", 8, NOW, &n2);
    other_tenant.tenant = TenantId::local_default();
    created(ready(n2.cp.create_graph(other_tenant)).unwrap());
}

#[test]
fn a_retry_after_deletion_reports_the_deletion_and_creates_nothing() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let first = created(ready(n1.cp.create_graph(keyed("g_1", "k", 7, NOW, &n1))).unwrap());
    let deleting = ready(n1.cp.mark_deleting(graph("g_1"), first.revision)).unwrap();
    let retry = || ready(n1.cp.create_graph(keyed("g_2", "k", 7, NOW, &n1)));
    assert_eq!(
        retry().unwrap(),
        CreateOutcome::Deleted {
            graph: graph("g_1")
        }
    );
    ready(
        n1.cp
            .remove_graph(graph("g_1"), deleting.revision, n1.id.clone()),
    )
    .unwrap();
    assert_eq!(
        retry().unwrap(),
        CreateOutcome::Deleted {
            graph: graph("g_1")
        }
    );
}

#[test]
fn the_creation_window_lasts_24_hours_and_holds_256_keys_per_tenant() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    for index in 0..MAX_CREATION_ENTRIES_PER_TENANT {
        let request = keyed(&format!("g_{index}"), &format!("k{index}"), 1, NOW, &n1);
        created(ready(n1.cp.create_graph(request)).unwrap());
    }
    let full = keyed("g_full", "k_full", 1, NOW, &n1);
    assert_eq!(
        conflict_of(ready(n1.cp.create_graph(full))),
        Conflict::CreationWindowFull
    );
    // A known key is still answered while the window is full.
    assert!(matches!(
        ready(n1.cp.create_graph(keyed("g_x", "k0", 1, NOW, &n1))).unwrap(),
        CreateOutcome::Replay(_)
    ));
    // Without a key, creation does not use the window.
    created(ready(n1.cp.create_graph(new_graph(&graph("g_unkeyed"), &n1))).unwrap());
    // After the window, the entries are gone: the key is new again.
    let later = NOW + CREATION_WINDOW_MS;
    created(ready(n1.cp.create_graph(keyed("g_new", "k0", 2, later, &n1))).unwrap());
}

#[test]
fn the_window_rule_is_the_one_of_1_4() {
    assert_eq!(
        CREATION_WINDOW_MS,
        knotrel_storage::catalog::CREATION_WINDOW_MS
    );
    assert_eq!(
        MAX_CREATION_ENTRIES_PER_TENANT,
        knotrel_storage::catalog::MAX_CREATION_ENTRIES_PER_TENANT
    );
    assert_eq!(
        crate::MAX_CREATION_KEY_BYTES,
        knotrel_storage::catalog::MAX_CREATION_KEY_BYTES
    );
    assert_eq!(
        RequestDigest::MAX_LEN,
        knotrel_storage::wal::MAX_REQUEST_DIGEST_BYTES
    );
}

#[test]
fn the_cluster_wide_tenant_quota_counts_catalogued_graphs() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let quota = |id: &str| NewGraph {
        tenant_max_graphs: Some(2),
        ..new_graph(&graph(id), &n1)
    };
    let first = created(ready(n1.cp.create_graph(quota("g_1"))).unwrap());
    created(ready(n1.cp.create_graph(quota("g_2"))).unwrap());
    assert_eq!(
        conflict_of(ready(n1.cp.create_graph(quota("g_3")))),
        Conflict::TenantQuotaExceeded { limit: 2 }
    );
    // Other tenants are not counted.
    let mut other = quota("g_4");
    other.tenant = TenantId::named("other").unwrap();
    created(ready(n1.cp.create_graph(other)).unwrap());
    // A removal frees a slot.
    let deleting = ready(n1.cp.mark_deleting(graph("g_1"), first.revision)).unwrap();
    ready(
        n1.cp
            .remove_graph(graph("g_1"), deleting.revision, n1.id.clone()),
    )
    .unwrap();
    created(ready(n1.cp.create_graph(quota("g_3"))).unwrap());
}

#[test]
fn activation_needs_a_loading_entry_and_the_owners_claim() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let id = graph("g_1");
    created(ready(n1.cp.create_graph(new_graph(&id, &n1))).unwrap());
    let activate = |by: &Node, epoch| {
        ready(
            by.cp
                .activate_graph(id.clone(), by.id.clone(), Epoch::new(epoch)),
        )
    };
    // Before the claim, the epoch is 0 and no claim is held.
    assert_eq!(conflict_of(activate(&n1, 0)), Conflict::ClaimNotHeld);
    n1.claim(&id, 0).unwrap();
    assert_eq!(
        conflict_of(activate(&n2, 1)),
        Conflict::NotOwner {
            owner: n1.id.clone()
        }
    );
    assert_eq!(
        conflict_of(activate(&n1, 2)),
        Conflict::EpochMismatch {
            current: Epoch::new(1)
        }
    );
    assert_eq!(activate(&n1, 1).unwrap().value.state, GraphState::Active);
    assert_eq!(
        conflict_of(activate(&n1, 1)),
        Conflict::GraphState {
            state: GraphState::Active
        }
    );
    assert_eq!(
        conflict_of(ready(n1.cp.activate_graph(
            graph("g_x"),
            n1.id.clone(),
            Epoch::new(1)
        ))),
        Conflict::GraphNotFound
    );
}

#[test]
fn a_creation_deleted_before_its_owner_confirms_is_never_finished() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let id = graph("g_1");
    created(ready(n2.cp.create_graph(new_graph(&id, &n1))).unwrap());
    let claim = n1.claim(&id, 0).unwrap();
    // Another node deletes the creation before the owner confirms it.
    ready(n2.cp.mark_deleting(id.clone(), claim.revision)).unwrap();
    assert_eq!(
        conflict_of(ready(n1.cp.activate_graph(
            id,
            n1.id.clone(),
            Epoch::new(1)
        ))),
        Conflict::GraphState {
            state: GraphState::Deleting
        }
    );
}

// ----- Capacity reservations ----------------------------------------------------

fn reservations(cp: &MemoryClient, node: &Node) -> Vec<(String, u64)> {
    ready(cp.reservations(node.id.clone()))
        .unwrap()
        .into_iter()
        .map(|reservation| (reservation.graph.as_str().to_owned(), reservation.bytes))
        .collect()
}

/// A creation on `owner` reserving `bytes` in `room`.
fn reserving(id: &str, owner: &Node, bytes: u64, room: Room) -> NewGraph {
    NewGraph {
        reservation: ReservationRequest {
            bytes,
            room,
            ..unbounded(owner)
        },
        ..new_graph(&graph(id), owner)
    }
}

#[test]
fn a_creation_reserves_room_on_its_owner_until_the_owner_confirms_it() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let room = Room {
        graphs: Some(2),
        bytes: Some(100),
    };
    // Another node places two graphs on n1; their reservations are n1's.
    let b = created(ready(n2.cp.create_graph(reserving("g_b", &n1, 60, room))).unwrap());
    assert_eq!(b.value.owner, n1.id);
    assert_eq!(b.value.state, GraphState::Loading);
    created(ready(n2.cp.create_graph(reserving("g_a", &n1, 40, room))).unwrap());
    assert_eq!(
        reservations(&n2.cp, &n1),
        [("g_a".to_owned(), 40), ("g_b".to_owned(), 60)]
    );
    let held = ready(n2.cp.reservations(n1.id.clone())).unwrap();
    assert_eq!(held[0].tenant, acme());
    assert_eq!(held[0].created_at_ms, NOW);
    assert!(reservations(&n2.cp, &n2).is_empty());
    // The room is full in graphs, then in bytes.
    for (id, bytes, room) in [
        ("g_c", 0, room),
        (
            "g_d",
            1,
            Room {
                graphs: None,
                bytes: Some(100),
            },
        ),
    ] {
        assert_eq!(
            conflict_of(ready(n2.cp.create_graph(reserving(id, &n1, bytes, room)))),
            Conflict::CapacityExceeded { reservations: 2 }
        );
        assert!(ready(n2.cp.graph(graph(id))).unwrap().is_none());
    }
    // n1 confirms g_a: its reservation ends, and the room has space again.
    n1.claim(&graph("g_a"), 0).unwrap();
    ready(
        n1.cp
            .activate_graph(graph("g_a"), n1.id.clone(), Epoch::new(1)),
    )
    .unwrap();
    assert_eq!(reservations(&n1.cp, &n1), [("g_b".to_owned(), 60)]);
    created(ready(n2.cp.create_graph(reserving("g_c", &n1, 40, room))).unwrap());
    // Confirming the last ones removes the node's reservations altogether.
    for id in ["g_b", "g_c"] {
        n1.claim(&graph(id), 0).unwrap();
        ready(
            n1.cp
                .activate_graph(graph(id), n1.id.clone(), Epoch::new(1)),
        )
        .unwrap();
    }
    assert!(reservations(&n1.cp, &n1).is_empty());
}

#[test]
fn a_reservation_needs_the_room_of_the_owners_current_registration() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let stale = new_graph(&graph("g_1"), &n1);
    // The owner advertised a new capacity: the room read before is stale.
    let current = ready(n1.cp.register_node(NodeRegistration {
        advertised: "{\"graphs\":1}".into(),
        ..registration(&n1.id, n1.lease)
    }))
    .unwrap()
    .revision;
    assert_eq!(
        conflict_of(ready(n2.cp.create_graph(stale.clone()))),
        Conflict::RevisionMismatch {
            current: Some(current)
        }
    );
    // An owner that is not registered takes no graph.
    assert_eq!(
        conflict_of(ready(n2.cp.create_graph(NewGraph {
            owner: node("n9"),
            ..stale
        }))),
        Conflict::NodeNotRegistered
    );
    assert!(ready(n2.cp.graph(graph("g_1"))).unwrap().is_none());
    assert!(reservations(&n2.cp, &n1).is_empty());
    // Nothing was counted for the tenant either.
    let quota = |id: &str| NewGraph {
        tenant_max_graphs: Some(1),
        ..new_graph(&graph(id), &n1)
    };
    created(ready(n2.cp.create_graph(quota("g_2"))).unwrap());
}

#[test]
fn a_node_holds_a_bounded_number_of_reservations() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    for index in 0..MAX_RESERVATIONS_PER_NODE {
        let id = format!("g_{index:04}");
        created(ready(n1.cp.create_graph(new_graph(&graph(&id), &n1))).unwrap());
    }
    assert_eq!(
        conflict_of(ready(n1.cp.create_graph(new_graph(&graph("g_x"), &n1)))),
        Conflict::CapacityExceeded {
            reservations: MAX_RESERVATIONS_PER_NODE as u64
        }
    );
}

#[test]
fn removing_a_graph_ends_its_owners_reservation() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    // An unconfirmed creation, removed by another node (no claim exists).
    created(ready(n2.cp.create_graph(new_graph(&graph("g_1"), &n1))).unwrap());
    created(ready(n2.cp.create_graph(new_graph(&graph("g_2"), &n1))).unwrap());
    let deleting = ready(
        n2.cp
            .mark_deleting(graph("g_1"), entry(&n2.cp, &graph("g_1")).revision),
    )
    .unwrap();
    ready(
        n2.cp
            .remove_graph(graph("g_1"), deleting.revision, n2.id.clone()),
    )
    .unwrap();
    assert_eq!(reservations(&n2.cp, &n1), [("g_2".to_owned(), 1)]);
    // A confirmed graph holds no reservation; removing it changes none.
    let active = active_graph(&n1, "g_3");
    let deleting = ready(
        n1.cp
            .mark_deleting(active.clone(), entry(&n1.cp, &active).revision),
    )
    .unwrap();
    ready(n1.cp.remove_graph(active, deleting.revision, n1.id.clone())).unwrap();
    assert_eq!(reservations(&n2.cp, &n1), [("g_2".to_owned(), 1)]);
}

#[test]
fn an_adopted_creation_keeps_its_reservation_on_the_adopter() {
    let plane = MemoryControlPlane::new();
    let mut n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    created(ready(n1.cp.create_graph(new_graph(&graph("g_b"), &n1))).unwrap());
    created(ready(n1.cp.create_graph(new_graph(&graph("g_self"), &n1))).unwrap());
    created(ready(n2.cp.create_graph(new_graph(&graph("g_a"), &n2))).unwrap());
    created(ready(n2.cp.create_graph(new_graph(&graph("g_c"), &n2))).unwrap());
    // n1 is lost before confirming g_b; n2 adopts it.
    ready(n1.cp.revoke_lease(n1.lease)).unwrap();
    ready(
        n2.cp
            .adopt(n2.claim_request(&graph("g_b"), 0), n1.id.clone()),
    )
    .unwrap();
    assert_eq!(
        reservations(&n2.cp, &n2),
        [
            ("g_a".to_owned(), 1),
            ("g_b".to_owned(), 1),
            ("g_c".to_owned(), 1)
        ]
    );
    assert_eq!(reservations(&n2.cp, &n1), [("g_self".to_owned(), 1)]);
    // A node adopting its own creation keeps the reservation where it is.
    n1.rejoin();
    ready(
        n1.cp
            .adopt(n1.claim_request(&graph("g_self"), 0), n1.id.clone()),
    )
    .unwrap();
    assert_eq!(reservations(&n1.cp, &n1), [("g_self".to_owned(), 1)]);
    // The adopter confirms the creation, which ends the reservation.
    ready(
        n2.cp
            .activate_graph(graph("g_b"), n2.id.clone(), Epoch::new(1)),
    )
    .unwrap();
    assert_eq!(
        reservations(&n2.cp, &n2),
        [("g_a".to_owned(), 1), ("g_c".to_owned(), 1)]
    );
}

// ----- Move requests ------------------------------------------------------------

/// A request to move `id` to `destination`, reserving `bytes` in `room`.
fn move_to(id: &GraphId, destination: &Node, bytes: u64, room: Room) -> NewMoveRequest {
    NewMoveRequest {
        graph: id.clone(),
        destination: destination.id.clone(),
        reservation: ReservationRequest {
            bytes,
            room,
            ..unbounded(destination)
        },
        now_ms: NOW,
    }
}

#[test]
fn a_move_request_reserves_room_on_its_destination_until_it_ends() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let g1 = active_graph(&n1, "g_1");
    let g2 = active_graph(&n1, "g_2");
    let room = Room {
        graphs: Some(1),
        bytes: None,
    };
    let requested = ready(n1.cp.request_move(move_to(&g1, &n2, 7, room))).unwrap();
    assert_eq!(requested.value.source, n1.id);
    assert_eq!(requested.value.destination, n2.id);
    assert_eq!(requested.value.requested_at_ms, NOW);
    assert_eq!(requested.value.state, MoveRequestState::Pending);
    assert_eq!(requested.value.state.name(), "pending");
    assert_eq!(reservations(&n1.cp, &n2), [("g_1".to_owned(), 7)]);
    let held = ready(n1.cp.reservations(n2.id.clone())).unwrap();
    assert_eq!(held[0].tenant, acme());
    assert_eq!(
        ready(n2.cp.move_request(g1.clone())).unwrap(),
        Some(requested.clone())
    );
    assert_eq!(
        ready(n2.cp.move_requests(n2.id.clone())).unwrap(),
        std::slice::from_ref(&requested)
    );
    assert!(
        ready(n2.cp.move_requests(n1.id.clone()))
            .unwrap()
            .is_empty()
    );
    // A second request of the graph is refused while the first is pending,
    // and n2's room is taken.
    assert_eq!(
        conflict_of(ready(n1.cp.request_move(move_to(&g1, &n2, 7, room)))),
        Conflict::MoveRequested {
            destination: n2.id.clone()
        }
    );
    assert_eq!(
        conflict_of(ready(n1.cp.request_move(move_to(&g2, &n2, 0, room)))),
        Conflict::CapacityExceeded { reservations: 1 }
    );
    // The destination fails it: the reservation ends, the reason is kept,
    // and failing again changes nothing.
    let failed = ready(
        n2.cp
            .fail_move(g1.clone(), requested.revision, "no copy".into()),
    )
    .unwrap();
    let reason = MoveRequestState::Failed {
        reason: "no copy".into(),
    };
    assert_eq!(failed.value.state, reason);
    assert_eq!(failed.value.state.name(), "failed");
    assert!(reservations(&n1.cp, &n2).is_empty());
    assert_eq!(
        ready(
            n2.cp
                .fail_move(g1.clone(), requested.revision, "late".into())
        )
        .unwrap(),
        failed
    );
    // A new request replaces the failed one; removing it ends its
    // reservation.
    let again = ready(n1.cp.request_move(move_to(&g1, &n2, 3, room))).unwrap();
    assert_eq!(reservations(&n1.cp, &n2), [("g_1".to_owned(), 3)]);
    assert_eq!(
        conflict_of(ready(n1.cp.remove_move(g1.clone(), failed.revision))),
        Conflict::RevisionMismatch {
            current: Some(again.revision)
        }
    );
    ready(n1.cp.remove_move(g1.clone(), again.revision)).unwrap();
    assert!(reservations(&n1.cp, &n2).is_empty());
    assert_eq!(ready(n1.cp.move_request(g1.clone())).unwrap(), None);
    assert_eq!(
        conflict_of(ready(n1.cp.remove_move(g1.clone(), again.revision))),
        Conflict::MoveRequestNotFound
    );
    assert_eq!(
        conflict_of(ready(n1.cp.fail_move(g1, again.revision, String::new()))),
        Conflict::MoveRequestNotFound
    );
    // A failed request holds nothing: removing it changes no reservation.
    let third = ready(n1.cp.request_move(move_to(&g2, &n2, 1, room))).unwrap();
    let failed = ready(n2.cp.fail_move(g2.clone(), third.revision, "x".into())).unwrap();
    ready(n1.cp.remove_move(g2, failed.revision)).unwrap();
    assert!(reservations(&n1.cp, &n2).is_empty());
}

#[test]
fn a_move_request_needs_an_active_graph_elsewhere_with_no_open_migration() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let request =
        |id: &GraphId, to: &Node| ready(n1.cp.request_move(move_to(id, to, 0, Room::UNBOUNDED)));
    assert_eq!(
        conflict_of(request(&graph("g_none"), &n2)),
        Conflict::GraphNotFound
    );
    let loading = graph("g_loading");
    created(ready(n1.cp.create_graph(new_graph(&loading, &n1))).unwrap());
    assert_eq!(
        conflict_of(request(&loading, &n2)),
        Conflict::GraphState {
            state: GraphState::Loading
        }
    );
    let g1 = active_graph(&n1, "g_1");
    assert!(matches!(
        request(&g1, &n1),
        Err(ControlPlaneError::Invalid(_))
    ));
    let (record, _) = begin(&n1, &n2, &g1);
    assert_eq!(conflict_of(request(&g1, &n2)), Conflict::MigrationOpen);
    ready(n2.cp.abort_migration(g1.clone(), record.revision)).unwrap();
    // A destination that is not registered takes no move.
    let stale = NewMoveRequest {
        destination: node("n9"),
        ..move_to(&g1, &n2, 0, Room::UNBOUNDED)
    };
    assert_eq!(
        conflict_of(ready(n1.cp.request_move(stale))),
        Conflict::NodeNotRegistered
    );
    assert!(reservations(&n1.cp, &n2).is_empty());
    request(&g1, &n2).unwrap();
    // A failure reason has a bound.
    let pending = ready(n1.cp.move_request(g1.clone())).unwrap().unwrap();
    assert!(matches!(
        ready(
            n2.cp
                .fail_move(g1, pending.revision, "x".repeat(MAX_MOVE_REASON_BYTES + 1))
        ),
        Err(ControlPlaneError::Invalid(_))
    ));
}

#[test]
fn removing_a_graph_ends_its_move_request_and_reservation() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let remove = |id: &GraphId| {
        let deleting = ready(n1.cp.mark_deleting(id.clone(), entry(&n1.cp, id).revision)).unwrap();
        ready(
            n1.cp
                .remove_graph(id.clone(), deleting.revision, n1.id.clone()),
        )
        .unwrap();
    };
    let g1 = active_graph(&n1, "g_1");
    ready(n1.cp.request_move(move_to(&g1, &n2, 5, Room::UNBOUNDED))).unwrap();
    remove(&g1);
    assert_eq!(ready(n1.cp.move_request(g1)).unwrap(), None);
    assert!(reservations(&n1.cp, &n2).is_empty());
    // A failed request goes with its graph too.
    let g2 = active_graph(&n1, "g_2");
    let pending = ready(n1.cp.request_move(move_to(&g2, &n2, 5, Room::UNBOUNDED))).unwrap();
    ready(n2.cp.fail_move(g2.clone(), pending.revision, "x".into())).unwrap();
    remove(&g2);
    assert_eq!(ready(n1.cp.move_request(g2)).unwrap(), None);
    // A graph moved to its destination before the request was removed:
    // the destination, now the owner, holds the reservation once.
    let g3 = active_graph(&n1, "g_3");
    ready(n1.cp.request_move(move_to(&g3, &n2, 5, Room::UNBOUNDED))).unwrap();
    let (copying, _) = begin(&n1, &n2, &g3);
    let cutover = ready(
        n1.cp
            .enter_cutover(g3.clone(), copying.revision, CutoverPosition(1)),
    )
    .unwrap();
    ready(n2.cp.commit_migration(g3.clone(), cutover.revision)).unwrap();
    ready(n1.cp.release(g3.clone(), n1.id.clone(), Epoch::new(1))).unwrap();
    let deleting = ready(n2.cp.mark_deleting(g3.clone(), entry(&n2.cp, &g3).revision)).unwrap();
    ready(
        n2.cp
            .remove_graph(g3.clone(), deleting.revision, n2.id.clone()),
    )
    .unwrap();
    assert_eq!(ready(n2.cp.move_request(g3)).unwrap(), None);
    assert!(reservations(&n2.cp, &n2).is_empty());
}

// ----- Drains -------------------------------------------------------------------

fn drain_of(node: &Node, force: bool) -> Drain {
    Drain {
        node: node.id.clone(),
        force,
        requested_at_ms: NOW,
    }
}

#[test]
fn a_draining_node_takes_no_new_graph_until_its_drain_ends() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let g1 = active_graph(&n1, "g_1");
    let marked = ready(n1.cp.mark_drain(drain_of(&n2, false))).unwrap();
    assert_eq!(marked.value, drain_of(&n2, false));
    // Marked again, the drain changes its force and keeps its time.
    let again = ready(n1.cp.mark_drain(Drain {
        requested_at_ms: NOW + 5,
        ..drain_of(&n2, true)
    }))
    .unwrap();
    assert_eq!(again.value, drain_of(&n2, true));
    assert_eq!(
        ready(n2.cp.drain(n2.id.clone())).unwrap(),
        Some(again.clone())
    );
    assert_eq!(ready(n2.cp.drain(n1.id.clone())).unwrap(), None);
    assert_eq!(ready(n2.cp.drains()).unwrap(), [again]);
    // No creation and no move goes to it.
    assert_eq!(
        conflict_of(ready(n1.cp.create_graph(new_graph(&graph("g_2"), &n2)))),
        Conflict::NodeDraining
    );
    assert_eq!(
        conflict_of(ready(n1.cp.request_move(move_to(
            &g1,
            &n2,
            0,
            Room::UNBOUNDED
        )))),
        Conflict::NodeDraining
    );
    // Its drain ended, it takes them again; ending it twice changes nothing.
    ready(n1.cp.clear_drain(n2.id.clone())).unwrap();
    let revision = ready(n1.cp.current_revision()).unwrap();
    ready(n1.cp.clear_drain(n2.id.clone())).unwrap();
    assert_eq!(ready(n1.cp.current_revision()).unwrap(), revision);
    assert!(ready(n1.cp.drains()).unwrap().is_empty());
    created(ready(n1.cp.create_graph(new_graph(&graph("g_2"), &n2))).unwrap());
    // A node that is not registered is not drained.
    assert_eq!(
        conflict_of(ready(n1.cp.mark_drain(Drain {
            node: node("n9"),
            ..drain_of(&n1, false)
        }))),
        Conflict::NodeNotRegistered
    );
}

// ----- Record updates and deletion ----------------------------------------------

#[test]
fn record_updates_are_guarded_on_the_entry_revision() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let id = active_graph(&n1, "g_1");
    let read = entry(&n2.cp, &id);
    let updated = ready(
        n2.cp
            .update_record(id.clone(), read.revision, "{\"name\":\"b\"}".into()),
    )
    .unwrap();
    assert_eq!(updated.value.record, "{\"name\":\"b\"}");
    assert!(updated.revision > read.revision);
    // A second writer with the old revision loses.
    assert_eq!(
        conflict_of(ready(n1.cp.update_record(
            id.clone(),
            read.revision,
            "{}".into()
        ))),
        Conflict::RevisionMismatch {
            current: Some(updated.revision)
        }
    );
    assert!(matches!(
        ready(n1.cp.update_record(
            id.clone(),
            updated.revision,
            "x".repeat(MAX_RECORD_BYTES + 1)
        )),
        Err(ControlPlaneError::Invalid(_))
    ));
    let deleting = ready(n1.cp.mark_deleting(id.clone(), updated.revision)).unwrap();
    assert_eq!(
        conflict_of(ready(n1.cp.update_record(
            id.clone(),
            deleting.revision,
            "{}".into()
        ))),
        Conflict::GraphState {
            state: GraphState::Deleting
        }
    );
    assert_eq!(
        conflict_of(ready(n1.cp.update_record(
            graph("g_x"),
            Revision::ZERO,
            "{}".into()
        ))),
        Conflict::GraphNotFound
    );
}

#[test]
fn deletion_is_marked_then_removed_by_the_owner_or_by_anyone_once_no_claim_exists() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let id = active_graph(&n1, "g_1");
    let current = entry(&n2.cp, &id);
    // Removal needs the mark.
    assert_eq!(
        conflict_of(ready(n2.cp.remove_graph(
            id.clone(),
            current.revision,
            n2.id.clone()
        ))),
        Conflict::GraphState {
            state: GraphState::Active
        }
    );
    assert_eq!(
        conflict_of(ready(n2.cp.mark_deleting(id.clone(), Revision::ZERO))),
        Conflict::RevisionMismatch {
            current: Some(current.revision)
        }
    );
    let deleting = ready(n2.cp.mark_deleting(id.clone(), current.revision)).unwrap();
    // Marking again returns the entry unchanged.
    assert_eq!(
        ready(n2.cp.mark_deleting(id.clone(), Revision::ZERO)).unwrap(),
        deleting
    );
    // While the owner holds its claim, only it may remove the entry.
    assert_eq!(
        conflict_of(ready(n2.cp.remove_graph(
            id.clone(),
            deleting.revision,
            n2.id.clone()
        ))),
        Conflict::ClaimHeld {
            owner: n1.id.clone(),
            epoch: Epoch::new(1)
        }
    );
    // The owner is lost: its lease expires, and any node removes the entry.
    plane.advance(Duration::from_secs(TTL));
    assert_eq!(
        conflict_of(ready(n2.cp.remove_graph(
            id.clone(),
            Revision::ZERO,
            n2.id.clone()
        ))),
        Conflict::RevisionMismatch {
            current: Some(deleting.revision)
        }
    );
    ready(
        n2.cp
            .remove_graph(id.clone(), deleting.revision, n2.id.clone()),
    )
    .unwrap();
    assert_eq!(ready(n2.cp.graph(id.clone())).unwrap(), None);
    assert_eq!(
        conflict_of(ready(n2.cp.remove_graph(
            id,
            deleting.revision,
            n2.id.clone()
        ))),
        Conflict::GraphNotFound
    );
}

#[test]
fn the_owner_removes_its_own_claim_with_the_entry() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let id = active_graph(&n1, "g_1");
    let deleting = ready(n1.cp.mark_deleting(id.clone(), entry(&n1.cp, &id).revision)).unwrap();
    // A deleting graph cannot be claimed again.
    ready(n1.cp.release(id.clone(), n1.id.clone(), Epoch::new(1))).unwrap();
    assert_eq!(
        conflict_of(n1.claim(&id, 1)),
        Conflict::GraphState {
            state: GraphState::Deleting
        }
    );
    let id2 = active_graph(&n1, "g_2");
    let deleting2 = ready(
        n1.cp
            .mark_deleting(id2.clone(), entry(&n1.cp, &id2).revision),
    )
    .unwrap();
    ready(
        n1.cp
            .remove_graph(id2.clone(), deleting2.revision, n1.id.clone()),
    )
    .unwrap();
    assert_eq!(ready(n1.cp.claim_of(id2)).unwrap(), None);
    ready(n1.cp.remove_graph(id, deleting.revision, n1.id.clone())).unwrap();
}

#[test]
fn listing_is_per_tenant_and_paged_in_identifier_order() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    for id in ["g_c", "g_a", "g_b", "g_d"] {
        created(ready(n1.cp.create_graph(new_graph(&graph(id), &n1))).unwrap());
    }
    let mut other = new_graph(&graph("g_aa"), &n1);
    other.tenant = TenantId::named("other").unwrap();
    created(ready(n1.cp.create_graph(other)).unwrap());
    let ids = |page: &GraphPage| {
        page.entries
            .iter()
            .map(|entry| entry.value.graph.as_str().to_owned())
            .collect::<Vec<_>>()
    };
    let first = ready(n1.cp.list_graphs(acme(), None, 2)).unwrap();
    assert_eq!(ids(&first), ["g_a", "g_b"]);
    assert_eq!(first.next_after, Some(graph("g_b")));
    let second = ready(n1.cp.list_graphs(acme(), first.next_after, 2)).unwrap();
    assert_eq!(ids(&second), ["g_c", "g_d"]);
    assert_eq!(second.next_after, None);
    // A limit of 0 is clamped to 1.
    assert_eq!(
        ready(n1.cp.list_graphs(acme(), None, 0))
            .unwrap()
            .entries
            .len(),
        1
    );
    assert_eq!(
        ready(n1.cp.list_graphs(TenantId::local_default(), None, 10))
            .unwrap()
            .entries,
        vec![]
    );
    // The whole catalog spans the tenants, in the same order.
    let all = ready(n1.cp.all_graphs(None, 3)).unwrap();
    assert_eq!(ids(&all), ["g_a", "g_aa", "g_b"]);
    let rest = ready(n1.cp.all_graphs(all.next_after, 3)).unwrap();
    assert_eq!(ids(&rest), ["g_c", "g_d"]);
    assert_eq!(rest.next_after, None);
    assert_eq!(ready(n1.cp.all_graphs(None, 0)).unwrap().entries.len(), 1);
}

// ----- Claims -------------------------------------------------------------------

#[test]
fn a_claim_requires_ownership_epoch_registration_and_a_live_lease() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let id = graph("g_1");
    created(ready(n1.cp.create_graph(new_graph(&id, &n1))).unwrap());
    assert_eq!(
        conflict_of(n2.claim(&id, 0)),
        Conflict::NotOwner {
            owner: n1.id.clone()
        }
    );
    assert_eq!(
        conflict_of(n1.claim(&id, 3)),
        Conflict::EpochMismatch {
            current: Epoch::ZERO
        }
    );
    assert_eq!(
        conflict_of(n1.claim(&graph("g_x"), 0)),
        Conflict::GraphNotFound
    );
    // A lease the node is not registered under.
    let other = ready(n1.cp.grant_lease(LeaseTtl::from_secs(TTL).unwrap()))
        .unwrap()
        .lease;
    let request = ClaimRequest {
        lease: other,
        ..n1.claim_request(&id, 0)
    };
    assert_eq!(
        conflict_of(ready(n1.cp.claim(request))),
        Conflict::NodeNotRegistered
    );
    // A lease that does not exist.
    let request = ClaimRequest {
        lease: LeaseId::new(999),
        ..n1.claim_request(&id, 0)
    };
    assert_eq!(
        conflict_of(ready(n1.cp.claim(request))),
        Conflict::LeaseNotFound {
            lease: LeaseId::new(999)
        }
    );
    let claim = n1.claim(&id, 0).unwrap();
    assert_eq!(
        claim.value,
        Claim {
            graph: id.clone(),
            owner: n1.id.clone(),
            epoch: Epoch::new(1),
            lease: n1.lease
        }
    );
    assert_eq!(entry(&n1.cp, &id).value.epoch, Epoch::new(1));
    assert_eq!(
        entry(&n1.cp, &id).revision,
        claim.revision,
        "one transaction"
    );
}

#[test]
fn a_claim_while_an_old_claim_lives_is_refused_even_for_the_same_node() {
    let plane = MemoryControlPlane::new();
    let mut n1 = Node::join(&plane, "n1");
    let id = active_graph(&n1, "g_1");
    let held = Conflict::ClaimHeld {
        owner: n1.id.clone(),
        epoch: Epoch::new(1),
    };
    assert_eq!(conflict_of(n1.claim(&id, 1)), held);
    // A new lease (as after a restart while the old lease still lives) does
    // not help: the old process's claim may still produce commits.
    let fresh = ready(n1.cp.grant_lease(LeaseTtl::from_secs(TTL).unwrap()))
        .unwrap()
        .lease;
    assert_eq!(
        conflict_of(ready(n1.cp.register_node(registration(&n1.id, fresh)))),
        Conflict::NodeRegistered { lease: n1.lease }
    );
    // Only the expiry of the old lease frees the graph.
    plane.advance(Duration::from_secs(TTL));
    n1.rejoin();
    assert_eq!(n1.claim(&id, 1).unwrap().value.epoch, Epoch::new(2));
}

#[test]
fn every_re_claim_increments_the_epoch() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let id = active_graph(&n1, "g_1");
    for epoch in 1..5 {
        ready(n1.cp.release(id.clone(), n1.id.clone(), Epoch::new(epoch))).unwrap();
        let claim = n1.claim(&id, epoch).unwrap();
        assert_eq!(claim.value.epoch, Epoch::new(epoch + 1));
        assert_eq!(entry(&n1.cp, &id).value.epoch, Epoch::new(epoch + 1));
    }
    // A stale expected epoch (a node that recorded an older claim) is refused.
    ready(n1.cp.release(id.clone(), n1.id.clone(), Epoch::new(5))).unwrap();
    assert_eq!(
        conflict_of(n1.claim(&id, 4)),
        Conflict::EpochMismatch {
            current: Epoch::new(5)
        }
    );
}

#[test]
fn release_requires_the_holder_at_its_epoch() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let id = active_graph(&n1, "g_1");
    assert_eq!(
        conflict_of(ready(n2.cp.release(
            id.clone(),
            n2.id.clone(),
            Epoch::new(1)
        ))),
        Conflict::ClaimNotHeld
    );
    assert_eq!(
        conflict_of(ready(n1.cp.release(
            id.clone(),
            n1.id.clone(),
            Epoch::new(2)
        ))),
        Conflict::ClaimNotHeld
    );
    ready(n1.cp.release(id.clone(), n1.id.clone(), Epoch::new(1))).unwrap();
    assert_eq!(
        conflict_of(ready(n1.cp.release(id, n1.id.clone(), Epoch::new(1)))),
        Conflict::ClaimNotHeld
    );
}

#[test]
fn a_claim_whose_answer_was_lost_is_visible_and_not_repeated() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let id = graph("g_1");
    created(ready(n1.cp.create_graph(new_graph(&id, &n1))).unwrap());
    n1.cp.inject(Fault::LostAnswer);
    let lost = n1.claim(&id, 0);
    assert!(
        lost.as_ref()
            .is_err_and(ControlPlaneError::may_have_applied),
        "{lost:?}"
    );
    // The node reads the outcome: the catalog epoch is the one it recorded.
    assert_eq!(entry(&n1.cp, &id).value.epoch, Epoch::new(1));
    assert_eq!(
        ready(n1.cp.claim_of(id)).unwrap().unwrap().value.owner,
        n1.id
    );
}

#[test]
fn an_undelivered_claim_changes_nothing() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let id = graph("g_1");
    created(ready(n1.cp.create_graph(new_graph(&id, &n1))).unwrap());
    n1.cp.inject(Fault::Unavailable);
    let refused = n1.claim(&id, 0);
    assert!(matches!(refused, Err(ControlPlaneError::Unavailable(_))));
    assert_eq!(n1.cp.pending_faults(), 0);
    // A local record of epoch 1 with catalog epoch 0 is "one less": the node
    // claims again rather than quarantining its copy.
    assert_eq!(entry(&n1.cp, &id).value.epoch, Epoch::ZERO);
    assert_eq!(n1.claim(&id, 0).unwrap().value.epoch, Epoch::new(1));
}

#[test]
fn a_cut_off_node_changes_nothing_and_loses_its_claims_when_its_lease_expires() {
    let plane = MemoryControlPlane::new();
    let mut n1 = Node::join(&plane, "n1");
    let id = active_graph(&n1, "g_1");
    n1.cp.set_reachable(false);
    assert!(matches!(n1.renew(), Err(ControlPlaneError::Unavailable(_))));
    plane.advance(Duration::from_secs(TTL));
    n1.cp.set_reachable(true);
    assert_eq!(
        conflict_of(n1.renew()),
        Conflict::LeaseNotFound { lease: n1.lease }
    );
    assert_eq!(ready(n1.cp.claim_of(id.clone())).unwrap(), None);
    // Back, it takes a new lease and claims the next epoch.
    n1.rejoin();
    assert_eq!(n1.claim(&id, 1).unwrap().value.epoch, Epoch::new(2));
}

#[test]
fn adoption_makes_the_adopter_owner_at_the_next_epoch_only_once_the_owner_is_lost() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let n3 = Node::join(&plane, "n3");
    let id = active_graph(&n1, "g_1");
    let adopt = |by: &Node, previous: &Node, expected| {
        ready(
            by.cp
                .adopt(by.claim_request(&id, expected), previous.id.clone()),
        )
    };
    assert_eq!(
        conflict_of(adopt(&n2, &n1, 1)),
        Conflict::ClaimHeld {
            owner: n1.id.clone(),
            epoch: Epoch::new(1)
        }
    );
    ready(n1.cp.revoke_lease(n1.lease)).unwrap();
    assert_eq!(
        conflict_of(adopt(&n2, &n3, 1)),
        Conflict::NotOwner {
            owner: n1.id.clone()
        }
    );
    assert_eq!(
        conflict_of(adopt(&n2, &n1, 0)),
        Conflict::EpochMismatch {
            current: Epoch::new(1)
        }
    );
    let claim = adopt(&n2, &n1, 1).unwrap();
    assert_eq!(claim.value.epoch, Epoch::new(2));
    assert_eq!(entry(&n2.cp, &id).value.owner, n2.id);
    assert_eq!(entry(&n2.cp, &id).value.epoch, Epoch::new(2));
}

// ----- Migrations ---------------------------------------------------------------

#[test]
fn a_migration_begins_only_from_the_claiming_owner_of_an_active_graph() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let id = active_graph(&n1, "g_1");
    let request = |source: &Node, destination: &Node, graph: &GraphId| NewMigration {
        graph: graph.clone(),
        source: source.id.clone(),
        destination: destination.id.clone(),
        token: TransferToken::generate().unwrap(),
    };
    assert!(matches!(
        ready(n1.cp.begin_migration(request(&n1, &n1, &id))),
        Err(ControlPlaneError::Invalid(_))
    ));
    assert_eq!(
        conflict_of(ready(n1.cp.begin_migration(request(&n2, &n1, &id)))),
        Conflict::NotOwner {
            owner: n1.id.clone()
        }
    );
    assert_eq!(
        conflict_of(ready(n1.cp.begin_migration(request(
            &n1,
            &n2,
            &graph("g_x")
        )))),
        Conflict::GraphNotFound
    );
    // A loading graph does not move.
    let loading = graph("g_2");
    created(ready(n1.cp.create_graph(new_graph(&loading, &n1))).unwrap());
    assert_eq!(
        conflict_of(ready(n2.cp.begin_migration(request(&n1, &n2, &loading)))),
        Conflict::GraphState {
            state: GraphState::Loading
        }
    );
    // A source without its claim does not move the graph.
    ready(n1.cp.release(id.clone(), n1.id.clone(), Epoch::new(1))).unwrap();
    assert_eq!(
        conflict_of(ready(n2.cp.begin_migration(request(&n1, &n2, &id)))),
        Conflict::ClaimNotHeld
    );
    n1.claim(&id, 1).unwrap();
    let record = ready(n2.cp.begin_migration(request(&n1, &n2, &id))).unwrap();
    assert_eq!(record.value.state, MigrationState::Copying);
    assert_eq!(record.value.epoch, Epoch::new(2));
    assert_eq!(
        conflict_of(ready(n2.cp.begin_migration(request(&n1, &n2, &id)))),
        Conflict::MigrationOpen
    );
    // An open migration blocks the deletion mark.
    assert_eq!(
        conflict_of(ready(
            n2.cp.mark_deleting(id.clone(), entry(&n2.cp, &id).revision)
        )),
        Conflict::MigrationOpen
    );
}

#[test]
fn a_full_move_hands_the_graph_over_at_the_next_epoch() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let id = active_graph(&n1, "g_1");
    let (copying, _) = begin(&n1, &n2, &id);
    // The source records P.
    let cutover = ready(
        n1.cp
            .enter_cutover(id.clone(), copying.revision, CutoverPosition(42)),
    )
    .unwrap();
    assert_eq!(
        cutover.value.state,
        MigrationState::Cutover {
            position: CutoverPosition(42)
        }
    );
    // The destination commits; the catalog names it, at the same epoch.
    let committed = ready(n2.cp.commit_migration(id.clone(), cutover.revision)).unwrap();
    assert_eq!(
        committed.value.state,
        MigrationState::Committed {
            position: CutoverPosition(42)
        }
    );
    let after = entry(&n2.cp, &id);
    assert_eq!(
        (after.value.owner.clone(), after.value.epoch),
        (n2.id.clone(), Epoch::new(1))
    );
    assert_eq!(after.revision, committed.revision, "one transaction");
    // The destination cannot claim until the source released its claim.
    assert_eq!(
        conflict_of(n2.claim(&id, 1)),
        Conflict::ClaimHeld {
            owner: n1.id.clone(),
            epoch: Epoch::new(1)
        }
    );
    ready(n1.cp.release(id.clone(), n1.id.clone(), Epoch::new(1))).unwrap();
    assert_eq!(n2.claim(&id, 1).unwrap().value.epoch, Epoch::new(2));
    // The old owner cannot claim any more.
    assert_eq!(
        conflict_of(n1.claim(&id, 2)),
        Conflict::NotOwner {
            owner: n2.id.clone()
        }
    );
    // The terminal record is cleared.
    assert_eq!(
        conflict_of(ready(n2.cp.clear_migration(id.clone(), Revision::ZERO))),
        Conflict::RevisionMismatch {
            current: Some(committed.revision)
        }
    );
    ready(n2.cp.clear_migration(id.clone(), committed.revision)).unwrap();
    assert_eq!(ready(n2.cp.migration(id.clone())).unwrap(), None);
    assert_eq!(
        conflict_of(ready(n2.cp.clear_migration(id, committed.revision))),
        Conflict::MigrationNotFound
    );
}

#[test]
fn cutover_requires_a_copying_record_and_the_source_still_owning_at_its_epoch() {
    let plane = MemoryControlPlane::new();
    let mut n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let id = active_graph(&n1, "g_1");
    let (copying, _) = begin(&n1, &n2, &id);
    let source = n1.cp.clone();
    let enter = |revision| ready(source.enter_cutover(id.clone(), revision, CutoverPosition(7)));
    assert_eq!(
        conflict_of(enter(Revision::ZERO)),
        Conflict::RevisionMismatch {
            current: Some(copying.revision)
        }
    );
    assert_eq!(
        conflict_of(ready(n1.cp.enter_cutover(
            graph("g_x"),
            copying.revision,
            CutoverPosition(7)
        ))),
        Conflict::MigrationNotFound
    );
    // The source lost its lease during the copy and claimed again: the
    // record's epoch is stale, so the move cannot reach cutover.
    plane.advance(Duration::from_secs(TTL));
    n1.rejoin();
    assert_eq!(conflict_of(enter(copying.revision)), Conflict::ClaimNotHeld);
    n1.claim(&id, 1).unwrap();
    assert_eq!(
        conflict_of(enter(copying.revision)),
        Conflict::EpochMismatch {
            current: Epoch::new(2)
        }
    );
    let aborted = ready(n2.cp.abort_migration(id.clone(), copying.revision)).unwrap();
    assert_eq!(
        conflict_of(enter(aborted.revision)),
        Conflict::MigrationState {
            state: MigrationState::Aborted
        }
    );
}

#[test]
fn commit_requires_cutover_and_an_unchanged_epoch() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let id = active_graph(&n1, "g_1");
    let (copying, _) = begin(&n1, &n2, &id);
    assert_eq!(
        conflict_of(ready(n2.cp.commit_migration(id.clone(), copying.revision))),
        Conflict::MigrationState {
            state: MigrationState::Copying
        }
    );
    let cutover = ready(
        n1.cp
            .enter_cutover(id.clone(), copying.revision, CutoverPosition(9)),
    )
    .unwrap();
    assert_eq!(
        conflict_of(ready(n2.cp.commit_migration(id.clone(), copying.revision))),
        Conflict::RevisionMismatch {
            current: Some(cutover.revision)
        }
    );
    assert_eq!(
        conflict_of(ready(
            n2.cp.commit_migration(graph("g_x"), cutover.revision)
        )),
        Conflict::MigrationNotFound
    );
    // No claim can be taken during the cutover, so the epoch cannot move...
    ready(n1.cp.revoke_lease(n1.lease)).unwrap();
    let n1b = Node::join(&plane, "n1");
    assert_eq!(conflict_of(n1b.claim(&id, 1)), Conflict::MigrationInCutover);
    assert_eq!(
        conflict_of(ready(
            n1b.cp.adopt(n1b.claim_request(&id, 1), n1.id.clone())
        )),
        Conflict::MigrationInCutover
    );
    // ...and the commit still succeeds once the source's claim is gone.
    let committed = ready(n2.cp.commit_migration(id.clone(), cutover.revision)).unwrap();
    // A retry after a lost answer returns the committed record.
    assert_eq!(
        ready(n2.cp.commit_migration(id, cutover.revision)).unwrap(),
        committed
    );
}

#[test]
fn commit_wins_against_a_later_abort() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let id = active_graph(&n1, "g_1");
    let (copying, _) = begin(&n1, &n2, &id);
    let cutover = ready(
        n1.cp
            .enter_cutover(id.clone(), copying.revision, CutoverPosition(5)),
    )
    .unwrap();
    // Both parties read the record in cutover; the destination commits first.
    let read_by_source = record(&n1.cp, &id);
    assert_eq!(read_by_source, cutover);
    ready(n2.cp.commit_migration(id.clone(), cutover.revision)).unwrap();
    assert_eq!(
        conflict_of(ready(
            n1.cp.abort_migration(id.clone(), read_by_source.revision)
        )),
        Conflict::MigrationCommitted
    );
    assert_eq!(
        entry(&n1.cp, &id).value.owner,
        n2.id,
        "the source releases its claim after reading committed"
    );
}

#[test]
fn abort_wins_against_a_later_commit() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let id = active_graph(&n1, "g_1");
    let (copying, _) = begin(&n1, &n2, &id);
    let cutover = ready(
        n1.cp
            .enter_cutover(id.clone(), copying.revision, CutoverPosition(5)),
    )
    .unwrap();
    // The cutover bound passed; the source aborts first.
    let aborted = ready(n1.cp.abort_migration(id.clone(), cutover.revision)).unwrap();
    assert_eq!(aborted.value.state, MigrationState::Aborted);
    assert_eq!(
        conflict_of(ready(n2.cp.commit_migration(id.clone(), cutover.revision))),
        Conflict::MigrationAborted
    );
    // The source stays the owner under the same epoch, and resumes writes.
    let after = entry(&n1.cp, &id);
    assert_eq!(
        (after.value.owner.clone(), after.value.epoch),
        (n1.id.clone(), Epoch::new(1))
    );
    // Aborting again returns the aborted record.
    assert_eq!(
        ready(n2.cp.abort_migration(id.clone(), Revision::ZERO)).unwrap(),
        aborted
    );
    // A new move can begin; it replaces the terminal record.
    let (again, _) = begin(&n1, &n2, &id);
    assert_eq!(again.value.state, MigrationState::Copying);
}

#[test]
fn a_late_commit_after_an_abort_and_a_new_move_is_refused() {
    // ADR 0028, alternative "guard the commit on the epoch only": an abort
    // does not change the epoch, so the revision guard is what stops a late
    // commit after the source resumed.
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let id = active_graph(&n1, "g_1");
    let (copying, _) = begin(&n1, &n2, &id);
    let cutover = ready(
        n1.cp
            .enter_cutover(id.clone(), copying.revision, CutoverPosition(5)),
    )
    .unwrap();
    let aborted = ready(n1.cp.abort_migration(id.clone(), cutover.revision)).unwrap();
    ready(n1.cp.clear_migration(id.clone(), aborted.revision)).unwrap();
    let (second, _) = begin(&n1, &n2, &id);
    let second_cutover = ready(n1.cp.enter_cutover(
        id.clone(),
        second.revision,
        CutoverPosition(8),
    ))
    .unwrap();
    assert_eq!(
        second_cutover.value.epoch, cutover.value.epoch,
        "same epoch"
    );
    assert_eq!(
        conflict_of(ready(n2.cp.commit_migration(id.clone(), cutover.revision))),
        Conflict::RevisionMismatch {
            current: Some(second_cutover.revision)
        }
    );
}

#[test]
fn an_abort_whose_answer_was_lost_is_learned_by_reading() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let id = active_graph(&n1, "g_1");
    let (copying, _) = begin(&n1, &n2, &id);
    let cutover = ready(
        n1.cp
            .enter_cutover(id.clone(), copying.revision, CutoverPosition(5)),
    )
    .unwrap();
    n1.cp.inject(Fault::LostAnswer);
    assert!(
        ready(n1.cp.abort_migration(id.clone(), cutover.revision))
            .is_err_and(|error| error.may_have_applied())
    );
    // Writes stay suspended until a read settles it.
    assert_eq!(record(&n1.cp, &id).value.state, MigrationState::Aborted);
    assert_eq!(
        conflict_of(ready(n2.cp.commit_migration(id, cutover.revision))),
        Conflict::MigrationAborted
    );
}

#[test]
fn a_cut_off_source_cannot_abort_and_no_node_takes_the_graph() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let n3 = Node::join(&plane, "n3");
    let id = active_graph(&n1, "g_1");
    let (copying, _) = begin(&n1, &n2, &id);
    let cutover = ready(
        n1.cp
            .enter_cutover(id.clone(), copying.revision, CutoverPosition(5)),
    )
    .unwrap();
    n1.cp.set_reachable(false);
    assert!(matches!(
        ready(n1.cp.abort_migration(id.clone(), cutover.revision)),
        Err(ControlPlaneError::Unavailable(_))
    ));
    // The bound expires while etcd is unreachable for the source; its lease
    // expires too. Nobody can claim or adopt during the cutover.
    plane.advance(Duration::from_secs(TTL));
    assert_eq!(
        conflict_of(ready(n3.cp.adopt(n3.claim_request(&id, 1), n1.id.clone()))),
        Conflict::MigrationInCutover
    );
    assert_eq!(
        record(&n3.cp, &id).value.state,
        MigrationState::Cutover {
            position: CutoverPosition(5)
        }
    );
    assert_eq!(entry(&n3.cp, &id).value.owner, n1.id);
}

#[test]
fn transfers_are_accepted_only_for_the_open_migration_its_destination_epoch_and_token() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let n3 = Node::join(&plane, "n3");
    let id = active_graph(&n1, "g_1");
    let (copying, token) = begin(&n1, &n2, &id);
    let verify = |graph: &GraphId, epoch: u64, destination: &Node, token: String| {
        ready(n1.cp.verify_transfer(TransferRequest {
            graph: graph.clone(),
            epoch: Epoch::new(epoch),
            destination: destination.id.clone(),
            token,
        }))
    };
    assert_eq!(verify(&id, 1, &n2, token.expose_hex()).unwrap(), copying);
    let other = TransferToken::generate().unwrap().expose_hex();
    for refused in [
        verify(&id, 1, &n2, other),
        verify(&id, 2, &n2, token.expose_hex()),
        verify(&id, 1, &n3, token.expose_hex()),
        verify(&graph("g_x"), 1, &n2, token.expose_hex()),
        verify(&id, 1, &n2, String::new()),
    ] {
        assert_eq!(conflict_of(refused), Conflict::TransferRefused);
    }
    // Once the migration is terminal, its token is refused.
    ready(n2.cp.abort_migration(id.clone(), copying.revision)).unwrap();
    assert_eq!(
        conflict_of(verify(&id, 1, &n2, token.expose_hex())),
        Conflict::TransferRefused
    );
}

#[test]
fn clearing_an_open_migration_is_refused() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let id = active_graph(&n1, "g_1");
    let (copying, _) = begin(&n1, &n2, &id);
    assert_eq!(
        conflict_of(ready(n2.cp.clear_migration(id, copying.revision))),
        Conflict::MigrationOpen
    );
}

#[test]
fn removing_a_graph_removes_its_terminal_migration() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let n2 = Node::join(&plane, "n2");
    let id = active_graph(&n1, "g_1");
    let (copying, _) = begin(&n1, &n2, &id);
    ready(n2.cp.abort_migration(id.clone(), copying.revision)).unwrap();
    let deleting = ready(n1.cp.mark_deleting(id.clone(), entry(&n1.cp, &id).revision)).unwrap();
    ready(
        n1.cp
            .remove_graph(id.clone(), deleting.revision, n1.id.clone()),
    )
    .unwrap();
    assert_eq!(ready(n1.cp.migration(id)).unwrap(), None);
}

// ----- Watches ------------------------------------------------------------------

#[test]
fn watches_deliver_changes_in_revision_order_within_their_scope() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let start = ready(n1.cp.current_revision()).unwrap();
    let mut all = ready(n1.cp.watch(WatchScope::All, start)).unwrap();
    let mut claims = ready(n1.cp.watch(WatchScope::Claims, start)).unwrap();
    let mut one = ready(n1.cp.watch(WatchScope::Graph(graph("g_2")), start)).unwrap();
    assert!(poll_once(all.next()).is_none(), "nothing yet");
    let id = active_graph(&n1, "g_1");
    let id2 = active_graph(&n1, "g_2");
    let mut revisions = Vec::new();
    while let Some(event) = poll_once(all.next()) {
        revisions.push(event.unwrap().revision);
    }
    assert_eq!(
        revisions.len(),
        8,
        "create, claim (entry and claim), activate, for two graphs"
    );
    assert!(revisions.is_sorted());
    let first_claim = poll_once(claims.next()).unwrap().unwrap();
    assert!(matches!(&first_claim.change, Change::Claim(claim) if claim.value.graph == id));
    let first_of_g2 = poll_once(one.next()).unwrap().unwrap();
    assert_eq!(first_of_g2.change.graph(), Some(&id2));
    // Lease expiry removes both claims in one revision.
    plane.advance(Duration::from_secs(TTL));
    let _ = poll_once(claims.next()).unwrap().unwrap();
    let removed_a = poll_once(claims.next()).unwrap().unwrap();
    let removed_b = poll_once(claims.next()).unwrap().unwrap();
    assert_eq!(removed_a.change, Change::ClaimRemoved(id));
    assert_eq!(removed_b.change, Change::ClaimRemoved(id2));
    assert_eq!(removed_a.revision, removed_b.revision);
    let mut nodes = ready(n1.cp.watch(WatchScope::Nodes, Revision::ZERO)).unwrap();
    assert!(matches!(
        poll_once(nodes.next()).unwrap().unwrap().change,
        Change::Node(_)
    ));
    assert_eq!(
        poll_once(nodes.next()).unwrap().unwrap().change,
        Change::NodeRemoved(n1.id.clone())
    );
}

#[test]
fn a_watch_resumes_after_a_revision_and_fails_once_it_is_compacted() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let id = active_graph(&n1, "g_1");
    let middle = entry(&n1.cp, &id).revision;
    ready(n1.cp.release(id.clone(), n1.id.clone(), Epoch::new(1))).unwrap();
    let mut watch = ready(
        n1.cp
            .watch(WatchScope::Catalog, Revision::new(middle.get() - 1)),
    )
    .unwrap();
    assert_eq!(poll_once(watch.next()).unwrap().unwrap().revision, middle);
    assert!(poll_once(watch.next()).is_none());
    // A watch that has not read everything fails once history is compacted.
    let mut lagging = ready(n1.cp.watch(WatchScope::All, Revision::ZERO)).unwrap();
    let now = ready(n1.cp.current_revision()).unwrap();
    plane.compact(now);
    assert_eq!(
        poll_once(lagging.next()).unwrap(),
        Err(ControlPlaneError::Compacted {
            compact_revision: now
        })
    );
    assert!(matches!(
        ready(n1.cp.watch(WatchScope::All, Revision::ZERO)),
        Err(ControlPlaneError::Compacted { .. })
    ));
    // A watch that was up to date keeps working.
    assert!(poll_once(watch.next()).is_none());
    let mut fresh = ready(n1.cp.watch(WatchScope::Claims, now)).unwrap();
    n1.claim(&id, 1).unwrap();
    assert!(matches!(
        poll_once(fresh.next()).unwrap().unwrap().change,
        Change::Claim(_)
    ));
}

#[test]
fn a_watch_breaks_while_its_connection_is_cut_off() {
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let mut watch = ready(n1.cp.watch(WatchScope::All, Revision::ZERO)).unwrap();
    n1.cp.set_reachable(false);
    assert!(matches!(
        poll_once(watch.next()),
        Some(Err(ControlPlaneError::Unavailable(_)))
    ));
}

#[test]
fn a_pending_watch_is_woken_by_a_change() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;

    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let plane = MemoryControlPlane::new();
    let n1 = Node::join(&plane, "n1");
    let start = ready(n1.cp.current_revision()).unwrap();
    let mut watch = ready(n1.cp.watch(WatchScope::Catalog, start)).unwrap();
    let count = Arc::new(Count(AtomicUsize::new(0)));
    let waker = Waker::from(Arc::clone(&count));
    {
        let mut next = watch.next();
        assert!(
            next.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
    }
    created(ready(n1.cp.create_graph(new_graph(&graph("g_1"), &n1))).unwrap());
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
    assert!(poll_once(watch.next()).is_some());
}

#[test]
fn the_trait_is_usable_as_a_trait_object() {
    let plane = MemoryControlPlane::new();
    let cp: Box<dyn ControlPlane> = Box::new(plane.connect());
    assert_eq!(ready(cp.current_revision()).unwrap(), Revision::ZERO);
}

#[test]
fn default_plane_shares_its_clock_and_compaction_only_moves_forward() {
    let plane = MemoryControlPlane::default();
    let clock = plane.clock();
    plane.advance(Duration::from_millis(5));
    assert_eq!(clock.now_ms(), plane.clock().now_ms());
    let node = Node::join(&plane, "n1");
    let revision = ready(node.cp.current_revision()).unwrap();
    plane.compact(revision);
    // Compacting again, or to an older revision, changes nothing.
    plane.compact(revision);
    plane.compact(Revision::ZERO);
    assert!(matches!(
        ready(node.cp.watch(WatchScope::All, Revision::ZERO)),
        Err(ControlPlaneError::Compacted { compact_revision }) if compact_revision == revision
    ));
}

#[test]
fn each_plane_is_another_etcd_cluster() {
    let plane = MemoryControlPlane::new();
    let (first, second) = (plane.connect(), plane.connect());
    let id = ready(first.cluster_id()).unwrap();
    assert_eq!(ready(second.cluster_id()).unwrap(), id);
    let rebuilt = MemoryControlPlane::new().connect();
    assert_ne!(ready(rebuilt.cluster_id()).unwrap(), id);
    first.set_reachable(false);
    assert!(matches!(
        ready(first.cluster_id()),
        Err(ControlPlaneError::Unavailable(_))
    ));
}

#[test]
fn simulated_authentication_refuses_what_etcd_would() {
    let plane = MemoryControlPlane::new();
    // A connection that does not authenticate, while authentication is on.
    plane.set_auth_enabled(true);
    let plain = plane.connect();
    assert_eq!(
        ready(plain.current_revision()).unwrap_err(),
        ControlPlaneError::Unavailable("etcdserver: user name is empty".into())
    );
    // A password node that never saw authentication on finds it off at
    // its first operation: fenced.
    plane.set_auth_enabled(false);
    let node = plane.connect_with_auth(&EtcdAuth::password("n1", "/unused"));
    assert_eq!(
        ready(node.current_revision()).unwrap_err(),
        ControlPlaneError::Unavailable(FENCED.into())
    );
    // A probe without an answer proves nothing.
    node.set_reachable(false);
    assert!(matches!(
        ready(node.probe_auth()),
        Err(ControlPlaneError::Unavailable(_))
    ));
    node.set_reachable(true);
    node.inject(Fault::Unavailable);
    assert!(matches!(
        ready(node.probe_auth()),
        Err(ControlPlaneError::Unavailable(_))
    ));
}

fn replicated_by(leader: &Node, g: &GraphId, replica: &Node, in_sync: bool) -> ReplicaSetChange {
    let entry = entry(&leader.cp, g);
    let mut members = BTreeSet::from([leader.id.clone()]);
    if in_sync {
        members.insert(replica.id.clone());
    }
    ReplicaSetChange {
        graph: g.clone(),
        leader: leader.id.clone(),
        epoch: entry.value.epoch,
        expected: entry.revision,
        set: Some(ReplicaSet {
            leaving: BTreeSet::new(),
            replicas: BTreeSet::from([replica.id.clone()]),
            in_sync: members,
            ack: ReplicaAck::InSync { min_in_sync: 2 },
            epoch: entry.value.epoch,
        }),
    }
}

fn promotion(node: &Node, g: &GraphId, epoch: u64) -> PromotionRequest {
    PromotionRequest {
        claim: ClaimRequest {
            graph: g.clone(),
            node: node.id.clone(),
            lease: node.lease,
            expected_epoch: Epoch::new(epoch),
        },
        accept_data_loss: false,
    }
}

/// ADR 0056 decision 8.
#[test]
fn layout_1_holds_no_replica_set() {
    let plane = MemoryControlPlane::with_layout(ManualClock::new(), false);
    let (a, b) = (Node::join(&plane, "a"), Node::join(&plane, "b"));
    let g = active_graph(&a, "g1");
    assert_eq!(
        conflict_of(ready(a.cp.set_replicas(replicated_by(&a, &g, &b, false)))),
        Conflict::ReplicationUnsupported
    );
    assert_eq!(
        conflict_of(ready(b.cp.promote(promotion(&b, &g, 1)))),
        Conflict::ReplicationUnsupported
    );
    assert_eq!(entry(&a.cp, &g).value.replica_set, None);
    let id = GraphId::new("g2").unwrap();
    let created = NewGraph {
        replica_set: replicated_by(&a, &g, &b, false).set,
        ..new_graph(&id, &a)
    };
    assert_eq!(
        conflict_of(ready(a.cp.create_graph(created))),
        Conflict::ReplicationUnsupported
    );
}

/// The leader is lost with its lease; the replica in sync takes the graph,
/// and the old leader, back with a new lease, is one of the replicas.
#[test]
fn a_replica_in_sync_is_promoted_once_the_leaders_claim_is_gone() {
    let clock = ManualClock::new();
    let plane = MemoryControlPlane::per_node(clock.clone());
    let mut a = Node::join(&plane, "a");
    let mut b = Node::join(&plane, "b");
    let g = active_graph(&a, "g1");
    for in_sync in [false, true] {
        let change = replicated_by(&a, &g, &b, in_sync);
        let set = change.set.clone();
        let written = ready(a.cp.set_replicas(change)).unwrap();
        assert_eq!(written.value.replica_set, set);
        assert_eq!(entry(&b.cp, &g), written);
    }
    assert!(matches!(
        conflict_of(ready(b.cp.promote(promotion(&b, &g, 1)))),
        Conflict::ClaimHeld { .. }
    ));
    clock.advance(Duration::from_secs(TTL + 1));
    b.rejoin();
    let claim = ready(b.cp.promote(promotion(&b, &g, 1))).unwrap();
    assert_eq!(
        (claim.value.owner, claim.value.epoch),
        (b.id.clone(), Epoch::new(2))
    );
    let promoted = entry(&b.cp, &g).value;
    assert_eq!(promoted.owner, b.id);
    let set = promoted.replica_set.expect("replicated");
    assert_eq!(set.replicas, BTreeSet::from([a.id.clone()]));
    assert_eq!(set.in_sync, BTreeSet::from([b.id.clone()]));

    a.rejoin();
    assert_eq!(
        conflict_of(a.claim(&g, 1)),
        Conflict::NotOwner {
            owner: b.id.clone()
        }
    );
    // Turning replication off keeps the graph on its leader.
    let off = ReplicaSetChange {
        set: None,
        ..replicated_by(&b, &g, &a, false)
    };
    assert_eq!(
        ready(b.cp.set_replicas(off)).unwrap().value.replica_set,
        None
    );
}

/// Layout 2 (ADR 0037, ADR 0045, ADR 0047): the same transitions write
/// per-node keys, which `KNOTREL_TEST_CONTROL_PLANE_LAYOUT=2` selects for
/// whole suites.
#[test]
fn layout_2_writes_each_record_under_its_node() {
    let plane = MemoryControlPlane::per_node(ManualClock::new());
    let a = Node::join(&plane, "a");
    let g = active_graph(&a, "g1");
    assert_eq!(entry(&a.cp, &g).value.owner, a.id);
    let state = plane.shared.state.lock().unwrap();
    let store = state.per_node.as_ref().expect("layout 2");
    let keys: Vec<String> = store.kv.range("n/a/").map(|(key, _)| key.clone()).collect();
    for key in [
        "n/a/graphs/g1",
        "n/a/created/g1",
        "n/a/claims/g1",
        "n/a/node",
    ] {
        assert!(keys.iter().any(|k| k == key), "{key} in {keys:?}");
    }
}

/// Layout 2: a transition whose designated writer does not exist (here the
/// holder of a graph nobody holds) may only write nothing; a write is a
/// role gap. Rules read the logical view, transfer tokens included.
#[test]
fn layout_2_refuses_a_write_without_a_designated_writer() {
    let plane = MemoryControlPlane::per_node(ManualClock::new());
    let a = Node::join(&plane, "a");
    let b = Node::join(&plane, "b");
    let g = active_graph(&a, "g1");
    let (_, token) = begin(&a, &b, &g);
    let missing = graph("missing");
    let mut state = plane.shared.state.lock().unwrap();
    let read = state
        .transact_per_node(
            Who::Holder(missing.clone()),
            std::slice::from_ref(&g),
            |view| Ok(rules::Plan::raw(Vec::new(), view.token(&g).cloned())),
        )
        .expect("a rule that writes nothing");
    assert_eq!(read, Some(token));
    let refused = state.transact_per_node(Who::Holder(missing.clone()), &[], |_| {
        Ok(rules::Plan::raw(
            vec![rules::Write::DeleteClaim(missing.clone())],
            (),
        ))
    });
    assert!(
        matches!(&refused, Err(ControlPlaneError::Invalid(message)) if message.contains("role gap")),
        "{refused:?}"
    );
    assert_eq!(
        state.claimed(&missing).unwrap_err(),
        ControlPlaneError::Conflict(Conflict::ClaimNotHeld)
    );
}
