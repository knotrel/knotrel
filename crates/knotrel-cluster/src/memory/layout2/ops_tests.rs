//! How the layout-2 adapter refuses writes that no shared rule produces:
//! a plan written by hand reaches each refusal of [`prepare`], so a rule
//! change that would make one reachable cannot slip through as a silent
//! write. Each refusal is the per-node isolation the reader rule relies
//! on (ADR 0037, ADR 0045, ADR 0047). The last tests give the reader
//! values no honest node writes, as the attacker of the model may.

use super::super::kv::Entry;
use super::super::values::Kid;
use super::*;
use crate::model::{
    ClaimRequest, CutoverPosition, GraphState, NewGraph, NewMigration, ReservationRequest, Room,
};
use crate::rules::{self, Plan};

const TTL_MS: u64 = 10_000;

fn id(name: &str) -> ClusterNodeId {
    ClusterNodeId::new(name).expect("valid node id")
}

fn gid(name: &str) -> GraphId {
    GraphId::new(name).expect("valid graph id")
}

fn tenant() -> TenantId {
    TenantId::local_default()
}

/// A store with nodes a, b and c provisioned and registered, and their
/// leases.
struct Fixture {
    plane: Plane,
    leases: BTreeMap<ClusterNodeId, crate::ids::LeaseId>,
}

impl Fixture {
    fn new() -> Self {
        let mut fixture = Self {
            plane: Plane::new(7),
            leases: BTreeMap::new(),
        };
        for x in ["a", "b", "c"] {
            let x = id(x);
            fixture.plane.provision(&x);
            let lease = fixture.plane.kv.grant(TTL_MS, 0);
            let registration = NodeRegistration {
                node: x.clone(),
                lease,
                client_url: "https://x".to_owned(),
                internal_url: "https://x".to_owned(),
                advertised: String::new(),
            };
            fixture.step(&x, |view| rules::register_node(view, registration));
            fixture.leases.insert(x, lease);
        }
        fixture
    }

    fn scope() -> Scope {
        Scope {
            graphs: vec![gid("g"), gid("g2")],
            tenants: vec![tenant()],
            nodes: vec![id("a"), id("b"), id("c")],
        }
    }

    /// Prepares `rule` as `writer`'s transition.
    fn prepare<T: Send + 'static>(
        &self,
        writer: &str,
        rule: impl FnOnce(&LogicalView<'_, '_>) -> ControlPlaneResult<Plan<T>>,
    ) -> ControlPlaneResult<Vec<Txn>> {
        prepare(&self.plane, &id(writer), false, &Self::scope(), rule).map(|p| p.txns)
    }

    /// Prepares and applies `rule` as `writer`'s transition.
    fn step<T: Send + 'static>(
        &mut self,
        writer: &ClusterNodeId,
        rule: impl FnOnce(&LogicalView<'_, '_>) -> ControlPlaneResult<Plan<T>>,
    ) {
        let prepared = prepare(&self.plane, writer, false, &Self::scope(), rule).expect("prepares");
        submit(&mut self.plane, prepared).expect("applies");
    }

    /// Prepares exactly `writes` as `writer`'s transition.
    fn writes(&self, writer: &str, writes: Vec<Write>) -> ControlPlaneResult<Vec<Txn>> {
        self.prepare(writer, move |_| Ok(Plan::raw(writes, ())))
    }

    /// a creates g, claims it at epoch 1 and activates it.
    fn active() -> Self {
        let mut fixture = Self::new();
        let (a, g) = (id("a"), gid("g"));
        let request = NewGraph {
            graph: g.clone(),
            tenant: tenant(),
            record: "r".to_owned(),
            owner: a.clone(),
            creation: None,
            tenant_max_graphs: None,
            reservation: ReservationRequest {
                bytes: 1,
                registration: fixture
                    .plane
                    .reader()
                    .node(&a)
                    .expect("registered")
                    .revision,
                room: Room::UNBOUNDED,
            },
            now_ms: 0,
        };
        fixture.step(&a, |view| rules::create_graph(view, request));
        fixture.claim("a");
        let (graph, owner) = (g.clone(), a.clone());
        fixture.step(&a, |view| {
            rules::activate_graph(view, &graph, &owner, Epoch::new(1))
        });
        fixture
    }

    /// `x` claims g at the epoch readers show.
    fn claim(&mut self, x: &str) {
        let x = id(x);
        let request = ClaimRequest {
            graph: gid("g"),
            node: x.clone(),
            lease: self.leases[&x],
            expected_epoch: self.entry().epoch,
        };
        self.step(&x, |view| rules::claim(view, request, None));
    }

    /// a begins a migration of g to b.
    fn begin(&mut self) {
        let request = NewMigration {
            graph: gid("g"),
            source: id("a"),
            destination: id("b"),
            token: TransferToken::from_hex(&format!("{:064x}", 1)).expect("hex"),
        };
        self.step(&id("a"), |view| rules::begin_migration(view, request));
    }

    /// a commits a handover of g to b and releases its claim (b has not
    /// taken it over).
    fn committed() -> Self {
        let mut fixture = Self::active();
        fixture.begin();
        let g = gid("g");
        let expected = fixture.migration().revision;
        let graph = g.clone();
        fixture.step(&id("a"), |view| {
            rules::enter_cutover(view, &graph, expected, CutoverPosition(0))
        });
        let expected = fixture.migration().revision;
        let graph = g.clone();
        fixture.step(&id("a"), |view| {
            rules::commit_migration(view, &graph, expected)
        });
        let graph = g.clone();
        fixture.step(&id("a"), |view| {
            rules::release(view, &graph, &id("a"), Epoch::new(1))
        });
        fixture
    }

    fn entry(&self) -> CatalogEntry {
        self.plane.reader().entry(&gid("g")).expect("entry").value
    }

    fn migration(&self) -> crate::model::Versioned<MigrationRecord> {
        self.plane
            .reader()
            .migration(&gid("g"))
            .expect("open")
            .record
    }

    fn record(&self, x: &str) -> Record {
        let x = id(x);
        self.plane
            .reader()
            .record(&x, &gid("g"))
            .expect("record")
            .0
            .clone()
    }
}

/// The refusal is a layout-2 role gap naming `what`.
#[track_caller]
fn refused_as_gap(result: ControlPlaneResult<Vec<Txn>>, what: &str) {
    match result {
        Err(ControlPlaneError::Invalid(message)) => {
            assert!(message.contains(what), "{message:?} names {what:?}");
        }
        other => panic!("expected a role gap {what:?}, got {other:?}"),
    }
}

#[track_caller]
fn refused_as(result: ControlPlaneResult<Vec<Txn>>, expected: &Conflict) {
    match result {
        Err(ControlPlaneError::Conflict(conflict)) => assert_eq!(conflict, *expected),
        other => panic!("expected {expected:?}, got {other:?}"),
    }
}

fn new_entry(owner: &str, epoch: u64) -> CatalogEntry {
    CatalogEntry {
        graph: gid("g2"),
        tenant: tenant(),
        record: "r".to_owned(),
        owner: id(owner),
        epoch: Epoch::new(epoch),
        state: GraphState::Loading,
        created_at_ms: 0,
    }
}

#[test]
fn a_new_entry_is_written_only_by_its_owner_at_epoch_zero() {
    let fixture = Fixture::new();
    for (owner, epoch) in [("b", 0), ("a", 1)] {
        refused_as_gap(
            fixture.writes("a", vec![Write::PutEntry(new_entry(owner, epoch))]),
            "not created by its owner",
        );
    }
    refused_as(
        fixture.writes("a", vec![Write::DeleteEntry(gid("g2"))]),
        &Conflict::GraphNotFound,
    );
}

#[test]
fn a_contested_graph_takes_no_write() {
    let mut fixture = Fixture::active();
    // Two records received at epoch 2, each with a receipt a signed: the
    // highest received epoch ties.
    let record = fixture.record("a");
    let signer = fixture.plane.signer(&id("a")).expect("provisioned").clone();
    for x in ["b", "c"] {
        let mut mine = record.clone();
        mine.epoch = Epoch::new(2);
        mine.received = Epoch::new(2);
        mine.receipt = Some(signer.sign(Payload {
            layout_id: 7,
            layout_version: 2,
            graph: gid("g"),
            tenant: tenant(),
            source: id("a"),
            destination: id(x),
            handed_epoch: Epoch::new(1),
            source_received: Epoch::ZERO,
            move_id: 0,
            position: CutoverPosition(0),
            record_digest: super::super::values::Digest::from_u64(0),
            kid: signer.kid.clone(),
        }));
        fixture
            .plane
            .kv
            .seed(graph_key(&id(x), &gid("g")), Value::Record(Box::new(mine)));
    }
    assert!(matches!(
        fixture.plane.reader().current(&gid("g")),
        Current::Contested
    ));
    let entry = CatalogEntry {
        graph: gid("g"),
        ..new_entry("a", 1)
    };
    refused_as_gap(
        fixture.writes("a", vec![Write::PutEntry(entry)]),
        "contested",
    );
}

#[test]
fn a_tombstone_takes_no_entry_and_only_its_holder_deletes() {
    let mut fixture = Fixture::active();
    refused_as_gap(
        fixture.writes("b", vec![Write::DeleteEntry(gid("g"))]),
        "a deletion not written by the holder",
    );
    let entry = fixture.entry();
    refused_as_gap(
        fixture.writes("b", vec![Write::PutEntry(entry.clone())]),
        "by another node",
    );
    let mut record = fixture.record("a");
    record.phase = Phase::Tombstone;
    fixture.plane.kv.seed(
        graph_key(&id("a"), &gid("g")),
        Value::Record(Box::new(record)),
    );
    refused_as(
        fixture.writes("a", vec![Write::PutEntry(entry)]),
        &Conflict::GraphNotFound,
    );
    refused_as_gap(
        fixture.writes("a", vec![Write::DeleteEntry(gid("g"))]),
        "a deletion not written by the holder",
    );
}

#[test]
fn a_change_of_owner_needs_the_source_and_its_committed_migration() {
    let mut fixture = Fixture::active();
    let mut entry = fixture.entry();
    entry.owner = id("b");
    let put = Write::PutEntry(entry.clone());
    refused_as_gap(
        fixture.writes("b", vec![put.clone()]),
        "a commit not written by the source",
    );
    refused_as_gap(
        fixture.writes("a", vec![put.clone()]),
        "a change of owner without a migration",
    );
    let migration = |state| MigrationRecord {
        graph: gid("g"),
        source: id("a"),
        destination: id("b"),
        epoch: Epoch::new(1),
        state,
    };
    refused_as_gap(
        fixture.writes(
            "a",
            vec![
                put.clone(),
                Write::PutMigration(migration(MigrationState::Copying), None),
            ],
        ),
        "a change of owner without a commit",
    );
    let committed = Write::PutMigration(
        migration(MigrationState::Committed {
            position: CutoverPosition(0),
        }),
        None,
    );
    refused_as(
        fixture.writes("a", vec![put.clone(), committed.clone()]),
        &Conflict::MigrationNotFound,
    );
    fixture.begin();
    fixture.plane.signers.remove(&id("a"));
    refused_as_gap(
        fixture.writes("a", vec![put, committed]),
        "a source without a signing key",
    );
}

#[test]
fn between_commit_and_claim_the_record_and_the_graph_stay_unchanged() {
    let fixture = Fixture::committed();
    let entry = fixture.entry();
    assert_eq!(entry.owner, id("b"));
    let mut changed = entry.clone();
    changed.record = "other".to_owned();
    refused_as_gap(
        fixture.writes("a", vec![Write::PutEntry(changed)]),
        "a record change between commit and claim",
    );
    let mut later = entry;
    later.epoch = Epoch::new(5);
    refused_as_gap(
        fixture.writes("b", vec![Write::PutEntry(later)]),
        "a change to a graph between commit and claim",
    );
}

#[test]
fn a_take_over_refuses_a_held_claim_and_an_exhausted_epoch() {
    let mut fixture = Fixture::committed();
    fixture
        .plane
        .kv
        .seed(claim_key(&id("b"), &gid("g")), Value::Claim(Epoch::new(1)));
    let request = || ClaimRequest {
        graph: gid("g"),
        node: id("b"),
        lease: fixture.leases[&id("b")],
        expected_epoch: Epoch::new(1),
    };
    let held = request();
    refused_as(
        fixture.prepare("b", |view| rules::claim(view, held, None)),
        &Conflict::ClaimHeld {
            owner: id("b"),
            epoch: Epoch::new(1),
        },
    );
    let mut fixture = Fixture::committed();
    // An unjustified record with the last epoch: the next one does not
    // exist.
    let mut record = fixture.record("a");
    record.epoch = Epoch::new(u64::MAX);
    record.received = Epoch::new(u64::MAX);
    record.phase = Phase::Holding;
    fixture.plane.kv.seed(
        graph_key(&id("c"), &gid("g")),
        Value::Record(Box::new(record)),
    );
    let exhausted = request();
    refused_as(
        fixture.prepare("b", |view| rules::claim(view, exhausted, None)),
        &Conflict::EpochExhausted,
    );
}

#[test]
fn claims_are_written_and_released_only_by_their_node() {
    let fixture = Fixture::active();
    let claim = Claim {
        graph: gid("g"),
        owner: id("b"),
        epoch: Epoch::new(1),
        lease: fixture.leases[&id("b")],
    };
    refused_as_gap(
        fixture.writes("a", vec![Write::PutClaim(claim)]),
        "a claim for another node",
    );
    refused_as_gap(
        fixture.writes("b", vec![Write::DeleteClaim(gid("g"))]),
        "a release of another node's claim",
    );
    // Releasing a claim nobody holds writes nothing.
    assert_eq!(
        fixture
            .writes("a", vec![Write::DeleteClaim(gid("g2"))])
            .expect("prepares")
            .len(),
        1
    );
}

#[test]
fn migrations_are_written_and_removed_only_by_their_source() {
    let mut fixture = Fixture::active();
    let record = MigrationRecord {
        graph: gid("g"),
        source: id("b"),
        destination: id("c"),
        epoch: Epoch::new(1),
        state: MigrationState::Copying,
    };
    let token = TransferToken::from_hex(&format!("{:064x}", 2)).expect("hex");
    refused_as_gap(
        fixture.writes("a", vec![Write::PutMigration(record.clone(), Some(token))]),
        "a migration not written by its source",
    );
    refused_as(
        fixture.writes("a", vec![Write::PutMigration(record.clone(), None)]),
        &Conflict::MigrationNotFound,
    );
    // Removing a migration nobody started writes nothing.
    assert!(
        fixture
            .writes("a", vec![Write::DeleteMigration(gid("g2"))])
            .is_ok()
    );
    fixture.begin();
    refused_as_gap(
        fixture.writes("b", vec![Write::PutMigration(record, None)]),
        "a migration change not written by its source",
    );
    refused_as_gap(
        fixture.writes("b", vec![Write::DeleteMigration(gid("g"))]),
        "a migration removed by another node",
    );
}

#[test]
fn a_tombstone_hides_the_committed_migration_of_the_source() {
    let mut fixture = Fixture::committed();
    fixture.claim("b");
    // b holds g; the migration readers show is a's committed one.
    assert_eq!(fixture.migration().value.source, id("a"));
    let txns = fixture
        .writes(
            "b",
            vec![
                Write::DeleteEntry(gid("g")),
                Write::DeleteMigration(gid("g")),
            ],
        )
        .expect("the holder deletes");
    assert!(!txns.is_empty());
}

fn move_request(state: MoveRequestState) -> MoveRequest {
    MoveRequest {
        graph: gid("g"),
        source: id("a"),
        destination: id("b"),
        requested_at_ms: 0,
        state,
    }
}

#[test]
fn move_requests_follow_their_roles() {
    let fixture = Fixture::active();
    let pending = move_request(MoveRequestState::Pending);
    refused_as(
        fixture.writes(
            "a",
            vec![Write::PutMove(MoveRequest {
                graph: gid("g2"),
                ..pending.clone()
            })],
        ),
        &Conflict::GraphNotFound,
    );
    refused_as_gap(
        fixture.writes("b", vec![Write::PutMove(pending.clone())]),
        "a move request not recorded by the holder",
    );
    let failed = move_request(MoveRequestState::Failed {
        reason: "no room".to_owned(),
    });
    refused_as(
        fixture.writes("b", vec![Write::PutMove(failed.clone())]),
        &Conflict::MoveRequestNotFound,
    );
    // Removing a request that does not exist writes nothing.
    assert!(
        fixture
            .writes("a", vec![Write::DeleteMove(gid("g"))])
            .is_ok()
    );
    let mut fixture = fixture;
    let txns = fixture
        .writes("a", vec![Write::PutMove(pending)])
        .expect("the holder records");
    submit_all(&mut fixture.plane, &txns);
    refused_as_gap(
        fixture.writes("a", vec![Write::PutMove(failed)]),
        "a move failure not written by the destination",
    );
    refused_as_gap(
        fixture.writes("c", vec![Write::DeleteMove(gid("g"))]),
        "a move request removed by another node",
    );
}

fn submit_all(plane: &mut Plane, txns: &[Txn]) {
    for txn in txns {
        plane.kv.apply(txn).expect("applies");
    }
}

#[test]
fn registrations_and_drains_are_each_nodes_own() {
    let fixture = Fixture::new();
    let registration = NodeRegistration {
        node: id("b"),
        lease: fixture.leases[&id("b")],
        client_url: "https://x".to_owned(),
        internal_url: "https://x".to_owned(),
        advertised: String::new(),
    };
    refused_as_gap(
        fixture.writes("a", vec![Write::PutNode(registration)]),
        "a registration of another node",
    );
    let drain = Drain {
        node: id("b"),
        force: false,
        requested_at_ms: 0,
    };
    refused_as_gap(
        fixture.writes("a", vec![Write::PutDrain(drain)]),
        "a drain of another node",
    );
}

#[test]
fn a_new_migration_over_an_old_one_counts_tenants_after_the_fresh_delete() {
    let mut fixture = Fixture::active();
    fixture.begin();
    let record = MigrationRecord {
        graph: gid("g"),
        source: id("a"),
        destination: id("c"),
        epoch: Epoch::new(1),
        state: MigrationState::Copying,
    };
    let token = TransferToken::from_hex(&format!("{:064x}", 3)).expect("hex");
    let state = fixture.plane.reader().tenant(&tenant()).expect("tenant");
    let txns = fixture
        .writes(
            "a",
            vec![
                Write::PutMigration(record, Some(token)),
                Write::PutTenant(tenant(), state),
            ],
        )
        .expect("prepares");
    // The fresh delete runs in a transaction of its own, first.
    assert!(txns.len() >= 2, "{txns:?}");
    let held = projected(&fixture.plane, &id("a"), &Ops::default());
    assert!(held.is_some());
}

#[test]
fn each_refused_transaction_maps_to_its_error() {
    assert!(matches!(
        txn_error(TxnError::PermissionDenied("n/b/x".to_owned())),
        ControlPlaneError::Invalid(message) if message.contains("permission denied on n/b/x")
    ));
    assert!(matches!(
        txn_error(TxnError::CompareFailed),
        ControlPlaneError::Conflict(Conflict::RevisionMismatch { current: None })
    ));
    let lease = crate::ids::LeaseId::new(9);
    assert!(matches!(
        txn_error(TxnError::LeaseNotFound(lease)),
        ControlPlaneError::Conflict(Conflict::LeaseNotFound { lease: l }) if l == lease
    ));
    assert!(matches!(
        txn_error(TxnError::TooManyOps(200)),
        ControlPlaneError::Unavailable(_)
    ));
    assert!(matches!(
        txn_error(TxnError::DuplicateKey("k".to_owned())),
        ControlPlaneError::Invalid(message) if message.contains("duplicate key")
    ));
}

#[test]
fn a_take_over_without_a_claim_writes_only_the_record() {
    let fixture = Fixture::committed();
    let mut entry = fixture.entry();
    entry.epoch = Epoch::new(2);
    let txns = fixture
        .writes("b", vec![Write::PutEntry(entry)])
        .expect("the destination takes the record over");
    assert!(!txns.is_empty());
}

#[test]
fn the_projection_fails_when_the_fresh_delete_is_refused() {
    let mut fixture = Fixture::active();
    let mut ops = Ops::default();
    ops.fresh.insert(migration_key(&id("a"), &gid("g")));
    assert!(projected(&fixture.plane, &id("a"), &ops).is_some());
    fixture.plane.kv.set_write_role(&id("a"), false);
    assert!(projected(&fixture.plane, &id("a"), &ops).is_none());
}

#[test]
fn the_reader_ignores_values_no_honest_node_writes() {
    let mut fixture = Fixture::active();
    let (a, g) = (id("a"), gid("g"));
    // A store without a layout record has no layout ID.
    let empty = Kv::default();
    assert_eq!(Reader::new(&empty, &fixture.plane.ring).layout_id(), None);
    // A receipt under a key nobody registered has no key state.
    let signer = fixture.plane.signer(&a).expect("provisioned").clone();
    let mut receipt = signer.sign(Payload {
        layout_id: 7,
        layout_version: 2,
        graph: g.clone(),
        tenant: tenant(),
        source: a.clone(),
        destination: id("b"),
        handed_epoch: Epoch::new(1),
        source_received: Epoch::ZERO,
        move_id: 0,
        position: CutoverPosition(0),
        record_digest: super::super::values::Digest::from_u64(0),
        kid: signer.kid.clone(),
    });
    receipt.payload.kid = Kid("unknown".to_owned());
    assert_eq!(fixture.plane.reader().key_state(&receipt), None);
    // A value that is not a record under `graphs/`, and a record stored
    // under another graph's key, name no graph and justify nothing.
    fixture
        .plane
        .kv
        .seed(graph_key(&id("b"), &gid("stray")), Value::Mark);
    let mut misplaced = fixture.record("a");
    misplaced.graph = gid("other");
    fixture
        .plane
        .kv
        .seed(graph_key(&id("c"), &g), Value::Record(Box::new(misplaced)));
    let reader = fixture.plane.reader();
    assert!(!reader.all_graphs().contains(&gid("stray")));
    assert!(matches!(reader.current(&g), Current::Holder { node, .. } if node == a));
    drop(reader);
    // A tenant key holding another value names no tenant.
    fixture
        .plane
        .kv
        .seed("n/c/tenants/t:ghost".to_owned(), Value::Mark);
    let logical = super::super::materialize(&fixture.plane);
    let ghost = TenantId::named("ghost").expect("valid tenant");
    assert!(logical.tenants.contains_key(&tenant()));
    assert!(!logical.tenants.contains_key(&ghost));
}

#[test]
fn a_failed_reply_keeps_a_request_that_already_failed() {
    let mut fixture = Fixture::active();
    let (a, b, g) = (id("a"), id("b"), gid("g"));
    let txns = fixture
        .writes(
            "a",
            vec![Write::PutMove(move_request(MoveRequestState::Pending))],
        )
        .expect("the holder records");
    submit_all(&mut fixture.plane, &txns);
    let shown = fixture.plane.reader().move_request(&g).expect("recorded");
    // The holder's own value says it failed (no honest holder writes
    // that), and the destination's reply says so too.
    let Some(Entry {
        value: Value::Move(stored),
        ..
    }) = fixture.plane.kv.get(&move_key(&a, &g)).cloned()
    else {
        panic!("a move value");
    };
    let mut stored = *stored;
    stored.request.state = MoveRequestState::Failed {
        reason: "first".to_owned(),
    };
    fixture
        .plane
        .kv
        .seed(move_key(&a, &g), Value::Move(Box::new(stored)));
    fixture.plane.kv.seed(
        reply_key(&b, &g),
        Value::Reply(Box::new(Reply::Failed {
            request_id: shown.request_id,
            reason: "second".to_owned(),
        })),
    );
    let shown = fixture.plane.reader().move_request(&g).expect("shown");
    assert_eq!(
        shown.request.value.state,
        MoveRequestState::Failed {
            reason: "first".to_owned()
        }
    );
}
