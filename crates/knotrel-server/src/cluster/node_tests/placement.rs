//! Placement and creation on another node ([ADR 0030]): a node without room
//! places a persisted graph on the node with the most advertised room, the
//! owner finishes it (or gives it up) and the receiving node answers once
//! the owner confirms; a creation the owner does not confirm in time is
//! settled by a retry with the same key.
//!
//! [ADR 0030]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md

use super::*;
use crate::cluster::placement::{Capacity, Choice, Confirmation};
use crate::cluster::telemetry::{Placed, Placing};

const G1: &str = "g_00000000-0000-4000-8000-000000000001";
const G2: &str = "g_00000000-0000-4000-8000-000000000002";
const G3: &str = "g_00000000-0000-4000-8000-000000000003";
const G4: &str = "g_00000000-0000-4000-8000-000000000004";
const G5: &str = "g_00000000-0000-4000-8000-000000000005";
const G6: &str = "g_00000000-0000-4000-8000-000000000006";
const G9: &str = "g_00000000-0000-4000-8000-000000000009";

const DURABLE: &str = r#"{"mode": "durable"}"#;

fn durable() -> Value {
    serde_json::from_str(DURABLE).unwrap()
}

/// Registers `name` again advertising its capacity without its tenant
/// quota, as a node that does not advertise it: placement then does not
/// count the quota.
async fn without_tenant_quota(plane: &MemoryControlPlane, name: &str) {
    let client = plane.connect();
    let registered = client.node(node_id(name)).await.unwrap().unwrap().value;
    let mut capacity = Capacity::decode(&registered.advertised).unwrap();
    capacity.tenant_max_graphs = None;
    let advertised = capacity.encode();
    let registration = knotrel_cluster::NodeRegistration {
        advertised,
        ..registered
    };
    client.register_node(registration).await.unwrap();
}

/// A node that holds at most one persisted graph, and already holds one.
async fn full_node(plane: &MemoryControlPlane, name: &str, test: &str) -> Node {
    let mut full = build(name, test);
    full.configure = |config| {
        config
            .with_max_graphs(1)
            .unwrap()
            .with_request_timeout(Duration::from_secs(2))
            .unwrap()
    };
    let full = full.join(plane).await;
    create(&full, durable()).await;
    full
}

/// The record of a durable graph as a catalog entry stores it.
fn durable_record() -> String {
    record_of(crate::durable::MODE, knotrel_runtime::Residency::Resident)
}

/// The record of a graph with persistence `wal` in `mode`.
fn record_of(mode: &str, residency: knotrel_runtime::Residency) -> String {
    let record = knotrel_runtime::GraphRecord::new(1)
        .with_engine("compact-bfs")
        .and_then(|record| record.with_mode(mode))
        .and_then(|record| record.with_persistence("wal"))
        .unwrap();
    encode_record(&record, residency)
}

/// Writes a creation placed on `owner` directly in the control plane, as
/// another node would.
async fn placed(plane: &MemoryControlPlane, owner: &Node, id: &str, record: String) {
    let client = plane.connect();
    let name = owner.cluster().inner.node.clone();
    let registration = client.node(name.clone()).await.unwrap().unwrap();
    let outcome = client
        .create_graph(kc::NewGraph {
            graph: graph(id),
            tenant: TenantId::local_default(),
            record,
            owner: name,
            creation: None,
            tenant_max_graphs: None,
            reservation: kc::ReservationRequest {
                bytes: 0,
                registration: registration.revision,
                room: kc::Room::UNBOUNDED,
            },
            replica_set: None,
            now_ms: 0,
        })
        .await
        .unwrap();
    assert!(matches!(outcome, kc::CreateOutcome::Created(_)));
}

async fn finish(node: &Node, id: &str) {
    let graphs = Arc::new(crate::graphs::Graphs::new(&node.config));
    crate::graphs::finish_cluster_creation(&node.service, &graphs, graph(id)).await;
}

async fn state_of(plane: &MemoryControlPlane, id: &str) -> Option<kc::GraphState> {
    let entry = plane.connect().graph(graph(id)).await.unwrap();
    entry.map(|entry| entry.value.state)
}

async fn reservations(plane: &MemoryControlPlane, node: &str) -> usize {
    let held = plane.connect().reservations(node_id(node)).await.unwrap();
    held.len()
}

fn keyed(key: &str) -> [(&str, &str); 1] {
    [("idempotency-key", key)]
}

#[tokio::test]
async fn a_full_node_places_the_graph_on_the_node_with_the_most_room() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let n1 = full_node(&plane, "n1", "most-room").await;
    let n2 = node(&plane, "n2", "most-room").await;
    let round = spawn_round(watch_of(&n2)).await;

    let (status, headers, body) = send(&n1, "POST", "/v1/graphs", &[], Some(durable())).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let id = body["id"].as_str().unwrap().to_owned();
    assert_eq!(headers["location"], format!("/v1/graphs/{id}"));
    assert_eq!(body["mode"], "durable");
    let entry = plane.connect().graph(graph(&id)).await.unwrap().unwrap();
    assert_eq!(entry.value.owner, node_id("n2"));
    assert_eq!(entry.value.state, kc::GraphState::Active);
    assert_eq!(reservations(&plane, "n2").await, 0);
    assert_eq!(local_graphs(&n2), 1);
    // The owner advertised the room the graph took.
    let advertised = plane.connect().node(node_id("n2")).await.unwrap().unwrap();
    assert_eq!(
        Capacity::decode(&advertised.value.advertised)
            .unwrap()
            .graphs,
        1
    );
    // The owner serves it.
    let (status, _, _) = send(&n2, "GET", &format!("/v1/graphs/{id}/stats"), &[], None).await;
    assert_eq!(status, StatusCode::OK);
    // A graph with persistence none stays on the receiving node.
    create(&n1, json!({})).await;
    assert_eq!(local_graphs(&n1), 2);
    end_round(&n2, round).await;
}

#[tokio::test]
async fn an_unconfirmed_creation_is_settled_by_a_retry_with_the_same_key() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let n1 = full_node(&plane, "n1", "unconfirmed").await;
    let n2 = node(&plane, "n2", "unconfirmed").await;

    // No owner task: the owner does not confirm within the wait.
    let (status, _, body) = send(&n1, "POST", "/v1/graphs", &keyed("k1"), Some(durable())).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "unavailable");
    assert_eq!(reservations(&plane, "n2").await, 1);
    // A retry still unconfirmed after its wait answers where the graph is
    // meant to live.
    let (status, _, body) = send(&n1, "POST", "/v1/graphs", &keyed("k1"), Some(durable())).await;
    assert_ne!(status, StatusCode::CREATED, "{body}");

    // The owner finds the pending creation when its task starts. No task
    // renews the test nodes' leases, and the two waits above took seconds:
    // renew n2's lease so its claim does not depend on the runner's speed.
    n2.cluster().renew().await.unwrap();
    let round = spawn_round(watch_of(&n2)).await;
    assert!(eventually(async || reservations(&plane, "n2").await == 0).await);
    let (status, _, refused) = send(&n1, "POST", "/v1/graphs", &keyed("k1"), Some(durable())).await;
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{refused}");
    assert_eq!(refused["owner"]["node"], "n2");
    let (status, _, body) = send(&n2, "POST", "/v1/graphs", &keyed("k1"), Some(durable())).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(local_graphs(&n2), 1);

    // Deleted, the creation answers 404 to its key.
    let id = body["id"].as_str().unwrap().to_owned();
    let (status, _, _) = send(&n1, "DELETE", &format!("/v1/graphs/{id}"), &[], None).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(eventually(async || state_of(&plane, &id).await.is_none()).await);
    let (status, _, body) = send(&n1, "POST", "/v1/graphs", &keyed("k1"), Some(durable())).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    end_round(&n2, round).await;
}

#[tokio::test]
async fn an_owner_gives_up_a_creation_it_cannot_take() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let n1 = full_node(&plane, "n1", "gives-up").await;
    // Room for persisted graphs, but its tenant quota is reached.
    let mut quota = build("n2", "gives-up");
    quota.configure = |config| config.with_tenant_quotas(1, 64, 4).unwrap();
    let n2 = quota.join(&plane).await;
    create(&n2, json!({})).await;
    // Placement counts the tenant quota a node advertises: without it, n2
    // is still chosen, then cannot take the graph.
    without_tenant_quota(&plane, "n2").await;
    let round = spawn_round(watch_of(&n2)).await;

    let (status, _, body) = send(&n1, "POST", "/v1/graphs", &[], Some(durable())).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["message"], "graph creation failed");
    assert_eq!(reservations(&plane, "n2").await, 0);
    let page = plane
        .connect()
        .list_graphs(TenantId::local_default(), None, 10)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 2, "the two graphs created before");
    end_round(&n2, round).await;
}

#[tokio::test]
async fn placement_falls_back_to_this_node_and_reports_control_plane_failures() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let n1 = full_node(&plane, "n1", "fallback").await;
    let _n2 = node(&plane, "n2", "fallback").await;
    let post = async || send(&n1, "POST", "/v1/graphs", &[], Some(durable())).await;

    // The registrations cannot be read: nothing was written.
    n1.script.fail("nodes", unavailable(), 1);
    let (status, _, body) = post().await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "graph_owner_unavailable");
    // The entry cannot be written.
    n1.script.fail("create_graph", unavailable(), 1);
    let (status, _, body) = post().await;
    assert_eq!(body["code"], "graph_owner_unavailable", "{status} {body}");
    // The owner's room changed since it advertised it: the next placement
    // passes it over, and with no other node this node's limit answers.
    n1.script.fail("create_graph", mismatch(), 1);
    let (status, _, body) = post().await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "graph_quota_exceeded");
    // The owner was drained meanwhile: the same.
    let draining = kc::ControlPlaneError::Conflict(kc::Conflict::NodeDraining);
    n1.script.fail("create_graph", draining, 1);
    let (status, _, body) = post().await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "graph_quota_exceeded");
    assert_eq!(reservations(&plane, "n2").await, 0);

    // The first graph went here; then one unreadable control plane, one
    // creation sent to n2 whose entry failed, and two without room anywhere
    // once n2 refused.
    let telemetry = n1.cluster().telemetry();
    let placed = |outcome| telemetry.placements(Placing::Create, outcome);
    assert_eq!(placed(Placed::Local), 1);
    assert_eq!(placed(Placed::Error), 1);
    assert_eq!(placed(Placed::Remote), 1);
    assert_eq!(placed(Placed::NoRoom), 2);
    assert_eq!(placed(Placed::Fallback), 0);
    assert_eq!(telemetry.reservation_refusals("changed"), 1);
    assert_eq!(telemetry.reservation_refusals("draining"), 1);
    assert_eq!(telemetry.reservation_refusals("capacity"), 0);
}

#[tokio::test]
async fn a_creation_every_node_refuses_falls_back_to_this_node() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let n1 = full_node(&plane, "n1", "refused").await;
    for name in ["n2", "n3", "n4", "n5"] {
        node(&plane, name, "refused").await;
    }
    n1.script.fail("create_graph", mismatch(), 3);
    let (status, _, body) = send(&n1, "POST", "/v1/graphs", &[], Some(durable())).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let telemetry = n1.cluster().telemetry();
    assert_eq!(telemetry.placements(Placing::Create, Placed::Fallback), 1);
    assert_eq!(telemetry.reservation_refusals("changed"), 3);
}

#[tokio::test]
async fn the_owner_finishes_or_abandons_placed_creations() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let mut owner = build("n2", "finishes");
    owner.configure = |config| config.with_max_graphs(2).unwrap();
    let n2 = owner.join(&plane).await;

    // Finished once, then left alone.
    placed(&plane, &n2, G1, durable_record()).await;
    finish(&n2, G1).await;
    assert_eq!(state_of(&plane, G1).await, Some(kc::GraphState::Active));
    finish(&n2, G1).await;
    assert_eq!(local_graphs(&n2), 1);
    // Already being finished, or unreadable: nothing happens now.
    placed(&plane, &n2, G2, durable_record()).await;
    let creating = n2.cluster().begin_creation(G2).unwrap();
    finish(&n2, G2).await;
    drop(creating);
    n2.script.fail("graph", unavailable(), 1);
    finish(&n2, G2).await;
    // A claim that fails, or a confirmation, leaves the entry loading.
    n2.script.fail("claim", unavailable(), 1);
    finish(&n2, G2).await;
    assert_eq!(state_of(&plane, G2).await, Some(kc::GraphState::Loading));
    n2.script.fail("activate_graph", unavailable(), 1);
    n2.script.fail("register_node", unavailable(), 1);
    finish(&n2, G2).await;
    assert_eq!(state_of(&plane, G2).await, Some(kc::GraphState::Loading));
    assert_eq!(local_graphs(&n2), 2);

    // An unreadable record, or no room left here: abandoned.
    placed(&plane, &n2, G3, "{}".into()).await;
    finish(&n2, G3).await;
    assert_eq!(state_of(&plane, G3).await, None);
    placed(&plane, &n2, G4, durable_record()).await;
    finish(&n2, G4).await;
    assert_eq!(state_of(&plane, G4).await, None);
    assert_eq!(reservations(&plane, "n2").await, 1, "the second graph's");
    // An abandonment that fails is logged; one of a finished creation
    // changes nothing.
    placed(&plane, &n2, G5, "{}".into()).await;
    n2.script.fail("mark_deleting", unavailable(), 1);
    finish(&n2, G5).await;
    assert_eq!(state_of(&plane, G5).await, Some(kc::GraphState::Loading));
    n2.cluster().abandon(&graph(G1)).await;
    assert_eq!(state_of(&plane, G1).await, Some(kc::GraphState::Active));
}

#[tokio::test]
async fn a_memory_budget_refuses_a_placed_creation() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let mut owner = build("n2", "placed-budget");
    owner.configure = |config| config.with_memory_budget(1).unwrap();
    let n2 = owner.join(&plane).await;
    placed(&plane, &n2, G1, durable_record()).await;
    finish(&n2, G1).await;
    assert_eq!(state_of(&plane, G1).await, None);
    // Its advertisement has no room for another node's graph.
    let advertised = plane.connect().node(node_id("n2")).await.unwrap().unwrap();
    let room = Capacity::decode(&advertised.value.advertised)
        .unwrap()
        .room();
    assert!(!room.fits(1, 1));
}

#[tokio::test]
async fn nodes_advertise_their_capacity_when_it_changes() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let n1 = node(&plane, "n1", "advertise").await;
    let client = plane.connect();
    let registered = async || client.node(node_id("n1")).await.unwrap().unwrap();
    let before = registered().await;
    // Unchanged: no new registration.
    n1.cluster().maintain().await.unwrap();
    assert_eq!(registered().await.revision, before.revision);
    create(&n1, durable()).await;
    let after = registered().await;
    assert_eq!(Capacity::decode(&after.value.advertised).unwrap().graphs, 1);
    n1.cluster().advertise().await.unwrap();
    assert_eq!(registered().await.revision, after.revision);
    // Without a lease there is nothing to advertise under.
    let alone = build("n9", "advertise").service(&plane);
    alone.cluster().advertise().await.unwrap();
    assert!(client.node(node_id("n9")).await.unwrap().is_none());
}

#[tokio::test]
async fn a_creation_waits_for_its_owner_and_reads_through_failures() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let n1 = node(&plane, "n1", "waits").await;
    let n2 = node(&plane, "n2", "waits").await;
    let wait = Duration::from_millis(100);

    placed(&plane, &n2, G1, durable_record()).await;
    n1.script.fail("graph", unavailable(), 1);
    assert_eq!(
        n1.cluster().confirmation(&graph(G1), wait).await,
        Confirmation::Unknown
    );
    finish(&n2, G1).await;
    assert!(matches!(
        n1.cluster().confirmation(&graph(G1), wait).await,
        Confirmation::Active(_)
    ));
    assert_eq!(
        n1.cluster().confirmation(&graph(G9), wait).await,
        Confirmation::Abandoned
    );
}

#[tokio::test]
async fn placed_creations_of_every_kind_are_finished_or_refused() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let n2 = node(&plane, "n2", "kinds").await;

    // A bounded durable graph.
    placed(
        &plane,
        &n2,
        G1,
        record_of(crate::durable::MODE, knotrel_runtime::Residency::Bounded),
    )
    .await;
    finish(&n2, G1).await;
    assert_eq!(state_of(&plane, G1).await, Some(kc::GraphState::Active));
    // A mode this release does not know.
    placed(
        &plane,
        &n2,
        G2,
        record_of("future", knotrel_runtime::Residency::Resident),
    )
    .await;
    finish(&n2, G2).await;
    assert_eq!(state_of(&plane, G2).await, None);
    // The graph's directory cannot be created: nothing is published.
    let graphs_dir = n2.dir.join("graphs");
    std::fs::create_dir_all(&graphs_dir).unwrap();
    std::fs::write(graphs_dir.join(G6), b"in the way").unwrap();
    placed(&plane, &n2, G6, durable_record()).await;
    finish(&n2, G6).await;
    assert_eq!(state_of(&plane, G6).await, None);
    assert_eq!(local_graphs(&n2), 1);
}

#[tokio::test]
async fn the_creation_task_ends_with_the_service() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let n2 = node(&plane, "n2", "task-ends").await;
    let dead = {
        let other = node(&plane, "n3", "task-ends").await;
        other.service.downgrade()
    };
    // A pending creation found first ...
    placed(&plane, &n2, G1, durable_record()).await;
    let mut ended = watch_of(&n2);
    ended.service = dead.clone();
    assert_eq!(deletion_round(&ended).await, None);
    finish(&n2, G1).await;
    // ... or watched.
    let mut watched = watch_of(&n2);
    watched.service = dead;
    let round = spawn_round(watched).await;
    placed(&plane, &n2, G2, durable_record()).await;
    assert_eq!(round.await.unwrap(), None);
    assert_eq!(state_of(&plane, G2).await, Some(kc::GraphState::Loading));
}

/// The owner of `id` in the catalog.
async fn owner_of(plane: &MemoryControlPlane, id: &str) -> String {
    let entry = plane.connect().graph(graph(id)).await.unwrap().unwrap();
    entry.value.owner.as_str().to_owned()
}

#[tokio::test]
async fn a_cluster_wide_tenant_quota_counts_the_graphs_of_every_node() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    // n1 holds one persisted graph at most: the second goes to n2.
    let mut full = build("n1", "tenant-quota");
    full.configure = |config| config.with_max_graphs(1).unwrap();
    full.settings = |settings| settings.with_tenant_max_graphs(2).unwrap();
    let n1 = full.join(&plane).await;
    let mut roomy = build("n2", "tenant-quota");
    roomy.settings = |settings| settings.with_tenant_max_graphs(2).unwrap();
    let n2 = roomy.join(&plane).await;
    let round = spawn_round(watch_of(&n2)).await;

    create(&n1, durable()).await;
    let second = create(&n1, durable()).await;
    assert_eq!(owner_of(&plane, &second).await, "n2");
    // The third is refused wherever it would go.
    for node in [&n1, &n2] {
        let (status, _, body) = send(node, "POST", "/v1/graphs", &[], Some(durable())).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["code"], "graph_quota_exceeded");
        let (status, _, body) = send(node, "POST", "/v1/graphs", &[], Some(json!({}))).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
    }
    assert_eq!(reservations(&plane, "n2").await, 0);
    end_round(&n2, round).await;
}

#[tokio::test]
async fn anti_affinity_spreads_a_tenants_graphs_over_the_nodes() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let spread = |name| {
        let mut node = build(name, "spread");
        node.settings = |settings| settings.with_anti_affinity(crate::AntiAffinity::Tenant);
        node
    };
    let n1 = spread("n1").join(&plane).await;
    let n2 = spread("n2").join(&plane).await;
    let n3 = spread("n3").join(&plane).await;
    let rounds = [
        spawn_round(watch_of(&n2)).await,
        spawn_round(watch_of(&n3)).await,
    ];

    let mut owners = Vec::new();
    for _ in 0..4 {
        let id = create(&n1, durable()).await;
        owners.push(owner_of(&plane, &id).await);
    }
    // This node first, then the nodes holding fewer of the tenant's graphs,
    // then this node again on a tie.
    assert_eq!(owners, ["n1", "n2", "n3", "n1"]);

    // The tenant's graphs cannot be counted: nothing is created.
    n1.script.fail("list_graphs", unavailable(), 1);
    let (status, _, body) = send(&n1, "POST", "/v1/graphs", &[], Some(durable())).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "graph_owner_unavailable");
    let [second, third] = rounds;
    end_round(&n2, second).await;
    end_round(&n3, third).await;
}

#[tokio::test]
async fn anti_affinity_counts_a_tenants_graphs_over_several_pages() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    // Tenant quotas well above the counts, which this test is not about.
    let mut spread = build("n1", "spread-pages");
    spread.settings = |settings| settings.with_anti_affinity(crate::AntiAffinity::Tenant);
    spread.configure = |config| config.with_tenant_quotas(10_000, 64, 4).unwrap();
    let n1 = spread.join(&plane).await;
    let mut roomy = build("n2", "spread-pages");
    roomy.configure = |config| config.with_tenant_quotas(10_000, 64, 4).unwrap();
    let n2 = roomy.join(&plane).await;
    // In identifier order: a first page of the catalog's 1000 entries, all
    // on n2, then 1001 on n1, which only later pages show.
    for index in 0..2001_u32 {
        let owner = if index < 1000 { &n2 } else { &n1 };
        let id = format!("g_00000000-0000-4000-8000-{index:012x}");
        placed(&plane, owner, &id, "{}".into()).await;
    }
    let choice = n1
        .cluster()
        .placement(&TenantId::local_default(), &[], 1)
        .await
        .unwrap();
    assert!(
        matches!(&choice, crate::cluster::placement::Choice::On { node, .. } if node.as_str() == "n2"),
        "{choice:?}"
    );
}

#[tokio::test]
async fn draining_nodes_take_no_new_graph() {
    let plane = MemoryControlPlane::new();
    let n1 = node(&plane, "n1", "draining").await;
    let _n2 = node(&plane, "n2", "draining").await;
    let _n3 = node(&plane, "n3", "draining").await;
    let drain = async |name: &str| {
        let drain = kc::Drain {
            node: node_id(name),
            force: false,
            requested_at_ms: 0,
        };
        plane.connect().mark_drain(drain).await.unwrap();
    };
    let place = async || {
        n1.cluster()
            .placement(&TenantId::local_default(), &[], 1)
            .await
    };
    let on = |choice: Choice| match choice {
        Choice::On { node, .. } => node.as_str().to_owned(),
        Choice::Here => "here".to_owned(),
        Choice::NoRoom { .. } => "nowhere".to_owned(),
    };
    assert_eq!(on(place().await.unwrap()), "here");
    // This node is drained: the other node with the most room.
    drain("n1").await;
    assert_eq!(on(place().await.unwrap()), "n2");
    drain("n2").await;
    assert_eq!(on(place().await.unwrap()), "n3");
    // Every node is drained: this node, whose reservation then fails.
    drain("n3").await;
    assert_eq!(on(place().await.unwrap()), "nowhere");
    let (status, _, body) = send(&n1, "POST", "/v1/graphs", &[], Some(durable())).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "graph_owner_unavailable");
    // A graph with persistence none stays on the receiving node: the same.
    let (status, _, body) = send(&n1, "POST", "/v1/graphs", &[], Some(json!({}))).await;
    assert_eq!(body["code"], "graph_owner_unavailable", "{status} {body}");
    n1.script.fail("drains", unavailable(), 1);
    assert!(place().await.is_err());
}
