//! What a restarted node removes from the catalog, and what it never does
//! (ADR 0031 decision 5). The rounds are run by hand, on nodes without
//! background tasks; [`crate::migration`]'s lifetime tests restart whole
//! nodes.
//!
//! The in-memory control plane applies each call at once, so a step run
//! before one of its methods ([`ScriptedPlane::before`]) places another
//! node's transaction, or a whole round, at one exact point.

use std::future::Future;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use knotrel_cluster::{
    ClaimRequest, ClusterNodeId, ControlPlane, CutoverPosition, Fault, MemoryClient,
    MemoryControlPlane, NewGraph, NewMigration, NewMoveRequest, ReservationRequest, Revision, Room,
    TenantId, TransferToken, Versioned,
};
use serde_json::{Value, json};
use tower::ServiceExt;

use super::*;
use crate::migration::test_support::*;
use crate::scripted_plane::ScriptedPlane;

const PLACED: &str = "g_00000000-0000-4000-8000-0000000000b1";

fn graph(id: &str) -> GraphId {
    GraphId::new(id).unwrap()
}

fn node_id(name: &str) -> ClusterNodeId {
    ClusterNodeId::new(name).unwrap()
}

fn unavailable() -> ControlPlaneError {
    ControlPlaneError::Unavailable("scripted".into())
}

/// The output of `future`, which must not wait for anything.
fn at_once<T>(future: impl Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    match future.as_mut().poll(&mut context) {
        std::task::Poll::Ready(output) => output,
        std::task::Poll::Pending => panic!("the future waits"),
    }
}

async fn entry(plane: &MemoryControlPlane, id: &str) -> Option<Versioned<CatalogEntry>> {
    plane.connect().graph(graph(id)).await.unwrap()
}

/// The epoch of `id`'s entry, which must be active.
async fn active(plane: &MemoryControlPlane, id: &str) -> u64 {
    let entry = entry(plane, id).await.expect("the entry is kept").value;
    assert_eq!(entry.state, GraphState::Active);
    entry.epoch.get()
}

/// Starts n1 on the data directory of the crashed `process`, with a control
/// plane the test scripts and that plane's own client.
async fn scripted(
    plane: &MemoryControlPlane,
    process: &Process,
) -> (Node, Arc<ScriptedPlane>, MemoryClient) {
    let client = plane.connect();
    let script = Arc::new(ScriptedPlane::new(client.clone()));
    let build = Build {
        dir: Some(process.dir()),
        plane: Some(Arc::clone(&script) as Arc<dyn ControlPlane>),
        server: Some(Box::new(|config| config.with_metrics_enabled(true))),
        ..Build::default()
    };
    (node_built(plane, "n1", build).await, script, client)
}

/// A `standalone` graph of n1, which then crashed and runs again.
async fn lost(plane: &MemoryControlPlane) -> (String, Node, Arc<ScriptedPlane>, MemoryClient) {
    let mut process = Process::start(plane, "n1", Build::default).await;
    let id = create(process.node(), json!({"mode": "standalone"})).await;
    link(process.node(), &id, 0).await;
    process.crash().await;
    let (n1, script, client) = scripted(plane, &process).await;
    (id, n1, script, client)
}

/// The count of audit events `event` with `outcome` on `node`.
async fn audited(node: &Node, event: &str, outcome: &str) -> f64 {
    let request = Request::builder().uri("/metrics").body(Body::empty());
    let response = node.app.clone().oneshot(request.unwrap()).await.unwrap();
    let body = axum::body::to_bytes(response.into_body(), 1 << 22).await;
    let text = String::from_utf8(body.unwrap().to_vec()).unwrap();
    let sample =
        format!(r#"knotrel_cluster_audit_events_total{{event="{event}",outcome="{outcome}"}} "#);
    text.lines()
        .find_map(|line| line.strip_prefix(&sample))
        .expect("the sample is exposed")
        .parse()
        .unwrap()
}

// ----- What is removed --------------------------------------------------------

#[tokio::test]
async fn a_lost_graph_is_claimed_then_deleted_as_by_its_owner() {
    let plane = MemoryControlPlane::new();
    let (id, n1, _, _) = lost(&plane).await;
    let mut leftovers = Leftovers::new();
    assert!(leftovers.round(&n1.service).await);
    assert!(entry(&plane, &id).await.is_none());
    let claim = plane.connect().claim_of(graph(&id)).await.unwrap();
    assert!(claim.is_none());
    assert!(!n1.cluster().recorded(&id));
    assert!(n1.cluster().held().is_empty());
    for event in ["claim", "delete_start", "delete"] {
        assert_eq!(audited(&n1, event, "applied").await, 1.0, "{event}");
        assert_eq!(audited(&n1, event, "refused").await, 0.0, "{event}");
    }
    // Nothing is left for another round.
    assert!(leftovers.round(&n1.service).await);
    assert_eq!(audited(&n1, "claim", "applied").await, 1.0);
}

/// `POST /v1/graphs` on `node` as a client of `tenant`.
async fn create_as(node: &Node, tenant: &str, body: Value) -> String {
    let request = Request::builder()
        .method("POST")
        .uri("/v1/graphs")
        .header("content-type", "application/json")
        .header("x-knotrel-auth-subject", "client")
        .header("x-knotrel-auth-tenant", tenant)
        .header("x-knotrel-auth-roles", "graph-admin")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = node.app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 16).await;
    let body: Value = serde_json::from_slice(&bytes.unwrap()).unwrap();
    body["id"].as_str().unwrap().to_owned()
}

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

#[tokio::test]
async fn every_tenant_and_page_is_read_and_only_lost_standalone_graphs_go() {
    let plane = MemoryControlPlane::new();
    let mut n1 = Process::start(&plane, "n1", gateway).await;
    let n2 = node_built(&plane, "n2", gateway()).await;
    let (mut lost, mut kept) = (Vec::new(), Vec::new());
    for tenant in ["acme", "other"] {
        for _ in 0..3 {
            let standalone = json!({"mode": "standalone"});
            lost.push(create_as(n1.node(), tenant, standalone.clone()).await);
            kept.push(create_as(&n2, tenant, standalone).await);
        }
        let unpersisted = json!({"mode": "source_managed", "persistence": "none"});
        for body in [
            json!({"mode": "durable"}),
            json!({"mode": "source_managed"}),
            unpersisted,
        ] {
            kept.push(create_as(n1.node(), tenant, body).await);
        }
    }
    n1.crash().await;
    n1.restart().await;
    let mut before = Vec::new();
    for id in &kept {
        before.push(entry(&plane, id).await.expect("an entry"));
    }
    let mut leftovers = Leftovers {
        page: 2,
        ..Leftovers::new()
    };
    assert!(leftovers.round(&n1.node().service).await);
    for id in &lost {
        assert!(entry(&plane, id).await.is_none(), "{id} is left");
    }
    // The others' entries were not even written.
    for (id, before) in kept.iter().zip(before) {
        assert_eq!(entry(&plane, id).await, Some(before));
    }
}

// ----- What is never removed ---------------------------------------------------

#[tokio::test]
async fn a_graph_of_this_process_is_kept_with_and_without_its_lease() {
    let plane = MemoryControlPlane::new();
    let n1 = node(&plane, "n1").await;
    let id = create(&n1, json!({"mode": "standalone"})).await;
    link(&n1, &id, 0).await;
    let created = entry(&plane, &id).await;
    assert!(Leftovers::new().round(&n1.service).await);
    assert_eq!(entry(&plane, &id).await, created);

    // The lease is lost: nobody holds the claim, but the graph is here.
    plane.advance(Duration::from_secs(11));
    n1.cluster().renew().await.unwrap();
    assert!(n1.cluster().held().is_empty());
    assert!(Leftovers::new().round(&n1.service).await);
    assert_eq!(entry(&plane, &id).await, created);

    // Claimed again, it is served with its content.
    n1.cluster().join().await.unwrap();
    assert!(Leftovers::new().round(&n1.service).await);
    assert_eq!(active(&plane, &id).await, 2);
    let stats = stats(&n1, &id).await;
    assert_eq!(stats.body["edge_count"], json!(1), "{}", stats.body);
}

#[tokio::test]
async fn a_creation_in_flight_is_kept() {
    // A whole round, with a fresh reading of the catalog, right before the
    // creation's claim and right before its confirmation.
    for method in ["claim", "activate_graph"] {
        let plane = MemoryControlPlane::new();
        let script = Arc::new(ScriptedPlane::new(plane.connect()));
        let build = Build {
            plane: Some(Arc::clone(&script) as Arc<dyn ControlPlane>),
            ..Build::default()
        };
        let n1 = node_built(&plane, "n1", build).await;
        let (send, seen) = std::sync::mpsc::channel();
        let (service, watched) = (n1.service.clone(), plane.connect());
        script.before(method, move || {
            let page = at_once(watched.all_graphs(None, 10)).unwrap();
            assert!(at_once(Leftovers::new().round(&service)));
            let after = at_once(watched.all_graphs(None, 10)).unwrap();
            assert_eq!(after.entries, page.entries);
            send.send(page.entries[0].value.state).unwrap();
        });
        let id = create(&n1, json!({"mode": "standalone"})).await;
        assert_eq!(seen.try_recv(), Ok(GraphState::Loading), "{method}");
        assert_eq!(active(&plane, &id).await, 1);
        link(&n1, &id, 0).await;
    }
}

#[tokio::test]
async fn a_creation_whose_claim_was_not_answered_goes_with_the_next_restart() {
    let plane = MemoryControlPlane::new();
    let mut process = Process::start(&plane, "n1", Build::default).await;
    process.crash().await;
    let (n1, script, client) = scripted(&plane, &process).await;
    let faulty = client.clone();
    script.before("claim", move || faulty.inject(Fault::LostAnswer));
    let body = json!({"mode": "standalone"});
    let (status, _) = post_json(&n1.app, "/v1/graphs", body).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let left = client.all_graphs(None, 10).await.unwrap().entries;
    assert_eq!(left[0].value.epoch, Epoch::new(1));
    // This process may still hold that claim: the entry stays.
    assert!(Leftovers::new().round(&n1.service).await);
    let after = client.all_graphs(None, 10).await.unwrap().entries;
    assert_eq!(after, left);

    let registered = client.node(node_id("n1")).await.unwrap().unwrap();
    drop(n1);
    client.revoke_lease(registered.value.lease).await.unwrap();
    process.restart().await;
    assert!(Leftovers::new().round(&process.node().service).await);
    let after = client.all_graphs(None, 10).await.unwrap().entries;
    assert_eq!(after, []);
}

/// Places a creation of a `standalone` graph on n1 and never claims it, as
/// a process that crashed in between leaves it.
async fn unclaimed(plane: &MemoryControlPlane) {
    let client = plane.connect();
    let registration = client.node(node_id("n1")).await.unwrap().unwrap();
    let record = knotrel_runtime::GraphRecord::new(1)
        .with_engine("compact-bfs")
        .and_then(|record| record.with_mode("standalone"))
        .and_then(|record| record.with_persistence("none"))
        .unwrap();
    client
        .create_graph(NewGraph {
            graph: graph(PLACED),
            tenant: TenantId::local_default(),
            record: crate::cluster::encode_record(&record, knotrel_runtime::Residency::Resident),
            owner: node_id("n1"),
            creation: None,
            tenant_max_graphs: None,
            reservation: ReservationRequest {
                bytes: 0,
                registration: registration.revision,
                room: Room::UNBOUNDED,
            },
            replica_set: None,
            now_ms: 0,
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn an_unclaimed_creation_is_left_to_the_creation_path_which_abandons_it() {
    let plane = MemoryControlPlane::new();
    let n1 = node(&plane, "n1").await;
    unclaimed(&plane).await;
    let before = entry(&plane, PLACED).await;
    assert!(Leftovers::new().round(&n1.service).await);
    assert_eq!(entry(&plane, PLACED).await, before);
    // What a started node does with the creations that await it.
    let graphs = Arc::new(crate::graphs::Graphs::new(&n1.config));
    crate::graphs::finish_cluster_creation(&n1.service, &graphs, graph(PLACED)).await;
    assert!(entry(&plane, PLACED).await.is_none());
}

#[tokio::test]
async fn an_entry_that_changes_between_the_reading_and_the_deletion_is_read_again() {
    // Between the reading and the claim, the graph goes to n2.
    let plane = MemoryControlPlane::new();
    let (id, n1, script, _) = lost(&plane).await;
    let n2 = node(&plane, "n2").await;
    let request = ClaimRequest {
        graph: graph(&id),
        node: node_id("n2"),
        lease: plane
            .connect()
            .node(node_id("n2"))
            .await
            .unwrap()
            .unwrap()
            .value
            .lease,
        expected_epoch: Epoch::new(1),
    };
    let client = plane.connect();
    script.before("claim", move || {
        at_once(client.adopt(request, node_id("n1"))).unwrap();
    });
    let mut leftovers = Leftovers::new();
    assert!(!leftovers.round(&n1.service).await);
    assert!(leftovers.round(&n1.service).await);
    let kept = entry(&plane, &id).await.unwrap().value;
    assert_eq!(kept.owner, node_id("n2"));
    assert_eq!(active(&plane, &id).await, 2);
    assert!(!n1.cluster().recorded(&id));
    drop((n1, n2));

    // Between the reading after the claim and the marking, the record
    // changes: the marking is refused, and the next round reads it again.
    let plane = MemoryControlPlane::new();
    let (id, n1, script, _) = lost(&plane).await;
    let (client, changed) = (plane.connect(), graph(&id));
    script.before("mark_deleting", move || {
        let entry = at_once(client.graph(changed.clone())).unwrap().unwrap();
        let record = entry.value.record.replace("standalone", "durable");
        at_once(client.update_record(changed, entry.revision, record)).unwrap();
    });
    let mut leftovers = Leftovers::new();
    assert!(!leftovers.round(&n1.service).await);
    assert_eq!(active(&plane, &id).await, 2);
    // It says `durable` now: whatever wrote that, it is not a leftover.
    assert!(leftovers.round(&n1.service).await);
    assert_eq!(active(&plane, &id).await, 2);
}

/// Opens a move of `id` from `source` to `destination`.
async fn begin(plane: &MemoryControlPlane, id: &str, source: &str, destination: &str) -> Revision {
    let request = NewMigration {
        graph: graph(id),
        source: node_id(source),
        destination: node_id(destination),
        token: TransferToken::generate().unwrap(),
    };
    let record = plane.connect().begin_migration(request).await.unwrap();
    record.revision
}

#[tokio::test]
async fn a_graph_with_an_unfinished_move_away_is_left_to_the_move() {
    for cutover in [false, true] {
        let plane = MemoryControlPlane::new();
        let _n2 = node(&plane, "n2").await;
        let mut process = Process::start(&plane, "n1", Build::default).await;
        let id = create(process.node(), json!({"mode": "standalone"})).await;
        let mut record = begin(&plane, &id, "n1", "n2").await;
        if cutover {
            let position = CutoverPosition(0);
            let client = plane.connect();
            let entered = client.enter_cutover(graph(&id), record, position).await;
            record = entered.unwrap().revision;
        }
        process.crash().await;
        let (n1, ..) = scripted(&plane, &process).await;
        let before = entry(&plane, &id).await;
        let mut leftovers = Leftovers::new();
        for _ in 0..2 {
            assert!(!leftovers.round(&n1.service).await);
            assert_eq!(entry(&plane, &id).await, before);
        }
        assert_eq!(audited(&n1, "claim", "refused").await, 0.0);
        // Once the move is aborted, the graph is a leftover like any other.
        let aborted = plane.connect().abort_migration(graph(&id), record).await;
        aborted.unwrap();
        assert!(leftovers.round(&n1.service).await);
        assert!(entry(&plane, &id).await.is_none());
    }
}

#[tokio::test]
async fn a_graph_committed_to_this_node_and_not_claimed_is_left_to_the_move() {
    let plane = MemoryControlPlane::new();
    let n1 = node(&plane, "n1").await;
    let n2 = node(&plane, "n2").await;
    let id = create(&n2, json!({"mode": "standalone"})).await;
    let client = plane.connect();
    let record = begin(&plane, &id, "n2", "n1").await;
    let position = CutoverPosition(0);
    let entered = client.enter_cutover(graph(&id), record, position).await;
    let committed = client.commit_migration(graph(&id), entered.unwrap().revision);
    committed.await.unwrap();
    client
        .release(graph(&id), node_id("n2"), Epoch::new(1))
        .await
        .unwrap();
    let before = entry(&plane, &id).await;
    assert_eq!(before.as_ref().unwrap().value.owner, node_id("n1"));
    let mut leftovers = Leftovers::new();
    for _ in 0..2 {
        assert!(!leftovers.round(&n1.service).await);
        assert_eq!(entry(&plane, &id).await, before);
    }
}

#[tokio::test]
async fn a_graph_with_a_pending_move_request_is_left_until_the_request_fails() {
    let plane = MemoryControlPlane::new();
    let (id, n1, _, _) = lost(&plane).await;
    let _n2 = node(&plane, "n2").await;
    let client = plane.connect();
    let registration = client.node(node_id("n2")).await.unwrap().unwrap().revision;
    let request = client
        .request_move(NewMoveRequest {
            graph: graph(&id),
            destination: node_id("n2"),
            reservation: ReservationRequest {
                bytes: 0,
                registration,
                room: Room::UNBOUNDED,
            },
            now_ms: 0,
        })
        .await
        .unwrap();
    let before = entry(&plane, &id).await;
    let mut leftovers = Leftovers::new();
    assert!(!leftovers.round(&n1.service).await);
    assert_eq!(entry(&plane, &id).await, before);
    let failed = client.fail_move(graph(&id), request.revision, "no copy".into());
    failed.await.unwrap();
    assert!(leftovers.round(&n1.service).await);
    assert!(entry(&plane, &id).await.is_none());
}

// ----- Failures -----------------------------------------------------------------

#[tokio::test]
async fn a_failed_step_is_tried_again_whether_or_not_it_was_applied() {
    for method in ["claim", "mark_deleting", "remove_graph"] {
        for applied in [false, true] {
            let plane = MemoryControlPlane::new();
            let (id, n1, script, client) = lost(&plane).await;
            if applied {
                // The step is applied, and its answer lost.
                script.before(method, move || client.inject(Fault::LostAnswer));
            } else {
                script.fail(method, unavailable(), 1);
            }
            let mut leftovers = Leftovers::new();
            assert!(!leftovers.round(&n1.service).await, "{method} {applied}");
            let left = entry(&plane, &id).await.map(|entry| entry.value);
            let (state, epoch) = match (method, applied) {
                ("claim", false) => (GraphState::Active, 1),
                ("claim", true) | ("mark_deleting", false) => (GraphState::Active, 2),
                ("mark_deleting", true) | ("remove_graph", false) => (GraphState::Deleting, 2),
                _ => {
                    assert_eq!(left, None);
                    assert!(leftovers.round(&n1.service).await);
                    assert!(!n1.cluster().recorded(&id));
                    continue;
                }
            };
            let left = left.expect("the entry is left");
            assert_eq!((left.state, left.epoch.get()), (state, epoch), "{method}");
            assert!(leftovers.round(&n1.service).await, "{method} {applied}");
            assert!(entry(&plane, &id).await.is_none());
            assert!(!n1.cluster().recorded(&id));
        }
    }
}

#[tokio::test]
async fn a_lease_lost_after_the_claim_does_not_stop_the_removal() {
    let plane = MemoryControlPlane::new();
    let (id, n1, script, _) = lost(&plane).await;
    script.fail("mark_deleting", unavailable(), 1);
    let mut leftovers = Leftovers::new();
    assert!(!leftovers.round(&n1.service).await);
    plane.advance(Duration::from_secs(11));
    n1.cluster().renew().await.unwrap();
    // The next join claims it again, as any graph this process claimed.
    n1.cluster().join().await.unwrap();
    assert_eq!(active(&plane, &id).await, 3);
    assert!(leftovers.round(&n1.service).await);
    assert!(entry(&plane, &id).await.is_none());
}

#[tokio::test]
async fn a_process_that_crashes_halfway_leaves_the_rest_to_the_next_one() {
    for method in ["mark_deleting", "remove_graph"] {
        let plane = MemoryControlPlane::new();
        let mut process = Process::start(&plane, "n1", Build::default).await;
        let id = create(process.node(), json!({"mode": "standalone"})).await;
        process.crash().await;
        let (n1, script, client) = scripted(&plane, &process).await;
        script.fail(method, unavailable(), 1);
        assert!(!Leftovers::new().round(&n1.service).await);
        let lease = client.node(node_id("n1")).await.unwrap().unwrap();
        drop(n1);
        client.revoke_lease(lease.value.lease).await.unwrap();
        assert!(entry(&plane, &id).await.is_some());
        process.restart().await;
        let mut leftovers = Leftovers::new();
        assert!(leftovers.round(&process.node().service).await, "{method}");
        assert!(entry(&plane, &id).await.is_none());
    }
}

#[tokio::test]
async fn a_catalog_that_cannot_be_read_and_one_failing_graph_hold_up_nothing_else() {
    let plane = MemoryControlPlane::new();
    let mut process = Process::start(&plane, "n1", Build::default).await;
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(create(process.node(), json!({"mode": "standalone"})).await);
    }
    ids.sort();
    process.crash().await;
    let (n1, script, _) = scripted(&plane, &process).await;
    let mut leftovers = Leftovers {
        page: 1,
        ..Leftovers::new()
    };
    script.fail("all_graphs", unavailable(), 1);
    assert!(!leftovers.round(&n1.service).await);
    assert_eq!(leftovers.scan, Scan::After(None));
    // The second page fails: the first page's graph goes meanwhile, and
    // the next round reads on from there.
    script.before("all_graphs", || {});
    let failing = Arc::clone(&script);
    script.before("all_graphs", move || {
        failing.fail("all_graphs", unavailable(), 1);
    });
    assert!(!leftovers.round(&n1.service).await);
    assert!(entry(&plane, &ids[0]).await.is_none());
    assert!(entry(&plane, &ids[1]).await.is_some());
    // The second graph's claim fails: the third goes all the same.
    script.fail("claim", unavailable(), 1);
    assert!(!leftovers.round(&n1.service).await);
    assert!(entry(&plane, &ids[1]).await.is_some());
    assert!(entry(&plane, &ids[2]).await.is_none());
    assert!(leftovers.round(&n1.service).await);
    assert!(entry(&plane, &ids[1]).await.is_none());
}
