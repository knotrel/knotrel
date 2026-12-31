//! The cluster administration routes on nodes of one process, on the
//! in-memory control plane.

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use std::sync::Arc;

use knotrel_cluster::{
    ClaimRequest, ClusterNodeId, Conflict, ControlPlane, ControlPlaneError, Drain, Epoch, Fault,
    GraphId, LeaseTtl, MemoryClient, MemoryControlPlane, NewGraph, NodeRegistration,
    ReservationRequest, Room, TenantId,
};
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::auth::{Authentication, GatewayIdentity};
use crate::migration::test_support::{Build, begin, create, keep_lease, node, node_built};
use crate::scripted_plane::{ScriptedPlane, at_once};

const G1: &str = "g_00000000-0000-4000-8000-000000000001";
const G2: &str = "g_00000000-0000-4000-8000-000000000002";
const G3: &str = "g_00000000-0000-4000-8000-000000000003";

/// A GET of `path` on `app` with `headers`: status, `Cache-Control` and
/// body.
async fn read(
    app: &Router,
    path: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, Option<String>, Value) {
    let mut request = Request::builder().method("GET").uri(path);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let cache = response
        .headers()
        .get(header::CACHE_CONTROL)
        .map(|value| value.to_str().unwrap().to_owned());
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (
        status,
        cache,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn get(app: &Router, path: &str) -> (StatusCode, Value) {
    let (status, _, body) = read(app, path, &[]).await;
    (status, body)
}

fn node_id(name: &str) -> ClusterNodeId {
    ClusterNodeId::new(name).unwrap()
}

/// A `method` request of `path` on `app`, with `body` as JSON if any:
/// status and body.
async fn send(app: &Router, method: &str, path: &str, body: Option<&str>) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::CONTENT_TYPE, "application/json")
        .body(body.map_or_else(Body::empty, |body| Body::from(body.to_owned())))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// `POST /v1/cluster/graphs/{id}/move` to `destination` on `app`.
async fn request_move(app: &Router, id: &str, destination: &str) -> (StatusCode, Value) {
    let body = json!({ "destination": destination }).to_string();
    let path = format!("/v1/cluster/graphs/{id}/move");
    send(app, "POST", &path, Some(&body)).await
}

/// `DELETE /v1/cluster/graphs/{id}/move` on `app`.
async fn withdraw(app: &Router, id: &str) -> (StatusCode, Value) {
    send(
        app,
        "DELETE",
        &format!("/v1/cluster/graphs/{id}/move"),
        None,
    )
    .await
}

/// Registers `name` under a lease of its own on `client`, as a node that
/// advertises nothing this release reads; returns the lease.
async fn register(client: &MemoryClient, name: &str) -> knotrel_cluster::LeaseId {
    register_advertising(client, name, "").await
}

/// Registers `name` under a lease of its own on `client`, advertising
/// `advertised`; returns the lease.
async fn register_advertising(
    client: &MemoryClient,
    name: &str,
    advertised: &str,
) -> knotrel_cluster::LeaseId {
    let lease = client
        .grant_lease(LeaseTtl::from_secs(60).unwrap())
        .await
        .unwrap()
        .lease;
    client
        .register_node(NodeRegistration {
            node: node_id(name),
            lease,
            client_url: format!("https://{name}.example:8080"),
            internal_url: format!("http://{name}.internal:9090"),
            advertised: advertised.to_owned(),
        })
        .await
        .unwrap();
    lease
}

/// Catalogues `graph` of `tenant` on `owner`, with an opaque record.
async fn catalogue(client: &MemoryClient, graph: &str, tenant: TenantId, owner: &str) {
    let registration = client.node(node_id(owner)).await.unwrap().unwrap().revision;
    client
        .create_graph(NewGraph {
            graph: GraphId::new(graph).unwrap(),
            tenant,
            record: "{}".into(),
            owner: node_id(owner),
            creation: None,
            tenant_max_graphs: None,
            reservation: ReservationRequest {
                bytes: 0,
                registration,
                room: Room::UNBOUNDED,
            },
            replica_set: None,
            now_ms: 0,
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn nodes_are_listed_with_their_advertised_capacity() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    register(&n0.client, "n2").await;
    let (status, cache, body) = read(&n1.app, "/v1/cluster/nodes", &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(cache.as_deref(), Some("no-store"));
    let nodes = body["nodes"].as_array().unwrap();
    let names: Vec<&str> = nodes.iter().map(|n| n["node"].as_str().unwrap()).collect();
    assert_eq!(names, ["n0", "n1", "n2"]);
    assert_eq!(nodes[0]["url"], "https://n0.example:8080");
    assert_eq!(nodes[0]["capacity"]["graphs"], 0);
    assert_eq!(nodes[0]["capacity"]["kept_copies"], 0);
    assert!(nodes[0]["capacity"]["max_graphs"].as_u64().unwrap() > 0);
    assert_eq!(nodes[0]["capacity"]["tenant_max_graphs"], 16);
    assert_eq!(nodes[0]["capacity"]["memory_budget"], Value::Null);
    assert_eq!(nodes[0]["capacity"]["memory_used"], 0);
    // An advertisement this release does not read shows no capacity.
    assert_eq!(nodes[2]["capacity"], Value::Null);
}

#[tokio::test]
async fn graphs_of_every_tenant_are_listed_in_pages() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    keep_lease(&n0);
    let durable = create(&n0, json!({"mode": "durable"})).await;
    // A lost owner: registered for the creation, then its lease revoked.
    let lease = register(&n0.client, "n9").await;
    catalogue(&n0.client, G1, TenantId::named("acme").unwrap(), "n9").await;
    catalogue(&n0.client, G2, TenantId::named("globex").unwrap(), "n0").await;
    catalogue(&n0.client, G3, TenantId::local_default(), "n0").await;
    n0.client.revoke_lease(lease).await.unwrap();
    // A deletion marked and not completed yet is listed too.
    let g3 = GraphId::new(G3).unwrap();
    let revision = n0.client.graph(g3.clone()).await.unwrap().unwrap().revision;
    n0.client.mark_deleting(g3, revision).await.unwrap();

    let (status, cache, first) = read(&n0.app, "/v1/cluster/graphs?limit=2", &[]).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(cache.as_deref(), Some("no-store"));
    let graphs = first["graphs"].as_array().unwrap();
    assert_eq!(graphs.len(), 2);
    assert_eq!(
        graphs[0],
        json!({
            "id": G1, "tenant": "acme", "owner": "n9", "owner_registered": false,
            "epoch": "0", "state": "loading", "movable": false,
        })
    );
    assert_eq!(graphs[1]["tenant"], "globex");
    assert_eq!(graphs[1]["owner_registered"], true);
    assert_eq!(first["next_after"], G2);

    let (status, rest) = get(&n0.app, &format!("/v1/cluster/graphs?after={G2}")).await;
    assert_eq!(status, StatusCode::OK, "{rest}");
    let graphs = rest["graphs"].as_array().unwrap();
    assert_eq!(graphs.len(), 2);
    assert_eq!(graphs[0]["id"], G3);
    assert_eq!(graphs[0]["tenant"], Value::Null);
    assert_eq!(graphs[0]["state"], "deleting");
    // A graph created through the node: active, claimed at epoch 1, movable.
    assert_eq!(graphs[1]["id"], durable.as_str());
    assert_eq!(graphs[1]["state"], "active");
    assert_eq!(graphs[1]["epoch"], "1");
    assert_eq!(graphs[1]["movable"], true);
    assert_eq!(rest["next_after"], Value::Null);
}

#[tokio::test]
async fn listing_parameters_are_checked() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    for query in ["limit=0", "limit=1001", "limit=+5", "limit=x"] {
        let (status, body) = get(&n0.app, &format!("/v1/cluster/graphs?{query}")).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{query}");
        assert_eq!(body["code"], "invalid_request", "{query}");
    }
    let (status, body) = get(&n0.app, "/v1/cluster/graphs?tenant=acme").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["code"], "invalid_request");
    let (status, body) = get(&n0.app, "/v1/cluster/graphs?after=default").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["code"], "invalid_cursor");
    let (status, body) = get(&n0.app, "/v1/cluster/graphs?limit=1000").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({"graphs": [], "next_after": null}));
}

#[tokio::test]
async fn one_graph_shows_its_claim_and_its_move() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    keep_lease(&n0);
    let id = create(&n0, json!({"mode": "durable"})).await;
    let path = format!("/v1/cluster/graphs/{id}");
    let (status, cache, body) = read(&n1.app, &path, &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(cache.as_deref(), Some("no-store"));
    assert_eq!(
        body,
        json!({
            "id": id, "tenant": null, "owner": "n0", "owner_registered": true,
            "epoch": "1", "state": "active", "movable": true,
            "claim": {"node": "n0", "epoch": "1"}, "move": null, "move_request": null,
            "replication": null,
        })
    );

    // A planned move to n1, still copying.
    begin(&n1, &id).await;
    let (status, body) = get(&n1.app, &path).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["move"],
        json!({"source": "n0", "destination": "n1", "epoch": "1", "state": "copying"})
    );
}

#[tokio::test]
async fn a_graph_without_owner_shows_no_claim() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let lease = register(&n0.client, "n9").await;
    catalogue(&n0.client, G1, TenantId::named("acme").unwrap(), "n9").await;
    // Claimed by its owner, which then is lost: the claim goes with its
    // lease.
    n0.client
        .claim(ClaimRequest {
            graph: GraphId::new(G1).unwrap(),
            node: node_id("n9"),
            lease,
            expected_epoch: Epoch::ZERO,
        })
        .await
        .unwrap();
    let (_, claimed) = get(&n0.app, &format!("/v1/cluster/graphs/{G1}")).await;
    assert_eq!(claimed["claim"], json!({"node": "n9", "epoch": "1"}));
    n0.client.revoke_lease(lease).await.unwrap();
    let (status, body) = get(&n0.app, &format!("/v1/cluster/graphs/{G1}")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["owner_registered"], false);
    assert_eq!(body["epoch"], "1");
    assert_eq!(body["claim"], Value::Null);
}

#[tokio::test]
async fn unknown_graphs_answer_not_found() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    for id in [G1, "default", "nonsense"] {
        let (status, body) = get(&n0.app, &format!("/v1/cluster/graphs/{id}")).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{id}");
        assert_eq!(body["code"], "graph_not_found", "{id}");
    }
}

#[tokio::test]
async fn an_unreadable_catalog_answers_cluster_unavailable() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    n0.client.set_reachable(false);
    for path in [
        "/v1/cluster/nodes".to_owned(),
        "/v1/cluster/graphs".to_owned(),
        format!("/v1/cluster/graphs/{G1}"),
    ] {
        let (status, body) = get(&n0.app, &path).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert_eq!(body["code"], "cluster_unavailable", "{path}");
    }
    n0.client.set_reachable(true);
}

#[tokio::test]
async fn a_move_is_requested_shown_and_withdrawn() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    keep_lease(&n0);
    let id = create(&n0, json!({"mode": "durable"})).await;
    // Any node records it, here one that takes no part in the move.
    let n2 = node(&plane, "n2").await;
    let (status, body) = request_move(&n2.app, &id, "n1").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["source"], "n0");
    assert_eq!(body["destination"], "n1");
    assert_eq!(body["state"], "pending");
    assert_eq!(body["reason"], Value::Null);
    assert!(body["requested_at"].as_str().unwrap().ends_with('Z'));
    // The destination's room is reserved for it.
    let held = n0.client.reservations(node_id("n1")).await.unwrap();
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].graph.as_str(), id);
    let (status, detail) = get(&n0.app, &format!("/v1/cluster/graphs/{id}")).await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(detail["move_request"], body);
    // A second request is refused while the first is pending.
    let (status, again) = request_move(&n0.app, &id, "n2").await;
    assert_eq!(status, StatusCode::CONFLICT, "{again}");
    assert_eq!(again["code"], "move_refused");
    assert!(
        again["message"]
            .as_str()
            .unwrap()
            .contains("already requested")
    );
    // Withdrawn, it ends its reservation; there is nothing left to withdraw.
    let (status, body) = withdraw(&n1.app, &id).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    assert!(
        n0.client
            .reservations(node_id("n1"))
            .await
            .unwrap()
            .is_empty()
    );
    let (status, body) = withdraw(&n1.app, &id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "move_refused");
    // A failed request is withdrawn too, and shows its reason until then.
    request_move(&n0.app, &id, "n1").await;
    let pending = n0.client.move_request(GraphId::new(&*id).unwrap()).await;
    let revision = pending.unwrap().unwrap().revision;
    n0.client
        .fail_move(GraphId::new(&*id).unwrap(), revision, "no copy".into())
        .await
        .unwrap();
    let (_, detail) = get(&n0.app, &format!("/v1/cluster/graphs/{id}")).await;
    assert_eq!(detail["move_request"]["state"], "failed");
    assert_eq!(detail["move_request"]["reason"], "no copy");
    let (status, body) = withdraw(&n0.app, &id).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
}

#[tokio::test]
async fn a_move_is_refused_unless_the_graph_and_the_destination_allow_it() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    keep_lease(&n0);
    let id = create(&n0, json!({"mode": "durable"})).await;
    // Not a graph, or not catalogued.
    for unknown in ["default", G2] {
        let (status, body) = request_move(&n0.app, unknown, "n1").await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{unknown}");
        assert_eq!(body["code"], "graph_not_found");
        let (status, _) = withdraw(&n0.app, unknown).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{unknown}");
    }
    // The body names one valid node identifier.
    let path = format!("/v1/cluster/graphs/{id}/move");
    for body in ["{}", r#"{"destination":"n1","x":1}"#, "nope"] {
        let (status, answer) = send(&n0.app, "POST", &path, Some(body)).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert_eq!(answer["code"], "invalid_request", "{body}");
    }
    let (status, body) = request_move(&n0.app, &id, "n/1").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    let refusal = async |id: &str, destination: &str| {
        let (status, body) = request_move(&n0.app, id, destination).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["code"], "move_refused");
        body["message"].as_str().unwrap().to_owned()
    };
    assert!(refusal(&id, "n9").await.contains("not registered"));
    register(&n0.client, "n8").await;
    assert!(refusal(&id, "n8").await.contains("no capacity"));
    let full = r#"{"v":1,"graphs":1,"max_graphs":1,"memory_budget":null,"memory_used":0}"#;
    register_advertising(&n0.client, "n7", full).await;
    assert!(refusal(&id, "n7").await.contains("no room"));
    assert!(refusal(&id, "n0").await.contains("already"));
    // A graph that does not move.
    register(&n0.client, "n9").await;
    catalogue(&n0.client, G1, TenantId::local_default(), "n9").await;
    assert!(refusal(G1, "n1").await.contains("durable"));
    // A move under way.
    begin(&n1, &id).await;
    assert!(refusal(&id, "n1").await.contains("under way"));
    // A graph being deleted.
    let other = create(&n0, json!({"mode": "durable"})).await;
    let graph = GraphId::new(&*other).unwrap();
    let revision = n0
        .client
        .graph(graph.clone())
        .await
        .unwrap()
        .unwrap()
        .revision;
    n0.client.mark_deleting(graph, revision).await.unwrap();
    assert!(refusal(&other, "n1").await.contains("not active"));
}

#[tokio::test]
async fn a_move_the_destination_began_is_not_withdrawn() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    keep_lease(&n0);
    let id = create(&n0, json!({"mode": "durable"})).await;
    let (status, body) = request_move(&n0.app, &id, "n1").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    begin(&n1, &id).await;
    let (status, body) = withdraw(&n0.app, &id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["message"].as_str().unwrap().contains("begun"));
}

/// `POST /v1/cluster/nodes/{name}/drain` on `app`, with `body` if any.
async fn drain(app: &Router, name: &str, body: Option<&str>) -> (StatusCode, Value) {
    send(
        app,
        "POST",
        &format!("/v1/cluster/nodes/{name}/drain"),
        body,
    )
    .await
}

/// `DELETE /v1/cluster/nodes/{name}/drain` on `app`.
async fn end_drain(app: &Router, name: &str) -> (StatusCode, Value) {
    send(
        app,
        "DELETE",
        &format!("/v1/cluster/nodes/{name}/drain"),
        None,
    )
    .await
}

#[tokio::test]
async fn a_drain_is_requested_shown_and_ended() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    node(&plane, "n1").await;
    keep_lease(&n0);
    let (status, body) = drain(&n0.app, "n1", None).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["node"], "n1");
    assert_eq!(body["force"], false);
    let requested_at = body["requested_at"].as_str().unwrap().to_owned();
    assert!(requested_at.ends_with('Z'), "{requested_at}");
    let (_, body) = get(&n0.app, "/v1/cluster/nodes").await;
    assert_eq!(body["nodes"][0]["drain"], Value::Null);
    assert_eq!(body["nodes"][1]["drain"]["force"], false);
    assert_eq!(
        body["nodes"][1]["drain"]["requested_at"],
        requested_at.as_str()
    );

    // Asked again, it keeps its first time and takes the new force.
    let (status, body) = drain(&n0.app, "n1", Some(r#"{"force": true}"#)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["force"], true);
    assert_eq!(body["requested_at"], requested_at.as_str());

    // No move goes to a draining node.
    let id = create(&n0, json!({"mode": "durable"})).await;
    let (status, body) = request_move(&n0.app, &id, "n1").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["message"].as_str().unwrap().contains("drained"),
        "{body}"
    );

    let (status, _) = end_drain(&n0.app, "n1").await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    // Ending it again changes nothing.
    let (status, _) = end_drain(&n0.app, "n1").await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (_, body) = get(&n0.app, "/v1/cluster/nodes").await;
    assert_eq!(body["nodes"][1]["drain"], Value::Null);
    let (status, body) = request_move(&n0.app, &id, "n1").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
}

#[tokio::test]
async fn a_drain_needs_a_registered_node_and_a_valid_body() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    for name in ["n9", "not%20a%20node"] {
        let (status, body) = drain(&n0.app, name, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{name}: {body}");
        assert_eq!(body["code"], "cluster_node_not_found", "{name}");
    }
    let (status, body) = end_drain(&n0.app, "not%20a%20node").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["code"], "cluster_node_not_found");
    for body in ["nope", r#"{"force": 1}"#, r#"{"destination": "n1"}"#] {
        let (status, answer) = drain(&n0.app, "n0", Some(body)).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}: {answer}");
    }
    let (status, body) = drain(&n0.app, "n0", Some("{}")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
}

#[tokio::test]
async fn control_plane_failures_of_a_drain_are_told_apart() {
    let plane = MemoryControlPlane::new();
    let (n0, script) = scripted(&plane, "n0").await;
    let unavailable = || ControlPlaneError::Unavailable("scripted".into());
    let unknown = || ControlPlaneError::OutcomeUnknown("scripted".into());
    for (method, error, code) in [
        ("mark_drain", unavailable(), "cluster_unavailable"),
        ("mark_drain", unknown(), "unavailable"),
        ("clear_drain", unavailable(), "cluster_unavailable"),
        ("clear_drain", unknown(), "unavailable"),
    ] {
        script.fail(method, error, 1);
        let (status, body) = if method == "mark_drain" {
            drain(&n0.app, "n0", None).await
        } else {
            end_drain(&n0.app, "n0").await
        };
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{method}: {body}");
        assert_eq!(body["code"], code, "{method}");
    }
    script.fail("drains", unavailable(), 1);
    let (status, body) = get(&n0.app, "/v1/cluster/nodes").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "cluster_unavailable");
}

/// A node on a scripted control plane.
async fn scripted(
    plane: &MemoryControlPlane,
    name: &str,
) -> (crate::migration::test_support::Node, Arc<ScriptedPlane>) {
    let script = Arc::new(ScriptedPlane::new(plane.connect()));
    let build = Build {
        plane: Some(Arc::clone(&script) as Arc<dyn ControlPlane>),
        ..Build::default()
    };
    (node_built(plane, name, build).await, script)
}

#[tokio::test]
async fn control_plane_failures_of_a_move_request_are_told_apart() {
    let plane = MemoryControlPlane::new();
    let (n0, script) = scripted(&plane, "n0").await;
    node(&plane, "n1").await;
    keep_lease(&n0);
    let id = create(&n0, json!({"mode": "durable"})).await;
    let conflict = |conflict| ControlPlaneError::Conflict(conflict);
    let cases = [
        (
            conflict(Conflict::GraphNotFound),
            StatusCode::NOT_FOUND,
            "graph_not_found",
        ),
        (
            conflict(Conflict::NodeNotRegistered),
            StatusCode::CONFLICT,
            "move_refused",
        ),
        (
            conflict(Conflict::RevisionMismatch { current: None }),
            StatusCode::CONFLICT,
            "move_refused",
        ),
        (
            ControlPlaneError::Unavailable("scripted".into()),
            StatusCode::SERVICE_UNAVAILABLE,
            "cluster_unavailable",
        ),
        (
            ControlPlaneError::OutcomeUnknown("scripted".into()),
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
        ),
    ];
    for (error, status, code) in cases {
        let changed = matches!(
            error,
            ControlPlaneError::Conflict(Conflict::RevisionMismatch { .. })
        );
        let times = if changed { super::MOVE_ATTEMPTS } else { 1 };
        script.fail("request_move", error.clone(), times);
        let (answered, body) = request_move(&n0.app, &id, "n1").await;
        assert_eq!(answered, status, "{error}: {body}");
        assert_eq!(body["code"], code, "{error}");
    }
    // A withdrawal that loses its race, and a catalog that cannot be read.
    request_move(&n0.app, &id, "n1").await;
    script.fail("remove_move", conflict(Conflict::MoveRequestNotFound), 1);
    let (status, body) = withdraw(&n0.app, &id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["message"].as_str().unwrap().contains("no move"));
    script.fail(
        "move_request",
        ControlPlaneError::Unavailable("scripted".into()),
        1,
    );
    let (status, body) = withdraw(&n0.app, &id).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    script.fail("node", ControlPlaneError::Unavailable("scripted".into()), 1);
    let (status, body) = request_move(&n0.app, &id, "n1").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
}

/// Registers `name` again as it is: a node does so whenever the capacity it
/// advertises changes, and every registration has a new revision.
fn renew_registration(client: &MemoryClient, name: &str) {
    let before = at_once(client.node(node_id(name))).unwrap().unwrap();
    let after = at_once(client.register_node(before.value)).unwrap();
    assert!(after.revision > before.revision);
}

/// `n0` with a graph, on a scripted control plane, and `n1` to move it to.
struct Moving {
    n0: crate::migration::test_support::Node,
    n1: crate::migration::test_support::Node,
    script: Arc<ScriptedPlane>,
    id: String,
}

impl Moving {
    async fn new(plane: &MemoryControlPlane) -> Self {
        let (n0, script) = scripted(plane, "n0").await;
        let n1 = node(plane, "n1").await;
        keep_lease(&n0);
        let id = create(&n0, json!({"mode": "durable"})).await;
        Self { n0, n1, script, id }
    }

    /// Renews the destination's registration before the next `times`
    /// requests reach the control plane, that is after each was prepared.
    fn renew_before_requests(&self, times: usize) {
        for _ in 0..times {
            let client = self.n1.client.clone();
            self.script
                .before("request_move", move || renew_registration(&client, "n1"));
        }
    }

    /// The move requested, and how many reservations the destination holds.
    async fn recorded(&self) -> (Option<String>, usize) {
        let graph = GraphId::new(&self.id).unwrap();
        let request = self.n1.client.move_request(graph).await.unwrap();
        let held = self.n1.client.reservations(node_id("n1")).await.unwrap();
        (
            request.map(|request| request.value.source.to_string()),
            held.len(),
        )
    }

    /// The attempts refused because the registration had changed.
    fn refused(&self) -> u64 {
        self.n0
            .cluster()
            .telemetry()
            .reservation_refusals("changed")
    }
}

/// The race seen while measuring 1.9.0: the destination registers again
/// between the reading and the request.
#[tokio::test]
async fn a_move_is_requested_again_when_the_destination_registers_meanwhile() {
    for plane in [
        MemoryControlPlane::new(),
        MemoryControlPlane::with_layout2(),
    ] {
        let moving = Moving::new(&plane).await;
        moving.renew_before_requests(super::MOVE_ATTEMPTS - 1);
        let (status, body) = request_move(&moving.n0.app, &moving.id, "n1").await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert_eq!(moving.refused(), 2);
        // One request, and one reservation for it.
        assert_eq!(moving.recorded().await, (Some("n0".to_owned()), 1));
    }
}

#[tokio::test]
async fn a_move_is_refused_when_the_destination_keeps_registering() {
    let moving = Moving::new(&MemoryControlPlane::new()).await;
    moving.renew_before_requests(super::MOVE_ATTEMPTS);
    let (status, body) = request_move(&moving.n0.app, &moving.id, "n1").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "move_refused");
    assert!(body["message"].as_str().unwrap().contains("retry"));
    assert_eq!(moving.refused(), 3);
    assert_eq!(moving.recorded().await, (None, 0));
}

/// The second attempt goes by what is true then, not by the first reading.
#[tokio::test]
async fn a_move_requested_again_is_checked_again() {
    let moving = Moving::new(&MemoryControlPlane::new()).await;
    let client = moving.n1.client.clone();
    moving.script.before("request_move", move || {
        renew_registration(&client, "n1");
        let drain = Drain {
            node: node_id("n1"),
            requested_at_ms: 0,
            force: false,
        };
        at_once(client.mark_drain(drain)).unwrap();
    });
    let (status, body) = request_move(&moving.n0.app, &moving.id, "n1").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["message"].as_str().unwrap().contains("being drained"));
    assert_eq!(moving.recorded().await, (None, 0));
}

/// The graph changes owner between the attempts: the request was not for the
/// graph as the new owner holds it, so it is not sent again.
#[tokio::test]
async fn a_move_is_not_requested_again_from_another_owner() {
    let plane = MemoryControlPlane::new();
    let moving = Moving::new(&plane).await;
    let n2 = node(&plane, "n2").await;
    let graph = GraphId::new(&moving.id).unwrap();
    let registered = n2.client.node(node_id("n2")).await.unwrap().unwrap();
    let request = ClaimRequest {
        graph: graph.clone(),
        node: node_id("n2"),
        lease: registered.value.lease,
        expected_epoch: Epoch::new(1),
    };
    let client = n2.client.clone();
    moving.script.before("request_move", move || {
        renew_registration(&client, "n1");
        at_once(client.release(request.graph.clone(), node_id("n0"), Epoch::new(1))).unwrap();
        at_once(client.adopt(request, node_id("n0"))).unwrap();
    });
    let (status, body) = request_move(&moving.n0.app, &moving.id, "n1").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "move_refused");
    assert_eq!(moving.recorded().await, (None, 0));
    let entry = n2.client.graph(graph).await.unwrap().unwrap().value;
    assert_eq!((entry.owner, entry.epoch), (node_id("n2"), Epoch::new(2)));
}

/// An attempt whose answer is lost may stand: it is the last one.
#[tokio::test]
async fn a_move_request_with_an_unknown_outcome_is_not_sent_again() {
    let moving = Moving::new(&MemoryControlPlane::new()).await;
    moving.renew_before_requests(1);
    let client = moving.script.client();
    let lose = move || client.inject(Fault::LostAnswer);
    moving.script.before("request_move", lose);
    let (third, sent) = std::sync::mpsc::channel();
    let sentinel = move || third.send(()).unwrap();
    moving.script.before("request_move", sentinel);
    let (status, body) = request_move(&moving.n0.app, &moving.id, "n1").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "unavailable");
    assert!(body["message"].as_str().unwrap().contains("read the graph"));
    assert!(sent.try_recv().is_err(), "no third attempt");
    // It was recorded, once.
    assert_eq!(moving.recorded().await, (Some("n0".to_owned()), 1));
}

#[test]
fn only_a_changed_registration_is_tried_again_and_not_for_long() {
    use std::time::Duration;
    let limit = Duration::from_secs(30);
    let send_again = |error: ControlPlaneError, attempt, elapsed| {
        super::send_again(&error, attempt, Duration::from_secs(elapsed), limit)
    };
    let changed = || ControlPlaneError::Conflict(Conflict::RevisionMismatch { current: None });
    assert!(send_again(changed(), 1, 0));
    assert!(send_again(changed(), super::MOVE_ATTEMPTS - 1, 14));
    // Out of attempts, and out of time.
    assert!(!send_again(changed(), super::MOVE_ATTEMPTS, 0));
    assert!(!send_again(changed(), 1, 15));
    for error in [
        ControlPlaneError::OutcomeUnknown("lost".into()),
        ControlPlaneError::Unavailable("refused".into()),
        ControlPlaneError::Conflict(Conflict::NotInSync),
        ControlPlaneError::Conflict(Conflict::MigrationOpen),
        ControlPlaneError::Conflict(Conflict::NodeDraining),
        ControlPlaneError::Conflict(Conflict::NotOwner {
            owner: node_id("n2"),
        }),
    ] {
        assert!(!send_again(error.clone(), 1, 0), "{error}");
    }
}

#[tokio::test]
async fn the_routes_need_the_cluster_admin_role() {
    let plane = MemoryControlPlane::new();
    let build = Build {
        server: Some(Box::new(|config: crate::ServerConfig| {
            config.with_authentication(Authentication::gateway_identity(GatewayIdentity::new()))
        })),
        ..Build::default()
    };
    let n0 = node_built(&plane, "n0", build).await;
    let operator = [
        ("x-knotrel-auth-subject", "operator"),
        ("x-knotrel-auth-roles", "cluster-admin"),
    ];
    let tenant_admin = [
        ("x-knotrel-auth-subject", "admin"),
        ("x-knotrel-auth-tenant", "acme"),
        ("x-knotrel-auth-roles", "read,graph-admin,tenant-admin"),
    ];
    for path in [
        "/v1/cluster/nodes".to_owned(),
        "/v1/cluster/graphs".to_owned(),
        format!("/v1/cluster/graphs/{G1}"),
        "/v1/cluster/copies".to_owned(),
    ] {
        let (status, _, _) = read(&n0.app, &path, &[]).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}");
        let (status, _, body) = read(&n0.app, &path, &tenant_admin).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}");
        assert_eq!(body["code"], "forbidden", "{path}");
        let (status, _, _) = read(&n0.app, &path, &operator).await;
        assert_ne!(status, StatusCode::FORBIDDEN, "{path}");
        assert_ne!(status, StatusCode::UNAUTHORIZED, "{path}");
    }
    // In cluster mode the role is accepted among other roles too; without
    // cluster mode it is unknown (tests/auth.rs).
    let mixed = [
        ("x-knotrel-auth-subject", "operator"),
        ("x-knotrel-auth-roles", "read,cluster-admin,mutate"),
    ];
    let (status, _, body) = read(&n0.app, "/v1/cluster/nodes", &mixed).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let path = format!("/v1/cluster/graphs/{G1}/move");
    for method in ["POST", "DELETE"] {
        for (headers, expected) in [
            (&tenant_admin[..], StatusCode::FORBIDDEN),
            (&operator[..], StatusCode::NOT_FOUND),
        ] {
            let mut request = Request::builder().method(method).uri(&path);
            for (name, value) in headers {
                request = request.header(*name, *value);
            }
            let request = request
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"destination":"n1"}"#))
                .unwrap();
            let response = n0.app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), expected, "{method}");
        }
    }
    let adopt = format!("/v1/cluster/graphs/{G1}/adopt");
    let promote = format!("/v1/cluster/graphs/{G1}/promote");
    let copy = format!("/v1/cluster/copies/{G1}");
    let release = format!("/v1/cluster/copies/{G1}/release");
    for (path, method, expected) in [
        ("/v1/cluster/nodes/n9/drain", "POST", StatusCode::NOT_FOUND),
        (
            "/v1/cluster/nodes/n9/drain",
            "DELETE",
            StatusCode::NO_CONTENT,
        ),
        (adopt.as_str(), "POST", StatusCode::CONFLICT),
        (promote.as_str(), "POST", StatusCode::UNPROCESSABLE_ENTITY),
        (copy.as_str(), "DELETE", StatusCode::NOT_FOUND),
        (release.as_str(), "POST", StatusCode::NOT_FOUND),
    ] {
        for (headers, expected) in [
            (&tenant_admin[..], StatusCode::FORBIDDEN),
            (&operator[..], expected),
        ] {
            let mut request = Request::builder().method(method).uri(path);
            for (name, value) in headers {
                request = request.header(*name, *value);
            }
            let response = n0
                .app
                .clone()
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), expected, "{method} {path}");
        }
    }
}

#[tokio::test]
async fn the_routes_are_unknown_without_cluster_mode() {
    let app = crate::router_with_config(crate::ServerConfig::default());
    for path in [
        "/v1/cluster/nodes",
        "/v1/cluster/graphs",
        &format!("/v1/cluster/graphs/{G1}"),
        "/v1/cluster/copies",
    ] {
        let (status, body) = get(&app, path).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
        // The router's own answer to an unknown path, as in 1.4.
        assert_eq!(body, Value::Null, "{path}");
    }
    for path in [
        format!("/v1/cluster/graphs/{G1}/move"),
        "/v1/cluster/nodes/n0/drain".to_owned(),
        format!("/v1/cluster/graphs/{G1}/adopt"),
        format!("/v1/cluster/graphs/{G1}/promote"),
        format!("/v1/cluster/copies/{G1}"),
        format!("/v1/cluster/copies/{G1}/release"),
    ] {
        for method in ["POST", "DELETE"] {
            let (status, body) = send(&app, method, &path, Some("{}")).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{method} {path}");
            assert_eq!(body, Value::Null, "{method} {path}");
        }
    }
}

#[tokio::test]
async fn a_creation_is_placed_without_the_tenant_quota_when_the_tenant_cannot_be_counted() {
    let plane = MemoryControlPlane::new();
    let (n0, script) = scripted(&plane, "n0").await;
    keep_lease(&n0);
    // Without tenant anti-affinity, the counts only bound each node's
    // room: the graph is placed without them.
    script.fail(
        "list_graphs",
        ControlPlaneError::Unavailable("scripted".into()),
        1,
    );
    let id = create(&n0, json!({"mode": "durable"})).await;
    let entry = n0.client.graph(GraphId::new(&id).unwrap()).await.unwrap();
    assert_eq!(entry.unwrap().value.owner.as_str(), "n0");
}
