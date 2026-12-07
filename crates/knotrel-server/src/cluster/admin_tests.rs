//! The cluster administration routes on nodes of one process, on the
//! in-memory control plane.

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use knotrel_cluster::{
    ClaimRequest, ClusterNodeId, ControlPlane, Epoch, GraphId, LeaseTtl, MemoryClient,
    MemoryControlPlane, NewGraph, NodeRegistration, ReservationRequest, Room, TenantId,
};
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::auth::{Authentication, GatewayIdentity};
use crate::migration::test_support::{Build, begin, create, keep_lease, node, node_built};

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

/// Registers `name` under a lease of its own on `client`, as a node that
/// advertises nothing this release reads; returns the lease.
async fn register(client: &MemoryClient, name: &str) -> knotrel_cluster::LeaseId {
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
            advertised: String::new(),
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
    assert!(nodes[0]["capacity"]["max_graphs"].as_u64().unwrap() > 0);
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
            "claim": {"node": "n0", "epoch": "1"}, "move": null,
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
}

#[tokio::test]
async fn the_routes_are_unknown_without_cluster_mode() {
    let app = crate::router_with_config(crate::ServerConfig::default());
    for path in [
        "/v1/cluster/nodes",
        "/v1/cluster/graphs",
        &format!("/v1/cluster/graphs/{G1}"),
    ] {
        let (status, body) = get(&app, path).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
        // The router's own answer to an unknown path, as in 1.4.
        assert_eq!(body, Value::Null, "{path}");
    }
}
