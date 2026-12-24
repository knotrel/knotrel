//! The tenant scope comes before the owner hint on every node of a cluster
//! ([ADR 0027] decision 2; threat model T8.6 and finding C1).
//!
//! Three nodes share one in-memory control plane and trust gateway-verified
//! identity. Two tenants each own one graph, on different nodes. For every
//! per-graph route, a principal of one tenant that names the other tenant's
//! graph gets the same 404 `graph_not_found` as for a graph that does not
//! exist, on the owner and on every other node. It never gets 421
//! `graph_not_owned`, 503 `graph_moving` or any owner field, so the answer
//! reveals neither that the graph exists nor where it lives.
//!
//! Each route also has a positive control: the same request from the
//! graph's own tenant reaches the ownership check (421 on a node that does
//! not own the graph, for the routes only the owner serves). A 404 that an
//! earlier check gave, such as a missing role or a disabled feature, would
//! therefore fail the test instead of passing it.
//!
//! [ADR 0027]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0027-owner-routing-and-no-effect-answers.md

use super::*;

use crate::auth::{Authentication, GatewayIdentity};

/// Every role a tenant principal can hold, so that no role check answers
/// before the lookup in the tenant's scope.
const ROLES: &str =
    "read,inspect,mutate,feeder-control,feeder-data,import,graph-admin,tenant-admin";

/// A graph identifier that no catalog holds.
const UNKNOWN: &str = "g_00000000000000000000000000000000";

/// The gateway headers of a principal of `tenant` with every role.
fn principal(tenant: &str) -> [(&'static str, &str); 3] {
    [
        ("x-knotrel-auth-subject", "alice"),
        ("x-knotrel-auth-tenant", tenant),
        ("x-knotrel-auth-roles", ROLES),
    ]
}

/// Three joined nodes that trust gateway-verified identity.
async fn gateway_cluster(test: &str) -> (MemoryControlPlane, [Node; 3]) {
    let plane = MemoryControlPlane::new();
    let nodes = [
        gateway_node(&plane, "n1", test).await,
        gateway_node(&plane, "n2", test).await,
        gateway_node(&plane, "n3", test).await,
    ];
    (plane, nodes)
}

/// One joined node that trusts gateway-verified identity.
async fn gateway_node(plane: &MemoryControlPlane, name: &str, test: &str) -> Node {
    let mut node = build(name, test);
    node.configure = |config| {
        config.with_authentication(Authentication::gateway_identity(GatewayIdentity::new()))
    };
    node.join(plane).await
}

/// Who serves a per-graph route in cluster mode ([ADR 0027] decision 6).
#[derive(Clone, Copy, Debug, PartialEq)]
enum Served {
    /// Any node, from the catalog (the graph resource).
    Anywhere,
    /// Only the owner (data, inspection, feeder, snapshot, backup routes).
    ByOwner,
}

/// One per-graph route: method, path below `/v1/graphs/{graph_id}`, body
/// and who serves it.
struct Route {
    method: &'static str,
    suffix: &'static str,
    body: Option<Value>,
    served: Served,
}

/// Every per-graph route of the router, one request each. `DELETE` comes
/// last; the graph's own tenant never sends it.
fn routes() -> Vec<Route> {
    let route = |method, suffix, body, served| Route {
        method,
        suffix,
        body,
        served,
    };
    let link = json!({"op": "link", "source": "1", "target": "2"});
    vec![
        route("GET", "", None, Served::Anywhere),
        route(
            "PATCH",
            "",
            Some(json!({"metadata": {"team": "x"}})),
            Served::Anywhere,
        ),
        route("POST", "/operations", Some(link.clone()), Served::ByOwner),
        route(
            "POST",
            "/batch",
            Some(json!({"operations": [link]})),
            Served::ByOwner,
        ),
        route("GET", "/stats", None, Served::ByOwner),
        route("GET", "/nodes", None, Served::ByOwner),
        route("GET", "/nodes/1", None, Served::ByOwner),
        route("GET", "/nodes/1/edges", None, Served::ByOwner),
        route("GET", "/edges", None, Served::ByOwner),
        route("POST", "/feeder/session", Some(json!({})), Served::ByOwner),
        route(
            "POST",
            "/feeder/heartbeat",
            Some(json!({})),
            Served::ByOwner,
        ),
        route("POST", "/feeder/import", Some(json!({})), Served::ByOwner),
        route("POST", "/feeder/events", Some(json!({})), Served::ByOwner),
        route("POST", "/feeder/gap", Some(json!({})), Served::ByOwner),
        route("POST", "/feeder/barrier", Some(json!({})), Served::ByOwner),
        route("POST", "/snapshots", None, Served::ByOwner),
        route("POST", "/backups", Some(json!({})), Served::ByOwner),
        route("POST", "/replace", Some(json!({})), Served::ByOwner),
        route("POST", "/import", Some(json!({})), Served::ByOwner),
        route("DELETE", "", None, Served::Anywhere),
    ]
}

/// Sends `route` for graph `id` to `node` as a principal of `tenant`.
async fn request(
    node: &Node,
    route: &Route,
    tenant: &str,
    id: &str,
) -> (StatusCode, HeaderMap, Value) {
    let path = format!("/v1/graphs/{id}{}", route.suffix);
    send(
        node,
        route.method,
        &path,
        &principal(tenant),
        route.body.clone(),
    )
    .await
}

/// Creates a graph of `tenant` on `node` and checks that `node` owns it.
async fn create_for(plane: &MemoryControlPlane, node: &Node, tenant: &str) -> String {
    let (status, _, body) = send(
        node,
        "POST",
        "/v1/graphs",
        &principal(tenant),
        Some(json!({"mode": "durable"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let id = body["id"].as_str().unwrap().to_owned();
    let entry = plane.connect().graph(graph(&id)).await.unwrap().unwrap();
    assert_eq!(
        entry.value.owner.as_str(),
        node.cluster().inner.node.as_str()
    );
    id
}

/// What the graph's own tenant sees of graph `id` on its owner: its stats
/// and its record.
async fn seen(owner: &Node, tenant: &str, id: &str) -> (Value, Value) {
    let path = format!("/v1/graphs/{id}");
    let (status, _, stats) = send(
        owner,
        "GET",
        &format!("{path}/stats"),
        &principal(tenant),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stats}");
    let (status, _, record) = send(owner, "GET", &path, &principal(tenant), None).await;
    assert_eq!(status, StatusCode::OK, "{record}");
    (stats, record)
}

#[tokio::test]
async fn another_tenants_graph_is_not_found_on_every_node_for_every_route() {
    let (plane, nodes) = gateway_cluster("tenant-scope").await;
    let [n1, n2, _] = &nodes;
    // Each tenant's graph lives on its own node; n3 owns neither.
    let graphs = [
        ("acme", create_for(&plane, n1, "acme").await, 0),
        ("globex", create_for(&plane, n2, "globex").await, 1),
    ];

    for route in routes() {
        let what = format!("{} {}", route.method, route.suffix);
        for (tenant, id, owner) in &graphs {
            // Positive control: the graph's own tenant reaches the
            // ownership check.
            if route.method != "DELETE" {
                for (index, node) in nodes.iter().enumerate() {
                    let (status, _, body) = request(node, &route, tenant, id).await;
                    assert_ne!(status, StatusCode::NOT_FOUND, "{what} {body}");
                    let hinted = status == StatusCode::MISDIRECTED_REQUEST;
                    let expected = route.served == Served::ByOwner && index != *owner;
                    assert_eq!(hinted, expected, "{what} on n{}: {body}", index + 1);
                }
            }

            // The other tenant: the answer for a graph that does not
            // exist, on the owner and on every other node.
            let stranger = graphs.iter().find(|(t, _, _)| t != tenant).unwrap().0;
            let before = seen(&nodes[*owner], tenant, id).await;
            for (index, node) in nodes.iter().enumerate() {
                let on = format!("{what} on n{} (owner n{})", index + 1, owner + 1);
                let (status, headers, body) = request(node, &route, stranger, id).await;
                assert_eq!(status, StatusCode::NOT_FOUND, "{on}: {body}");
                assert_eq!(body["code"], "graph_not_found", "{on}: {body}");
                assert!(body.get("owner").is_none(), "{on}: {body}");
                assert!(!headers.contains_key("retry-after"), "{on}");
                let (status, _, unknown) = request(node, &route, stranger, UNKNOWN).await;
                assert_eq!(status, StatusCode::NOT_FOUND, "{on}: {unknown}");
                let masked = body.to_string().replace(id.as_str(), UNKNOWN);
                assert_eq!(masked, unknown.to_string(), "{on}");
            }
            assert_eq!(seen(&nodes[*owner], tenant, id).await, before, "{what}");
        }
    }

    // The other tenant's `DELETE` deleted neither graph.
    for (tenant, id, owner) in &graphs {
        let (_, record) = seen(&nodes[*owner], tenant, id).await;
        assert_eq!(record["id"], id.as_str(), "{record}");
    }
}
