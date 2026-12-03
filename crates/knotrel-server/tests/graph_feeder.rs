//! Per-graph feeder routes (`/v1/graphs/{graph_id}/feeder/...`, issue #155
//! G3): a created source-managed graph is fed and synchronized on its own,
//! the body's `graph_id` must name the graph in the path, roles are checked
//! on the tenant before lookup, tenants are isolated, and the default graph
//! (with `/ready`) is unaffected. Functional checks only; no performance
//! claim.

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Request, StatusCode},
};
use knotrel_server::auth::{Authentication, GatewayIdentity};
use knotrel_server::{ServerConfig, ServerMode, router_with_config};
use serde_json::{Value, json};
use tower::ServiceExt;

const NEVER: &str = "g_00000000-0000-4000-8000-000000000000";

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: Value,
}

impl Reply {
    fn code(&self) -> &str {
        self.body["code"].as_str().unwrap_or("")
    }
    fn header(&self, name: &str) -> &str {
        self.headers
            .get(name)
            .map_or("", |value| value.to_str().unwrap())
    }
}

async fn send(
    app: &Router,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> Reply {
    let mut request = Request::builder().method(method).uri(path);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let request = match body {
        Some(body) => request
            .header("content-type", "application/json")
            .body(Body::from(body.to_string())),
        None => request.body(Body::empty()),
    }
    .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    Reply {
        status,
        headers,
        body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    }
}

/// The server instance, from the response metadata of the default graph.
async fn instance_id(app: &Router) -> String {
    let stats = send(app, "GET", "/v1/stats", &who("any", "read"), None).await;
    stats.header("x-knotrel-instance-id").to_owned()
}

async fn create(app: &Router, headers: &[(&str, &str)], body: Value) -> String {
    let created = send(app, "POST", "/v1/graphs", headers, Some(body)).await;
    assert_eq!(created.status, StatusCode::CREATED, "{:?}", created.body);
    created.body["id"].as_str().unwrap().to_owned()
}

/// Identity headers of a principal of `tenant` with `roles`.
fn who<'a>(tenant: &'a str, roles: &'a str) -> Vec<(&'a str, &'a str)> {
    vec![
        ("x-knotrel-auth-subject", "svc"),
        ("x-knotrel-auth-tenant", tenant),
        ("x-knotrel-auth-roles", roles),
    ]
}

/// A feeder of one graph: its base path, the body's `graph_id` and the
/// server instance.
struct Feeder<'a> {
    app: &'a Router,
    base: String,
    graph_id: String,
    instance: String,
    identity: Vec<(&'a str, &'a str)>,
}

impl Feeder<'_> {
    async fn post(&self, route: &str, body: Value) -> Reply {
        let mut headers = self.identity.clone();
        headers.push(("x-knotrel-instance-id", self.instance.as_str()));
        send(
            self.app,
            "POST",
            &format!("{}/feeder/{route}", self.base),
            &headers,
            Some(body),
        )
        .await
    }

    async fn session(&self) -> Reply {
        self.post(
            "session",
            json!({"instance_id": self.instance, "feeder_session_id": "feeder-1",
                   "feeder_epoch": 1, "lease_duration_ms": 30_000}),
        )
        .await
    }

    async fn heartbeat(&self) -> Reply {
        self.post(
            "heartbeat",
            json!({"instance_id": self.instance, "feeder_session_id": "feeder-1",
                   "feeder_epoch": 1}),
        )
        .await
    }

    async fn import(&self) -> Reply {
        self.post(
            "import",
            json!({"instance_id": self.instance, "graph_id": self.graph_id,
                   "mode": "create_only", "feeder_session_id": "feeder-1", "feeder_epoch": 1,
                   "source_id": "source-1", "source_epoch": "epoch-1",
                   "source_position": "pos-10", "nodes": ["1", "2", "3"],
                   "edges": [{"source": "1", "target": "2"}]}),
        )
        .await
    }

    async fn events(&self) -> Reply {
        self.post(
            "events",
            json!({"instance_id": self.instance, "graph_id": self.graph_id, "generation": 1,
                   "feeder_session_id": "feeder-1", "feeder_epoch": 1,
                   "source_id": "source-1", "source_epoch": "epoch-1",
                   "events": [{"event_id": "e-1", "delivery_sequence": 1,
                               "prev_delivery_sequence": 0, "source_position": "pos-11",
                               "prev_source_position": "pos-10", "op": "link",
                               "source": "2", "target": "3"}]}),
        )
        .await
    }

    async fn barrier(&self) -> Reply {
        self.post(
            "barrier",
            json!({"instance_id": self.instance, "graph_id": self.graph_id, "generation": 1,
                   "feeder_session_id": "feeder-1", "feeder_epoch": 1,
                   "barrier_delivery_sequence": 1, "barrier_source_position": "pos-11"}),
        )
        .await
    }

    async fn gap(&self) -> Reply {
        self.post(
            "gap",
            json!({"instance_id": self.instance, "graph_id": self.graph_id, "generation": 1,
                   "feeder_session_id": "feeder-1", "feeder_epoch": 1,
                   "failed_delivery_sequence": 2, "reason": "unrecoverable gap"}),
        )
        .await
    }
}

#[tokio::test]
async fn a_created_graph_is_fed_and_synchronized_on_its_own() {
    let app = router_with_config(ServerConfig::default().with_mode(ServerMode::SourceManaged));
    let id = create(&app, &[], json!({"mode": "source_managed"})).await;
    let other = create(&app, &[], json!({"mode": "source_managed"})).await;
    let feeder = Feeder {
        app: &app,
        base: format!("/v1/graphs/{id}"),
        graph_id: id.clone(),
        instance: instance_id(&app).await,
        identity: Vec::new(),
    };

    let session = feeder.session().await;
    assert_eq!(session.status, StatusCode::OK, "{:?}", session.body);
    let heartbeat = feeder.heartbeat().await;
    assert_eq!(heartbeat.status, StatusCode::OK, "{:?}", heartbeat.body);
    let import = feeder.import().await;
    assert_eq!(import.status, StatusCode::CREATED, "{:?}", import.body);
    assert_eq!(import.header("x-knotrel-graph-id"), id);
    let events = feeder.events().await;
    assert_eq!(events.status, StatusCode::OK, "{:?}", events.body);
    assert_eq!(events.header("x-knotrel-graph-id"), id);
    let barrier = feeder.barrier().await;
    assert_eq!(barrier.status, StatusCode::OK, "{:?}", barrier.body);
    assert_eq!(barrier.body["result"], "synchronized");
    assert_eq!(barrier.body["graph_id"], id.as_str());
    assert_eq!(barrier.header("x-knotrel-graph-id"), id);
    assert_eq!(barrier.header("x-knotrel-sync-status"), "ready");

    // The graph serves its topology.
    let stats = send(&app, "GET", &format!("/v1/graphs/{id}/stats"), &[], None).await;
    assert_eq!(stats.body["sync_status"], "ready", "{:?}", stats.body);
    assert_eq!(stats.body["node_count"], 3);
    assert_eq!(stats.body["edge_count"], 2);
    let connected = send(
        &app,
        "POST",
        &format!("/v1/graphs/{id}/operations"),
        &[],
        Some(json!({"op": "connected", "source": "1", "target": "3"})),
    )
    .await;
    assert_eq!(connected.status, StatusCode::OK, "{:?}", connected.body);
    assert_eq!(connected.body["connected"], true);

    // The other created graph and the default graph are untouched, and
    // `/ready` keeps describing the default graph.
    let untouched = send(&app, "GET", &format!("/v1/graphs/{other}/stats"), &[], None).await;
    assert_eq!(untouched.body["sync_status"], "uninitialized");
    let default = send(&app, "GET", "/v1/stats", &[], None).await;
    assert_eq!(default.body["sync_status"], "uninitialized");
    assert_eq!(default.body["node_count"], 0);
    let ready = send(&app, "GET", "/ready", &[], None).await;
    assert_eq!(ready.status, StatusCode::SERVICE_UNAVAILABLE);

    // A gap desynchronizes this graph only.
    let gap = feeder.gap().await;
    assert_eq!(gap.status, StatusCode::OK, "{:?}", gap.body);
    let stats = send(&app, "GET", &format!("/v1/graphs/{id}/stats"), &[], None).await;
    assert_eq!(stats.body["sync_status"], "desynchronized");
    let default = send(&app, "GET", "/v1/stats", &[], None).await;
    assert_eq!(default.body["sync_status"], "uninitialized");
}

#[tokio::test]
async fn the_body_graph_id_must_name_the_graph_in_the_path() {
    let app = router_with_config(ServerConfig::default().with_mode(ServerMode::SourceManaged));
    let id = create(&app, &[], json!({"mode": "source_managed"})).await;
    let instance = instance_id(&app).await;
    for graph_id in ["default", NEVER] {
        let feeder = Feeder {
            app: &app,
            base: format!("/v1/graphs/{id}"),
            graph_id: graph_id.to_owned(),
            instance: instance.clone(),
            identity: Vec::new(),
        };
        assert_eq!(feeder.session().await.status, StatusCode::OK);
        for reply in [
            feeder.import().await,
            feeder.events().await,
            feeder.barrier().await,
            feeder.gap().await,
        ] {
            assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{:?}", reply.body);
            assert_eq!(reply.code(), "invalid_graph_id");
        }
    }
    // The default graph's routes keep their contract: only `default`.
    let feeder = Feeder {
        app: &app,
        base: "/v1".to_owned(),
        graph_id: id.clone(),
        instance,
        identity: Vec::new(),
    };
    assert_eq!(feeder.session().await.status, StatusCode::OK);
    let events = feeder.events().await;
    assert_eq!(events.status, StatusCode::BAD_REQUEST);
    assert_eq!(events.code(), "invalid_graph_id");
}

#[tokio::test]
async fn feeder_routes_follow_the_graphs_mode_and_unknown_graphs_are_not_found() {
    // A standalone graph refuses feeder requests on a source-managed server.
    let app = router_with_config(ServerConfig::default().with_mode(ServerMode::SourceManaged));
    let standalone = create(&app, &[], json!({"mode": "standalone"})).await;
    let instance = instance_id(&app).await;
    let feeder = Feeder {
        app: &app,
        base: format!("/v1/graphs/{standalone}"),
        graph_id: standalone.clone(),
        instance: instance.clone(),
        identity: Vec::new(),
    };
    let session = feeder.session().await;
    assert_eq!(session.status, StatusCode::CONFLICT);
    assert_eq!(session.code(), "mode_conflict");
    let import = feeder.import().await;
    assert_eq!(import.status, StatusCode::CONFLICT);
    assert_eq!(import.code(), "mode_conflict");

    // A source-managed graph accepts them on a standalone server.
    let server = router_with_config(ServerConfig::default());
    let managed = create(&server, &[], json!({"mode": "source_managed"})).await;
    let feeder = Feeder {
        app: &server,
        base: format!("/v1/graphs/{managed}"),
        graph_id: managed.clone(),
        instance: instance_id(&server).await,
        identity: Vec::new(),
    };
    assert_eq!(feeder.session().await.status, StatusCode::OK);
    assert_eq!(feeder.import().await.status, StatusCode::CREATED);

    // Unknown, malformed and `default` identifiers are not found.
    for id in [NEVER, "nope", "default"] {
        let feeder = Feeder {
            app: &app,
            base: format!("/v1/graphs/{id}"),
            graph_id: id.to_owned(),
            instance: instance.clone(),
            identity: Vec::new(),
        };
        let session = feeder.session().await;
        assert_eq!(session.status, StatusCode::NOT_FOUND, "{id}");
        assert_eq!(session.code(), "graph_not_found");
        let import = feeder.import().await;
        assert_eq!(import.status, StatusCode::NOT_FOUND, "{id}");
    }
}

#[tokio::test]
async fn feeder_roles_and_tenants_are_checked_before_lookup() {
    let app = router_with_config(
        ServerConfig::default()
            .with_mode(ServerMode::SourceManaged)
            .with_authentication(Authentication::gateway_identity(GatewayIdentity::new())),
    );
    let id = create(
        &app,
        &who("acme", "graph-admin"),
        json!({"mode": "source_managed"}),
    )
    .await;
    let instance = instance_id(&app).await;
    let feeder_of = |graph: &str, tenant: &'static str, roles: &'static str| Feeder {
        app: &app,
        base: format!("/v1/graphs/{graph}"),
        graph_id: graph.to_owned(),
        instance: instance.clone(),
        identity: who(tenant, roles),
    };

    // Each route's own role, whether or not the graph exists.
    for graph in [id.as_str(), NEVER] {
        let reader = feeder_of(graph, "acme", "read,mutate,inspect,graph-admin");
        assert_eq!(reader.session().await.status, StatusCode::FORBIDDEN);
        assert_eq!(reader.import().await.status, StatusCode::FORBIDDEN);
        assert_eq!(reader.events().await.status, StatusCode::FORBIDDEN);
        let control = feeder_of(graph, "acme", "feeder-control");
        assert_eq!(control.import().await.status, StatusCode::FORBIDDEN);
        assert_eq!(control.events().await.status, StatusCode::FORBIDDEN);
        let data = feeder_of(graph, "acme", "feeder-data,import");
        assert_eq!(data.session().await.status, StatusCode::FORBIDDEN);
        assert_eq!(data.heartbeat().await.status, StatusCode::FORBIDDEN);
        assert_eq!(data.barrier().await.status, StatusCode::FORBIDDEN);
        assert_eq!(data.gap().await.status, StatusCode::FORBIDDEN);
    }

    // Another tenant's feeder sees the same 404 as for an unknown graph.
    let intruder = feeder_of(&id, "globex", "feeder-control,feeder-data,import");
    let session = intruder.session().await;
    assert_eq!(session.status, StatusCode::NOT_FOUND);
    assert_eq!(session.code(), "graph_not_found");
    assert_eq!(intruder.import().await.status, StatusCode::NOT_FOUND);

    // The owning tenant's feeder synchronizes the graph.
    let owner = feeder_of(&id, "acme", "feeder-control,feeder-data,import");
    assert_eq!(owner.session().await.status, StatusCode::OK);
    assert_eq!(owner.import().await.status, StatusCode::CREATED);
    assert_eq!(owner.events().await.status, StatusCode::OK);
    let barrier = owner.barrier().await;
    assert_eq!(barrier.status, StatusCode::OK, "{:?}", barrier.body);
    assert_eq!(barrier.body["result"], "synchronized");

    // A tenant administrator selects the tenant with `?tenant=`.
    let admin = Feeder {
        base: format!("/v1/graphs/{id}"),
        ..feeder_of(&id, "ops", "feeder-control,tenant-admin")
    };
    let heartbeat = admin
        .post(
            "heartbeat?tenant=acme",
            json!({"instance_id": admin.instance, "feeder_session_id": "feeder-1",
                   "feeder_epoch": 1}),
        )
        .await;
    assert_eq!(heartbeat.status, StatusCode::OK, "{:?}", heartbeat.body);
}
