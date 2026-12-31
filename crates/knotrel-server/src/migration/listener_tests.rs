//! The internal listener and the HTTP transport, between two cluster nodes
//! of one process on the in-memory control plane, over a local socket.

use std::sync::Arc;

use knotrel_cluster::{ControlPlane, MemoryControlPlane, TransferToken};
use knotrel_storage::transfer::{CopyState, read_copy_mark};
use serde_json::json;

use super::*;
use crate::migration::peer::HttpPeer;
use crate::migration::test_support::*;
use crate::migration::transfer::{CopyDriver, PeerError, TransferPeer, copy_dir};
use crate::{Lifecycle, ServerConfig};

#[tokio::test]
async fn a_durable_graph_is_copied_over_the_internal_listener() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    for source in 0..3 {
        link(&n0, &id, source * 10).await;
    }
    let request = migration(&n1, &id).await;
    let origin = serve_locally(n0.internal.clone()).await;
    let peer = Arc::new(HttpPeer::plain_for_test(&format!("{origin}/"), request.clone()).unwrap());
    assert!(!format!("{peer:?}").contains(&request.token));

    let data = TempDir::new("copy");
    let mut copy = CopyDriver::create(
        copy_dir(&data.0, &id),
        &id,
        "move-1",
        Arc::clone(&peer) as Arc<dyn TransferPeer>,
    )
    .await
    .unwrap();
    // The graph had no checkpoint: opening takes one at its position.
    let caught_up = copy.catch_up().await.unwrap();
    assert_eq!(caught_up, CommitPosition::new(3));
    // Writes continue on the source; the copy reaches the final position.
    link(&n0, &id, 100).await;
    link(&n0, &id, 200).await;
    let report = copy.finish(CommitPosition::new(5)).await.unwrap();
    assert_eq!(report.checkpoint_position, CommitPosition::new(3));
    assert_eq!(report.records, 2);
    drop(copy);
    let mark = read_copy_mark(copy_dir(&data.0, &id)).unwrap().unwrap();
    assert!(matches!(mark.state, CopyState::Published { .. }));
    // The transfer's checkpoint is served again on request, and opening
    // again pins the checkpoint the graph now has.
    assert!(!peer.checkpoint().await.unwrap().is_empty());
    assert_eq!(peer.open().await.unwrap(), CommitPosition::new(3));

    // Another token is refused, by the control plane and by the export.
    let mut forged = request.clone();
    forged.token = TransferToken::generate().unwrap().expose_hex();
    let forged_peer = HttpPeer::plain_for_test(&origin, forged).unwrap();
    assert!(matches!(forged_peer.open().await, Err(PeerError::Refused)));
    assert!(matches!(
        forged_peer.checkpoint().await,
        Err(PeerError::Refused)
    ));
    // A position the export no longer holds is a gap.
    assert!(matches!(
        peer.records(CommitPosition::new(0), None, 1).await,
        Err(PeerError::Gap)
    ));
}

#[tokio::test]
async fn requests_must_present_the_migration() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let durable = create(&n0, json!({"mode": "durable"})).await;
    let request = migration(&n1, &durable).await;
    let headers = presented_headers(&request);
    let open_path = format!("/internal/v1/transfers/{durable}");

    // Each header is required.
    for missing in 0..3 {
        let partial: Vec<_> = headers
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != missing)
            .map(|(_, header)| header.clone())
            .collect();
        let (status, body) = internal(&n0.internal, "POST", &open_path, &partial).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"]["code"], "invalid_transfer_request");
    }
    let (status, _) = internal(
        &n0.internal,
        "POST",
        "/internal/v1/transfers/default",
        &headers,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    // Records need a position.
    let (status, body) = internal(
        &n0.internal,
        "GET",
        &format!("{open_path}/records"),
        &headers,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_transfer_request");

    // The destination does not serve the graph.
    let (status, body) = internal(&n1.internal, "POST", &open_path, &headers).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], "graph_not_served");

    // Only a durable graph's log is transferred.
    let memory = create(&n0, json!({})).await;
    let memory_request = migration(&n1, &memory).await;
    let (status, body) = internal(
        &n0.internal,
        "POST",
        &format!("/internal/v1/transfers/{memory}"),
        &presented_headers(&memory_request),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], "graph_not_durable");

    // The control plane cannot check the request.
    n0.client.set_reachable(false);
    let (status, body) = internal(&n0.internal, "POST", &open_path, &headers).await;
    n0.client.set_reachable(true);
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["code"], "transfer_unavailable");

    // Opened, then served.
    let (status, body) = internal(&n0.internal, "POST", &open_path, &headers).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["checkpoint_position"], "0");
    let (status, _) = internal(
        &n0.internal,
        "GET",
        &format!("{open_path}/records?after=0&up_to=0"),
        &headers,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    drop(n0.service);
}

#[tokio::test]
async fn a_server_without_cluster_mode_has_no_transfers() {
    let config = ServerConfig::default();
    let service = Service::with_config(
        crate::empty_graph(&config),
        config.max_pending_jobs(),
        Lifecycle::ready(),
        &config,
    );
    // Nothing starts without cluster mode.
    start(&service, Arc::default(), &config);
    let headers = [
        (EPOCH_HEADER, "1".to_owned()),
        (DESTINATION_HEADER, "n1".to_owned()),
        (TOKEN_HEADER, "00".to_owned()),
    ];
    let (status, body) = internal(
        &router(service, Arc::default(), None, None, false),
        "POST",
        "/internal/v1/transfers/g_1",
        &headers,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

#[tokio::test]
async fn the_listener_binds_its_address_or_retries() {
    let plane = MemoryControlPlane::new();
    // Taken by another socket: the bind fails and is retried.
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap().to_string();
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let free_address = free.local_addr().unwrap().to_string();
    drop(free);
    for (listen, open) in [(address.as_str(), false), (free_address.as_str(), true)] {
        let dir = TempDir::new("bind");
        let (config, _client) = config(&plane, "n0", listen, true, &dir);
        let service = Service::with_config(
            crate::empty_graph(&config),
            config.max_pending_jobs(),
            Lifecycle::ready(),
            &config,
        );
        start(&service, Arc::default(), &config);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let cluster = service.cluster().unwrap();
        assert_eq!(cluster.is_listening_internally(), open);
        let closed = cluster
            .readiness_causes()
            .contains(&crate::cluster::readiness::Cause::InternalListener);
        assert_eq!(closed, !open);
    }
    // The free address now answers on the internal routes only.
    let peer = HttpPeer::plain_for_test(
        &format!("http://{free_address}"),
        TransferRequest {
            graph: GraphId::new("g_1").unwrap(),
            epoch: Epoch::new(1),
            destination: ClusterNodeId::new("n1").unwrap(),
            token: "00".into(),
        },
    )
    .unwrap();
    assert!(matches!(peer.open().await, Err(PeerError::Refused)));
    drop(taken);
}

#[tokio::test]
async fn the_transport_reports_what_went_wrong() {
    let request = TransferRequest {
        graph: GraphId::new("g_1").unwrap(),
        epoch: Epoch::new(1),
        destination: ClusterNodeId::new("n1").unwrap(),
        token: "00".into(),
    };
    for url in [
        "https://n0.internal:7000",
        "http://",
        "http://n0/path",
        "n0:7000",
    ] {
        assert!(
            matches!(
                HttpPeer::plain_for_test(url, request.clone()),
                Err(PeerError::Unavailable(_))
            ),
            "{url}"
        );
    }

    // Nothing listens.
    let (_held, closed) = refused();
    let peer = HttpPeer::plain_for_test(&closed, request.clone()).unwrap();
    assert!(matches!(peer.open().await, Err(PeerError::Unavailable(_))));
    // A token that cannot be a header value, and a source that hangs up.
    let mut garbled = request.clone();
    garbled.token = "bad\ntoken".into();
    let hang_up = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", hang_up.local_addr().unwrap());
    tokio::spawn(async move {
        for _ in 0..2 {
            drop(hang_up.accept().await);
        }
    });
    let peer = HttpPeer::plain_for_test(&origin, garbled).unwrap();
    assert!(matches!(peer.open().await, Err(PeerError::Unavailable(_))));
    let peer = HttpPeer::plain_for_test(&origin, request.clone()).unwrap();
    assert!(matches!(peer.open().await, Err(PeerError::Unavailable(_))));
    // A graph identifier is one path segment, percent-encoded.
    let mut spaced = request.clone();
    spaced.graph = GraphId::new("a b/c").unwrap();
    let echo = Router::new().route(
        OPEN_ROUTE,
        post(|Path(graph_id): Path<String>| async move {
            axum::Json(json!({"checkpoint_position": graph_id.len().to_string()}))
        }),
    );
    let origin = serve_locally(echo).await;
    let peer = HttpPeer::plain_for_test(&origin, spaced).unwrap();
    assert_eq!(peer.open().await.unwrap(), CommitPosition::new(5));

    // Something answers, but not as a source does.
    let odd = Router::new()
        .route(OPEN_ROUTE, post(|| async { "not json" }))
        .route(
            CHECKPOINT_ROUTE,
            get(|| async { Refusal::new(StatusCode::CONFLICT, "no_checkpoint", "later") }),
        )
        .route(
            RECORDS_ROUTE,
            get(|| async { (StatusCode::IM_A_TEAPOT, "?") }),
        );
    let origin = serve_locally(odd).await;
    let peer = HttpPeer::plain_for_test(&origin, request.clone()).unwrap();
    assert!(matches!(peer.open().await, Err(PeerError::Unavailable(_))));
    assert!(matches!(
        peer.checkpoint().await,
        Err(PeerError::NoCheckpoint)
    ));
    assert!(matches!(
        peer.records(CommitPosition::new(0), Some(CommitPosition::new(1)), 1)
            .await,
        Err(PeerError::Unavailable(_))
    ));

    // A source that never answers.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", silent.local_addr().unwrap());
    let peer = HttpPeer::plain_for_test(&origin, request)
        .unwrap()
        .with_timeout(Duration::from_millis(50));
    assert!(matches!(
        peer.open().await,
        Err(PeerError::Unavailable(reason)) if reason.contains("within 50 ms")
    ));
    drop(silent);
}

#[test]
fn every_export_error_has_a_status() {
    for (error, status) in [
        (ExportError::Refused, StatusCode::FORBIDDEN),
        (ExportError::NoCheckpoint, StatusCode::CONFLICT),
        (
            ExportError::Gap {
                requested: CommitPosition::new(1),
                available: CommitPosition::new(2),
            },
            StatusCode::CONFLICT,
        ),
        (ExportError::Stopped, StatusCode::SERVICE_UNAVAILABLE),
    ] {
        assert_eq!(Refusal::from(error).into_response().status(), status);
    }
}

#[test]
fn the_listener_needs_a_tokio_runtime() {
    let plane = MemoryControlPlane::new();
    let dir = TempDir::new("no-runtime");
    let (config, _client) = config(&plane, "n0", "127.0.0.1:0", true, &dir);
    let service = Service::with_config(
        crate::empty_graph(&config),
        config.max_pending_jobs(),
        Lifecycle::ready(),
        &config,
    );
    // Outside a Tokio runtime nothing is spawned.
    start(&service, Arc::default(), &config);
}

#[tokio::test]
async fn a_cutover_stops_writes_records_the_position_and_hands_over() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    link(&n0, &id, 10).await;
    let (mut dest, request) = begin(&n1, &id).await;
    let origin = serve_locally(n0.internal.clone()).await;
    let peer = HttpPeer::plain_for_test(&origin, request.clone()).unwrap();
    assert_eq!(peer.open().await.unwrap(), CommitPosition::new(2));
    assert_eq!(peer.cutover().await.unwrap(), CommitPosition::new(2));

    // Writes are refused with graph_moving; reads are served.
    let (status, retry_after, body) = try_link(&n0, &id, 20).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "graph_moving");
    assert!(retry_after.is_some());
    let query = json!({"op": "connected", "source": "0", "target": "1"});
    let (status, body) = post_json(&n0.app, &format!("/v1/graphs/{id}/operations"), query).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // Asking again answers the same position.
    assert_eq!(peer.cutover().await.unwrap(), CommitPosition::new(2));

    // The destination commits; the source stops serving and releases.
    let position = knotrel_cluster::CutoverPosition(2);
    assert_eq!(
        dest.observe(&n1.client).await.unwrap(),
        knotrel_cluster::DestinationStatus::Cutover { position }
    );
    assert_eq!(
        dest.commit(&n1.client, position).await.unwrap(),
        knotrel_cluster::DestinationStatus::Committed
    );
    let graph = request.graph.clone();
    eventually(async || n1.client.claim_of(graph.clone()).await.unwrap().is_none()).await;
    let (status, _, body) = try_link(&n0, &id, 30).await;
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{body}");
    assert!(matches!(peer.checkpoint().await, Err(PeerError::Refused)));
    assert!(matches!(peer.cutover().await, Err(PeerError::Refused)));
}

#[tokio::test]
async fn an_aborted_cutover_resumes_writes() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    let (mut dest, request) = begin(&n1, &id).await;
    let origin = serve_locally(n0.internal.clone()).await;
    let peer = HttpPeer::plain_for_test(&origin, request).unwrap();
    peer.open().await.unwrap();
    assert_eq!(peer.cutover().await.unwrap(), CommitPosition::new(1));
    assert_eq!(
        dest.abort(&n1.client).await.unwrap(),
        knotrel_cluster::DestinationStatus::Aborted
    );
    eventually(async || try_link(&n0, &id, 10).await.0 == StatusCode::OK).await;
    assert!(matches!(peer.checkpoint().await, Err(PeerError::Refused)));
}

#[tokio::test]
async fn a_cutover_waits_for_admitted_writes_within_its_bound() {
    let plane = MemoryControlPlane::new();
    let n0 = node_with(&plane, "n0", |settings| {
        settings
            .with_cutover_timeout(Duration::from_millis(300))
            .unwrap()
    })
    .await;
    let n1 = node(&plane, "n1").await;
    let origin = serve_locally(n0.internal.clone()).await;
    let cluster = n0.service.cluster().unwrap();

    // A write admitted before the cutover ends first.
    let id = create(&n0, json!({"mode": "durable"})).await;
    let (_dest, request) = begin(&n1, &id).await;
    let ticket = cluster.gates().admit(&id, cluster.now()).unwrap();
    let task = {
        let origin = origin.clone();
        tokio::spawn(async move {
            HttpPeer::plain_for_test(&origin, request)
                .unwrap()
                .cutover()
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!task.is_finished());
    drop(ticket);
    assert_eq!(task.await.unwrap().unwrap(), CommitPosition::new(0));

    // One that outlasts the bound aborts the move, and writes resume.
    let other = create(&n0, json!({"mode": "durable"})).await;
    let (mut dest, request) = begin(&n1, &other).await;
    let ticket = cluster.gates().admit(&other, cluster.now()).unwrap();
    let peer = HttpPeer::plain_for_test(&origin, request).unwrap();
    assert!(matches!(peer.cutover().await, Err(PeerError::Refused)));
    drop(ticket);
    assert_eq!(
        dest.observe(&n1.client).await.unwrap(),
        knotrel_cluster::DestinationStatus::Aborted
    );
    assert_eq!(try_link(&n0, &other, 0).await.0, StatusCode::OK);
}

#[tokio::test]
async fn an_export_closes_once_its_move_ends() {
    let plane = MemoryControlPlane::new();
    // A short safety net: a broken watch is opened again after it.
    let build = Build {
        check_every: Some(Duration::from_millis(100)),
        ..Build::default()
    };
    let n0 = node_built(&plane, "n0", build).await;
    let n1 = node(&plane, "n1").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let (mut dest, request) = begin(&n1, &id).await;
    let origin = serve_locally(n0.internal.clone()).await;
    let peer = HttpPeer::plain_for_test(&origin, request.clone()).unwrap();
    // An export closed otherwise is no longer checked.
    peer.open().await.unwrap();
    assert!(n0.exports.close(&request.graph));
    // An open move keeps its export when another graph's move ends, and
    // even while the control plane is unreachable and the watch cannot be
    // opened again.
    peer.open().await.unwrap();
    let other = create(&n0, json!({"mode": "durable"})).await;
    let (mut other_move, _) = begin(&n1, &other).await;
    other_move.abort(&n1.client).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(n0.exports.is_open(&request));
    n0.client.set_reachable(false);
    tokio::time::sleep(Duration::from_millis(350)).await;
    n0.client.set_reachable(true);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(!peer.checkpoint().await.unwrap().is_empty());
    // A move aborted while the watch is broken: the safety net closes the
    // export once the control plane answers again.
    n0.client.set_reachable(false);
    tokio::time::sleep(Duration::from_millis(50)).await;
    dest.abort(&n1.client).await.unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(n0.exports.is_open(&request));
    n0.client.set_reachable(true);
    eventually(async || !n0.exports.is_open(&request)).await;
    assert!(matches!(peer.checkpoint().await, Err(PeerError::Refused)));
    n0.exports.close(&request.graph);
}

#[tokio::test]
async fn on_layout_1_the_source_writes_no_step_for_its_destination() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let (_mv, request) = begin(&n1, &id).await;
    let mut headers = presented_headers(&request).to_vec();
    headers.push((REVISION_HEADER, "1".to_owned()));
    let before = n1.client.migration(request.graph.clone()).await.unwrap();
    for step in ["begin", "commit", "abort", "clear"] {
        let path = format!("/internal/v1/transfers/{id}/{step}");
        let (status, body) = internal(&n0.internal, "POST", &path, &headers).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{step}: {body}");
        assert_eq!(body["error"]["code"], "transfer_refused", "{step}: {body}");
    }
    let after = n1.client.migration(request.graph.clone()).await.unwrap();
    assert_eq!(after, before);
}

#[tokio::test]
async fn the_refusals_of_a_step_decode_as_the_destination_reads_them() {
    use axum::body::to_bytes;
    use knotrel_cluster::Conflict;

    let refusals = [
        (
            Refusal::conflict(&Conflict::MigrationCommitted),
            Err(ControlPlaneError::Conflict(Conflict::MigrationCommitted)),
        ),
        (
            step_error(ControlPlaneError::OutcomeUnknown("lost".to_owned())),
            Err(ControlPlaneError::OutcomeUnknown(
                "the outcome of the step is unknown: lost".to_owned(),
            )),
        ),
        (
            ExportError::Refused.into(),
            Err(ControlPlaneError::Conflict(Conflict::TransferRefused)),
        ),
    ];
    for (refusal, expected) in refusals {
        let response = refusal.into_response();
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(super::super::via_source::answer(status, &body), expected);
    }
    assert_eq!(
        super::super::via_source::CONFLICT_CODE,
        "migration_conflict"
    );
    assert_eq!(
        super::super::via_source::UNKNOWN_CODE,
        "migration_outcome_unknown"
    );
}

/// A source node n0 with a durable `bounded` graph at position 3 that does
/// not fit under its high watermark next to the node's other graphs: an
/// eviction unloads it whenever nothing pins it.
async fn crowded(plane: &MemoryControlPlane) -> (Node, String) {
    const BUDGET: u64 = 4 << 20;
    let build = Build {
        server: Some(Box::new(|config: ServerConfig| {
            config
                .with_memory_budget(BUDGET)
                .and_then(|config| config.with_tenant_memory_budget(16 * BUDGET))
                .and_then(|config| config.with_tenant_quotas(256, 64, 4))
                .and_then(|config| config.with_residency_cooldown(Duration::ZERO))
                .unwrap()
        })),
        ..Build::default()
    };
    let n0 = node_built(plane, "n0", build).await;
    let id = create(&n0, json!({"mode": "durable", "residency": "bounded"})).await;
    for source in 0..3 {
        link(&n0, &id, source * 10).await;
    }
    let mut others = 0;
    while !n0.service.runtime().eviction_needed() && resident(&n0, &id) {
        create(&n0, json!({})).await;
        others += 1;
        assert!(others < 200, "the high watermark was never crossed");
    }
    (n0, id)
}

/// Whether the state of graph `id` is in memory on `node`.
fn resident(node: &Node, id: &str) -> bool {
    let tenant = knotrel_runtime::TenantId::local_default();
    let id = crate::graphs::graph_id(id).unwrap();
    let handle = node.service.runtime().get(&tenant, &id).unwrap();
    handle.residency_state() == knotrel_runtime::ResidencyState::Resident
}

/// Evicts on `node` what can be evicted; whether graph `id` stayed in
/// memory although the budget asks for its eviction.
async fn survives_eviction(node: &Node, id: &str) -> bool {
    let runtime = node.service.runtime().clone();
    tokio::task::spawn_blocking(move || runtime.evict_to_low_watermark())
        .await
        .unwrap();
    let survived = resident(node, id);
    assert!(!survived || node.service.runtime().eviction_needed());
    survived
}

#[tokio::test]
async fn a_bounded_graph_stays_resident_while_it_is_copied_and_cut_over() {
    let plane = MemoryControlPlane::new();
    let (n0, id) = crowded(&plane).await;
    let n1 = node(&plane, "n1").await;
    // Without a move the graph is evicted.
    eventually(async || !survives_eviction(&n0, &id).await).await;

    // Opening the copy loads it, and the open copy keeps it: its log stays
    // open, so an evicted graph could not be loaded again meanwhile.
    let request = migration(&n1, &id).await;
    let origin = serve_locally(n0.internal.clone()).await;
    let peer = Arc::new(HttpPeer::plain_for_test(&origin, request.clone()).unwrap());
    assert_eq!(peer.open().await.unwrap(), CommitPosition::new(3));
    assert!(survives_eviction(&n0, &id).await);
    link(&n0, &id, 100).await;

    // The cutover waits for an admitted write.
    let gates = n0.cluster().gates();
    let ticket = gates.admit(&id, n0.cluster().now()).unwrap();
    let cutover = {
        let peer = Arc::clone(&peer);
        tokio::spawn(async move { peer.cutover().await })
    };
    while gates.admit(&id, n0.cluster().now()).is_ok() {
        tokio::task::yield_now().await;
    }
    assert!(survives_eviction(&n0, &id).await);
    drop(ticket);
    assert_eq!(cutover.await.unwrap().unwrap(), CommitPosition::new(4));
}

#[tokio::test]
async fn a_cutover_loads_an_evicted_graph() {
    let plane = MemoryControlPlane::new();
    let (n0, id) = crowded(&plane).await;
    let n1 = node(&plane, "n1").await;
    let request = migration(&n1, &id).await;
    let origin = serve_locally(n0.internal.clone()).await;
    let peer = HttpPeer::plain_for_test(&origin, request.clone()).unwrap();
    peer.open().await.unwrap();
    // The copy no longer keeps the graph, so it is evicted.
    n0.exports.close(&request.graph);
    eventually(async || !survives_eviction(&n0, &id).await).await;
    assert_eq!(peer.cutover().await.unwrap(), CommitPosition::new(3));
    // Until the move ends, its cutover keeps the graph.
    assert!(survives_eviction(&n0, &id).await);
}

#[tokio::test]
async fn an_evicted_graph_that_cannot_be_loaded_is_retried() {
    let plane = MemoryControlPlane::new();
    let (n0, id) = crowded(&plane).await;
    let n1 = node(&plane, "n1").await;
    eventually(async || !survives_eviction(&n0, &id).await).await;
    let graphs = crate::graphs::Graphs::new(&n0.config);
    let layout = graphs.data_dir.unwrap().catalog().layout().clone();
    let log = layout.graph(&crate::graphs::graph_id(&id).unwrap()).wal;
    let aside = log.with_extension("aside");
    std::fs::rename(&log, &aside).unwrap();

    let headers = presented_headers(&migration(&n1, &id).await);
    let path = format!("/internal/v1/transfers/{id}");
    let (status, body) = internal(&n0.internal, "POST", &path, &headers).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["code"], "transfer_unavailable");

    let _ = std::fs::remove_dir_all(&log);
    std::fs::rename(&aside, &log).unwrap();
    let (status, body) = internal(&n0.internal, "POST", &path, &headers).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// The status and code of `refusal`, as answered.
fn answered(refusal: Refusal) -> (StatusCode, &'static str, Option<&'static str>) {
    (
        refusal.status,
        refusal.code,
        refusal.conflict.as_ref().map(|(name, _)| *name),
    )
}

/// A `begin` is recorded before its write, with the check under one lock
/// (ADR 0052): a concurrent repeat while the write is in flight answers an
/// unknown outcome; a write that returned, failed with an unknown outcome
/// or was dropped with its handler refuses a repeat with
/// `migration_aborted`; a write that definitely wrote nothing, or a handler
/// dropped before the write, lets the same begin try again.
#[test]
fn a_begin_is_recorded_before_its_write_and_a_dropped_one_counts_as_written() {
    let begun = Arc::new(parking_lot::Mutex::new(Begun::default()));
    let graph = GraphId::new("g").unwrap();
    let at = Revision::new(7);
    let token = [1; 32];
    let in_flight = (
        StatusCode::SERVICE_UNAVAILABLE,
        "migration_outcome_unknown",
        None,
    );
    let ended = (
        StatusCode::CONFLICT,
        "migration_conflict",
        Some("migration_aborted"),
    );

    // A concurrent repeat while the first is in flight.
    let mut first = BeginClaim::take(&begun, &graph, at, token).unwrap();
    first.writing();
    let repeat = BeginClaim::take(&begun, &graph, at, token).map(|_| ());
    assert_eq!(repeat.map_err(answered), Err(in_flight));

    // Dropped during the write (the connection closed): counts as written.
    drop(first);
    let replay = BeginClaim::take(&begun, &graph, at, token).map(|_| ());
    assert_eq!(replay.map_err(answered), Err(ended));

    // Another token of the same request, then of a later request.
    let other = BeginClaim::take(&begun, &graph, at, [2; 32]).unwrap();
    other.done();
    let replay = BeginClaim::take(&begun, &graph, at, [2; 32]).map(|_| ());
    assert_eq!(replay.map_err(answered), Err(ended));
    let later = BeginClaim::take(&begun, &graph, Revision::new(9), token).unwrap();

    // Nothing written, or dropped before the write: tried again.
    later.nothing_written();
    let again = BeginClaim::take(&begun, &graph, Revision::new(9), token).unwrap();
    drop(again);
    let again = BeginClaim::take(&begun, &graph, Revision::new(9), token).unwrap();
    again.done();
    let replay = BeginClaim::take(&begun, &graph, Revision::new(9), token).map(|_| ());
    assert_eq!(replay.map_err(answered), Err(ended));
}

/// Claims of an older request that settle, or are dropped, after a newer
/// request's begin was recorded leave the newer entry in place: request
/// revisions only grow.
#[test]
fn a_late_claim_of_an_older_request_keeps_the_newer_entry() {
    let begun = Arc::new(parking_lot::Mutex::new(Begun::default()));
    let graph = GraphId::new("g").unwrap();
    let (old, new) = (Revision::new(7), Revision::new(9));
    let ended = (
        StatusCode::CONFLICT,
        "migration_conflict",
        Some("migration_aborted"),
    );
    let settled = BeginClaim::take(&begun, &graph, old, [1; 32]).unwrap();
    let mut dropped = BeginClaim::take(&begun, &graph, old, [2; 32]).unwrap();
    dropped.writing();
    let newer = BeginClaim::take(&begun, &graph, new, [3; 32]).unwrap();
    newer.done();
    settled.done();
    drop(dropped);
    let replay = BeginClaim::take(&begun, &graph, new, [3; 32]).map(|_| ());
    assert_eq!(replay.map_err(answered), Err(ended));
}
