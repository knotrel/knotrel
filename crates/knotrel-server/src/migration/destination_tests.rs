//! The destination of a move, between cluster nodes of one process on the
//! in-memory control plane, over local sockets.

use std::sync::atomic::{AtomicUsize, Ordering};

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use knotrel_cluster::BoxFuture;
use knotrel_cluster::{
    ClusterNodeId, ControlPlane, CutoverBound, GraphId, MemoryControlPlane, SourceMove,
    SourceStatus,
};
use serde_json::{Value, json};
use tower::ServiceExt;

use super::*;
use crate::migration::test_support::*;
use crate::migration::transfer::PeerError;

/// Sends a keyed link operation: its status and body.
pub(super) async fn keyed_link(
    node: &Node,
    id: &str,
    key: &str,
    source: u64,
) -> (StatusCode, Value) {
    let body =
        json!({"op": "link", "source": source.to_string(), "target": (source + 1).to_string()});
    let request = Request::builder()
        .method("POST")
        .uri(format!("/v1/graphs/{id}/operations"))
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = node.app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// The `X-Knotrel-State-Version` of a keyed link operation's answer.
async fn keyed_link_version(node: &Node, id: &str, key: &str, source: u64) -> String {
    let body =
        json!({"op": "link", "source": source.to_string(), "target": (source + 1).to_string()});
    let request = Request::builder()
        .method("POST")
        .uri(format!("/v1/graphs/{id}/operations"))
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = node.app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    response.headers()["x-knotrel-state-version"]
        .to_str()
        .unwrap()
        .to_owned()
}

pub(super) fn graphs(node: &Node) -> Graphs {
    Graphs::new(&node.config)
}

/// The data directory's root of `node`.
pub(super) fn root(node: &Node) -> std::path::PathBuf {
    node.config
        .persistence()
        .unwrap()
        .catalog()
        .layout()
        .root()
        .to_owned()
}

pub(super) fn graph(id: &str) -> GraphId {
    GraphId::new(id).unwrap()
}

#[tokio::test]
async fn a_durable_graph_moves_here_with_its_cursor_and_keys() {
    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    let (status, body) = keyed_link(&n0, &id, "k1", 10).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let moved = migrate(&n1.service, &graphs(&n1), &id).await.unwrap();
    assert_eq!(moved.epoch, Epoch::new(2));
    assert_eq!(moved.position, CommitPosition::new(2));

    // The new owner serves the graph, its content and its idempotency keys.
    let query = json!({"op": "connected", "source": "10", "target": "11"});
    let (status, body) = post_json(&n1.app, &format!("/v1/graphs/{id}/operations"), query).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = keyed_link(&n1, &id, "k1", 99).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["code"], "idempotency_key_reused");
    link(&n1, &id, 20).await;
    // The source sends clients to it.
    assert_eq!(
        try_link(&n0, &id, 30).await.0,
        StatusCode::MISDIRECTED_REQUEST
    );
    // The record is cleared, the catalog names this node, the copy is gone.
    assert!(n1.client.migration(graph(&id)).await.unwrap().is_none());
    let entry = n1.client.graph(graph(&id)).await.unwrap().unwrap().value;
    assert_eq!(entry.owner, ClusterNodeId::new("n1").unwrap());
    assert_eq!(entry.epoch, Epoch::new(2));
    assert!(!copy_dir(&root(&n1), &id).exists());
    // The source deletes its copy once this node claimed the graph, which
    // it does only once it installed its own. Its whole catalog slot is
    // free again.
    let cluster = n0.service.cluster().unwrap();
    eventually(async || cluster.data_dir().catalog().snapshot().graph(&id).is_none()).await;
    assert!(cluster.copies().is_empty());
    let capacity = cluster.capacity();
    assert_eq!((capacity.graphs, capacity.kept_copies), (0, 0));
}

/// `GET path` on `node`: its status, `X-Knotrel-State-Version` and body.
async fn get(node: &Node, path: &str) -> (StatusCode, Option<String>, Value) {
    let request = Request::builder().uri(path).body(Body::empty()).unwrap();
    let response = node.app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let version = response
        .headers()
        .get("x-knotrel-state-version")
        .map(|value| value.to_str().unwrap().to_owned());
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (status, version, serde_json::from_slice(&bytes).unwrap())
}

/// A node with inspection on.
fn inspecting(listening: bool) -> Build {
    Build {
        server: Some(Box::new(|config: crate::ServerConfig| {
            config.with_inspection(true)
        })),
        listening,
        ..Build::default()
    }
}

#[tokio::test]
async fn a_durable_move_keeps_ids_cursors_and_the_idempotency_window() {
    let plane = MemoryControlPlane::new();
    let n0 = node_built(&plane, "n0", inspecting(true)).await;
    let n1 = node_built(&plane, "n1", inspecting(false)).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    for source in [0, 2, 4] {
        link(&n0, &id, source).await;
    }
    let keyed = keyed_link(&n0, &id, "k1", 10).await;
    assert_eq!(keyed.0, StatusCode::OK, "{}", keyed.1);
    let first = format!("/v1/graphs/{id}/nodes?limit=3");
    let (status, version, page) = get(&n0, &first).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    let after = page["next_after"].as_str().unwrap().to_owned();
    let second = format!("/v1/graphs/{id}/nodes?limit=3&after={after}");
    let next = get(&n0, &second).await.2;

    migrate(&n1.service, &graphs(&n1), &id).await.unwrap();

    // The same nodes under the same IDs and version; the source's cursor
    // goes on where it stood.
    assert_eq!(
        get(&n1, &first).await,
        (StatusCode::OK, version.clone(), page)
    );
    assert_eq!(get(&n1, &second).await.2, next);
    // A retry with the key and body of a write the source confirmed gets the
    // same answer, and applies nothing again.
    assert_eq!(keyed_link(&n1, &id, "k1", 10).await, keyed);
    assert_eq!(get(&n1, &first).await.1, version);
    let (status, body) = keyed_link(&n1, &id, "k1", 99).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["code"], "idempotency_key_reused");
}

#[tokio::test]
async fn a_moved_graph_replays_a_key_at_the_version_its_batch_committed_at() {
    let plane = MemoryControlPlane::new();
    let n0 = node_built(&plane, "n0", inspecting(true)).await;
    let n1 = node_built(&plane, "n1", inspecting(false)).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    let original = keyed_link_version(&n0, &id, "k1", 10).await;
    assert_eq!(original, "2");
    link(&n0, &id, 20).await;
    migrate(&n1.service, &graphs(&n1), &id).await.unwrap();
    link(&n1, &id, 30).await;
    // The new owner answers the position the batch committed at on the
    // source, not its current version (4).
    assert_eq!(keyed_link_version(&n1, &id, "k1", 10).await, original);
}

#[tokio::test]
async fn a_bounded_graph_moves_and_stays_bounded() {
    let plane = MemoryControlPlane::new();
    let budget =
        || -> Option<Box<dyn FnOnce(crate::ServerConfig) -> crate::ServerConfig + Send>> {
            Some(Box::new(|config: crate::ServerConfig| {
                config.with_memory_budget(1 << 30).unwrap()
            }))
        };
    let n0 = node_built(
        &plane,
        "n0",
        Build {
            server: budget(),
            // The move commits under the bound however slow the runner.
            settings: Some(Box::new(|settings: crate::ClusterSettings| {
                settings
                    .with_cutover_timeout(crate::ClusterSettings::MAX_CUTOVER_TIMEOUT)
                    .unwrap()
            })),
            listening: true,
            keep_lease: true,
            ..Build::default()
        },
    )
    .await;
    let n1 = node_built(
        &plane,
        "n1",
        Build {
            server: budget(),
            keep_lease: true,
            ..Build::default()
        },
    )
    .await;
    let id = create(&n0, json!({"mode": "durable", "residency": "bounded"})).await;
    link(&n0, &id, 0).await;
    migrate(&n1.service, &graphs(&n1), &id).await.unwrap();
    link(&n1, &id, 10).await;
}

#[tokio::test]
async fn a_move_that_cannot_start_changes_nothing() {
    let refused = |result: Result<Moved, MoveError>| matches!(result, Err(MoveError::Refused(_)));
    let config = crate::ServerConfig::default();
    let standalone = Service::with_config(
        crate::empty_graph(&config),
        config.max_pending_jobs(),
        crate::Lifecycle::ready(),
        &config,
    );
    assert!(refused(
        migrate(&standalone, &Graphs::new(&config), "g_1").await
    ));

    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let durable = create(&n0, json!({"mode": "durable"})).await;
    let memory = create(&n0, json!({})).await;
    let unknown = "g_01234567-89ab-4def-8123-456789abcdef";
    assert!(refused(migrate(&n1.service, &graphs(&n1), "default").await));
    let error = migrate(&n1.service, &graphs(&n1), unknown)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("no such graph"), "{error}");
    assert!(refused(migrate(&n0.service, &graphs(&n0), &durable).await));
    assert!(refused(migrate(&n1.service, &graphs(&n1), &memory).await));
    // A move this node cannot record locally does not start.
    let migrations = root(&n1).join(crate::migration::transfer::MIGRATIONS_DIR);
    std::fs::write(&migrations, b"").unwrap();
    let error = migrate(&n1.service, &graphs(&n1), &durable)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("cannot be recorded"), "{error}");
    std::fs::remove_file(&migrations).unwrap();
    // Without the control plane nothing starts.
    n1.client.set_reachable(false);
    let error = migrate(&n1.service, &graphs(&n1), &durable)
        .await
        .unwrap_err();
    n1.client.set_reachable(true);
    assert!(matches!(error, MoveError::ControlPlane(_)), "{error}");
    // Once the owner's lease expired, it is no longer registered.
    plane.advance(Duration::from_secs(3600));
    let error = migrate(&n1.service, &graphs(&n1), &durable)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("not registered"), "{error}");
    assert!(
        n1.client
            .migration(graph(&durable))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn a_move_the_source_cannot_cut_over_in_time_is_aborted() {
    let plane = MemoryControlPlane::new();
    let n0 = node_built(
        &plane,
        "n0",
        Build {
            settings: Some(Box::new(|settings: crate::ClusterSettings| {
                settings
                    .with_cutover_timeout(Duration::from_millis(200))
                    .unwrap()
            })),
            listening: true,
            ..Build::default()
        },
    )
    .await;
    let n1 = node(&plane, "n1").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let ticket = n0.cluster().gates().admit(&id, n0.cluster().now()).unwrap();
    let error = migrate(&n1.service, &graphs(&n1), &id).await.unwrap_err();
    assert!(matches!(error, MoveError::Ended), "{error}");
    drop(ticket);
    assert!(n1.client.migration(graph(&id)).await.unwrap().is_none());
    assert!(!copy_dir(&root(&n1), &id).exists());
    eventually(async || try_link(&n0, &id, 0).await.0 == StatusCode::OK).await;
}

#[tokio::test]
async fn an_unreachable_source_aborts_the_move() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let error = migrate(&n1.service, &graphs(&n1), &id).await.unwrap_err();
    assert!(matches!(error, MoveError::Copy(_)), "{error}");
    assert!(n1.client.migration(graph(&id)).await.unwrap().is_none());
    assert!(!copy_dir(&root(&n1), &id).exists());
    // The move ended without a commit: the graph's place ended with it.
    let parsed = crate::graphs::graph_id(&id).unwrap();
    assert!(n1.cluster().take_move_slot(&parsed).is_none());
}

/// A transport that reports a gap for the first `gaps` record requests.
struct Gaps {
    inner: HttpPeer,
    gaps: AtomicUsize,
}

impl TransferPeer for Gaps {
    fn open(&self) -> BoxFuture<'_, Result<CommitPosition, PeerError>> {
        self.inner.open()
    }

    fn checkpoint(&self) -> BoxFuture<'_, Result<Vec<u8>, PeerError>> {
        self.inner.checkpoint()
    }

    fn records(
        &self,
        after: CommitPosition,
        up_to: Option<CommitPosition>,
        max_bytes: u64,
    ) -> BoxFuture<'_, Result<Vec<u8>, PeerError>> {
        let gap = self
            .gaps
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        if gap {
            return Box::pin(std::future::ready(Err(PeerError::Gap)));
        }
        self.inner.records(after, up_to, max_bytes)
    }
}

/// The move of `id` from n0 to n1, as [`migrate`] prepares it.
pub(super) async fn prepared<'a>(
    n1: &'a Node,
    graphs: &'a Graphs,
    id: &str,
    root: &'a Path,
) -> Move<'a> {
    let cluster = n1.cluster();
    let entry = cluster.entry(graph(id)).await.unwrap().unwrap().value;
    let record = crate::cluster::decode_record(&entry.record).unwrap();
    Move {
        service: &n1.service,
        graphs,
        cluster,
        id: crate::graphs::graph_id(id).unwrap(),
        tenant: crate::cluster::runtime_tenant(&entry.tenant),
        kind: super::super::image::kind(&record.record).unwrap(),
        record,
        root,
        rounds: 2,
        replicated: false,
        plane: Arc::clone(cluster.plane()),
    }
}

/// The internal URL n0 registered.
pub(super) async fn internal_url(n1: &Node) -> String {
    let n0 = ClusterNodeId::new("n0").unwrap();
    n1.client
        .node(n0)
        .await
        .unwrap()
        .unwrap()
        .value
        .internal_url
}

#[tokio::test]
async fn a_gap_starts_the_copy_over_a_few_times() {
    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    // Its copies run long on a slow runner: n0 must serve the graph until
    // the last one.
    keep_lease(&n0);
    let (graphs, root) = (graphs(&n1), root(&n1));
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    let this = prepared(&n1, &graphs, &id, &root).await;
    let (mv, request) = begin(&n1, &id).await;
    let url = internal_url(&n1).await;
    let peer = |gaps| {
        Arc::new(Gaps {
            inner: HttpPeer::plain_for_test(&url, request.clone()).unwrap(),
            gaps: AtomicUsize::new(gaps),
        }) as Arc<dyn TransferPeer>
    };
    let copy = this.catch_up(&mv, peer(1)).await.unwrap();
    copy.delete().await.unwrap();
    let error = this.catch_up(&mv, peer(COPY_ATTEMPTS)).await.unwrap_err();
    assert!(
        matches!(error, MoveError::Copy(ref copy) if copy.is_gap()),
        "{error}"
    );
}

/// Records P = `position` for the move of `id` on its source n0, by hand.
async fn cut_over_by_hand(n0: &Node, dest: &DestinationMove, position: u64) -> SourceMove {
    let n0_id = ClusterNodeId::new("n0").unwrap();
    let now = n0.cluster().now();
    let mut source =
        SourceMove::suspend(dest.record().clone(), &n0_id, CutoverBound::default(), now).unwrap();
    source
        .enter_cutover(&n0.client, CutoverPosition(position), now)
        .await
        .unwrap();
    source
}

#[tokio::test]
async fn an_unsettled_move_is_left_as_it_is() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let (graphs, root) = (graphs(&n1), root(&n1));
    let id = create(&n0, json!({"mode": "durable"})).await;
    let this = prepared(&n1, &graphs, &id, &root).await;
    let (mut dest, request) = begin(&n1, &id).await;
    // The source does not answer: a recorded P is read from the record.
    let silent = HttpPeer::plain_for_test(&internal_url(&n1).await, request).unwrap();
    n1.client.set_reachable(false);
    let error = this.cut_over(&mut dest, &silent).await.unwrap_err();
    assert!(matches!(error, MoveError::Copy(_)), "{error}");
    // Without the control plane the move is not aborted either.
    assert!(matches!(
        this.give_up(&mut dest, error).await,
        MoveError::Unsettled
    ));
    n1.client.set_reachable(true);
    let _source = cut_over_by_hand(&n0, &dest, 0).await;
    let position = this.cut_over(&mut dest, &silent).await.unwrap();
    assert_eq!(position, CutoverPosition(0));
    // Neither a commit nor an abort is known.
    n1.client.set_reachable(false);
    assert!(matches!(
        this.commit(&mut dest, position).await,
        Err(MoveError::Unsettled)
    ));
    assert!(matches!(
        this.give_up(&mut dest, MoveError::Ended).await,
        MoveError::Unsettled
    ));
    assert!(matches!(
        this.give_up(&mut dest, MoveError::Unsettled).await,
        MoveError::Unsettled
    ));
    n1.client.set_reachable(true);
    // Aborted meanwhile by another node: the commit reports it.
    let revision = n1
        .client
        .migration(graph(&id))
        .await
        .unwrap()
        .unwrap()
        .revision;
    n0.client
        .abort_migration(graph(&id), revision)
        .await
        .unwrap();
    assert!(matches!(
        this.commit(&mut dest, position).await,
        Err(MoveError::Ended)
    ));
    // A committed move whose copy is missing cannot be installed.
    let error = this.install().await.unwrap_err();
    assert!(matches!(error, MoveError::Install(_)), "{error}");
}

#[tokio::test]
async fn the_destination_claims_once_the_source_released() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let (graphs, root) = (graphs(&n1), root(&n1));
    let n1_id = ClusterNodeId::new("n1").unwrap();
    for deleted in [false, true] {
        let id = create(&n0, json!({"mode": "durable"})).await;
        let this = prepared(&n1, &graphs, &id, &root).await;
        let (mut dest, _) = begin(&n1, &id).await;
        let mut source = cut_over_by_hand(&n0, &dest, 0).await;
        dest.observe(&n1.client).await.unwrap();
        dest.commit(&n1.client, CutoverPosition(0)).await.unwrap();
        // The source still holds its claim.
        assert_eq!(
            n1.cluster()
                .take_over(&this.tenant, &mut dest)
                .await
                .unwrap(),
            None
        );
        let now = n0.cluster().now();
        assert_eq!(
            source.reconcile(&n0.client, now).await.unwrap(),
            SourceStatus::HandedOver
        );
        source.release(&n0.client).await.unwrap();
        if deleted {
            // The graph is being deleted: it went elsewhere.
            let entry = n0.client.graph(graph(&id)).await.unwrap().unwrap();
            n0.client
                .mark_deleting(graph(&id), entry.revision)
                .await
                .unwrap();
            assert!(matches!(this.claim(&mut dest).await, Err(MoveError::Ended)));
            continue;
        }
        // A failed claim is retried.
        n1.client.set_reachable(false);
        let (claimed, ()) = tokio::join!(this.claim(&mut dest), async {
            tokio::time::sleep(Duration::from_millis(150)).await;
            n1.client.set_reachable(true);
        });
        assert_eq!(claimed.unwrap(), Epoch::new(2));
        // A claim whose answer was lost is found again.
        let mut again = DestinationMove::recover(&n1.client, graph(&id), &n1_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            n1.cluster()
                .take_over(&this.tenant, &mut again)
                .await
                .unwrap(),
            Some(Epoch::new(2))
        );
    }
}

/// Makes the installation of `id` on `node` fail until the returned file
/// is removed: a file stands where the graph's directory goes.
pub(super) fn block_install(node: &Node, id: &str) -> std::path::PathBuf {
    let blocker = root(node).join("graphs").join(id);
    std::fs::create_dir_all(blocker.parent().unwrap()).unwrap();
    std::fs::write(&blocker, b"not a graph directory").unwrap();
    blocker
}

/// A node that holds at most one graph of each tenant.
fn one_graph_per_tenant() -> Build {
    Build {
        server: Some(Box::new(|config: crate::ServerConfig| {
            config.with_tenant_quotas(1, 64, 4).unwrap()
        })),
        ..Build::default()
    }
}

#[tokio::test]
async fn a_copy_not_installed_after_the_commit_is_tried_again_and_the_source_keeps_its_own() {
    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    let blocker = block_install(&n1, &id);
    let source = n0.service.cluster().unwrap();
    let kept = || source.data_dir().catalog().snapshot().graph(&id).is_some();
    // The move commits, but the copy cannot be installed: the move is left
    // to the takeover in the background.
    let moved = migrate(&n1.service, &graphs(&n1), &id).await;
    assert!(matches!(moved, Err(MoveError::Install(_))), "{moved:?}");
    take_over_committed(
        &n1.service,
        &n1.config,
        crate::graphs::graph_id(&id).unwrap(),
    );
    // The move committed and the source released its claim, but n1 has
    // not claimed the graph: both copies stay.
    eventually(async || n0.client.claim_of(graph(&id)).await.unwrap().is_none()).await;
    let entry = n1.client.graph(graph(&id)).await.unwrap().unwrap().value;
    assert_eq!(entry.owner.as_str(), "n1");
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(kept());
    assert!(copy_dir(&root(&n1), &id).exists());
    assert!(n1.client.claim_of(graph(&id)).await.unwrap().is_none());
    // Tried again, the installation succeeds: n1 claims and serves the
    // graph, and only then does the source delete its copy.
    std::fs::remove_file(&blocker).unwrap();
    eventually(async || {
        let claim = n1.client.claim_of(graph(&id)).await.unwrap();
        claim.is_some_and(|claim| claim.value.epoch == Epoch::new(2))
    })
    .await;
    link(&n1, &id, 10).await;
    eventually(async || !kept()).await;
}

#[tokio::test]
async fn a_committed_move_keeps_its_place_under_the_tenant_quota_until_it_is_installed() {
    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    let n1 = node_built(&plane, "n1", one_graph_per_tenant()).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    let blocker = block_install(&n1, &id);
    let moved = migrate(&n1.service, &graphs(&n1), &id).await;
    assert!(matches!(moved, Err(MoveError::Install(_))), "{moved:?}");
    // The installation failed after the commit, but the tenant's one place
    // on n1 stays the moved graph's: another graph of the tenant cannot
    // take it (before, the place ended with the failed attempt, and the
    // next installation failed on the quota).
    let other = CataloguedGraph::new(
        n1.service.cluster().unwrap().data_dir().catalog().layout(),
        crate::graphs::graph_id("g_01234567-89ab-4def-8123-456789abcdef").unwrap(),
        knotrel_runtime::TenantId::local_default(),
        GraphKind::new(Authority::Knotrel, Persistence::Wal).unwrap(),
        Residency::Resident,
        knotrel_runtime::GraphRecord::new(0)
            .with_engine("compact-bfs")
            .unwrap(),
    )
    .unwrap();
    let refused = n1
        .service
        .runtime()
        .register_catalogued(&other, graphs(&n1).limits);
    assert!(
        matches!(refused, Err(knotrel_runtime::CreateError::TenantQuota)),
        "the moved graph's place was taken"
    );
    // The next attempt installs the graph in its place.
    std::fs::remove_file(&blocker).unwrap();
    take_over_committed(
        &n1.service,
        &n1.config,
        crate::graphs::graph_id(&id).unwrap(),
    );
    eventually(async || {
        let claim = n1.client.claim_of(graph(&id)).await.unwrap();
        claim.is_some_and(|claim| claim.value.owner.as_str() == "n1")
    })
    .await;
    link(&n1, &id, 10).await;
}

/// A move of a new durable graph from n0 to n1 (whose tenant quota
/// `build` sets) committed, whose copy n1 cannot install: n0 released its
/// claim and n1 holds none. Returns the graph and the file that blocks the
/// installation.
async fn committed_not_installed(n0: &Node, n1: &Node) -> (String, std::path::PathBuf) {
    let id = create(n0, json!({"mode": "durable"})).await;
    link(n0, &id, 0).await;
    let blocker = block_install(n1, &id);
    let moved = migrate(&n1.service, &graphs(n1), &id).await;
    assert!(matches!(moved, Err(MoveError::Install(_))), "{moved:?}");
    eventually(async || n0.client.claim_of(graph(&id)).await.unwrap().is_none()).await;
    (id, blocker)
}

/// Waits at most 10 s for the background takeover `task` to end.
async fn ends(task: tokio::task::JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("the takeover goes on")
        .unwrap();
}

#[tokio::test]
async fn a_restarted_takeover_waits_for_a_place_under_the_tenant_quota() {
    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    let n1 = node_built(&plane, "n1", one_graph_per_tenant()).await;
    // A slow runner can take longer than an unrenewed lease lasts.
    keep_lease(&n0);
    keep_lease(&n1);
    let (id, blocker) = committed_not_installed(&n0, &n1).await;
    let parsed = crate::graphs::graph_id(&id).unwrap();
    // After a restart the place is no longer reserved, and another graph
    // of the tenant took it.
    n1.cluster().release_move_slot(&parsed);
    let other = CataloguedGraph::new(
        n1.cluster().data_dir().catalog().layout(),
        crate::graphs::graph_id("g_01234567-89ab-4def-8123-456789abcdef").unwrap(),
        knotrel_runtime::TenantId::local_default(),
        GraphKind::new(Authority::Knotrel, Persistence::Wal).unwrap(),
        Residency::Resident,
        knotrel_runtime::GraphRecord::new(0)
            .with_engine("compact-bfs")
            .unwrap(),
    )
    .unwrap();
    let taken = n1
        .service
        .runtime()
        .register_catalogued(&other, graphs(&n1).limits)
        .unwrap();
    std::fs::remove_file(&blocker).unwrap();
    // The graph has no place here: nothing is installed yet.
    assert!(!recover(&n1.service, &graphs(&n1), parsed.clone()).await);
    assert!(n1.client.claim_of(graph(&id)).await.unwrap().is_none());
    // Once the place is free, the graph is installed and claimed, tried
    // again as the background takeover does if an attempt fails.
    drop(taken);
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !recover(&n1.service, &graphs(&n1), parsed.clone()).await {
        assert!(
            std::time::Instant::now() < deadline,
            "not taken over in 30 s"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eventually(async || try_link(&n1, &id, 10).await.0 == StatusCode::OK).await;
}

#[tokio::test]
async fn the_background_takeover_ends_once_the_record_is_gone() {
    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let (id, _blocker) = committed_not_installed(&n0, &n1).await;
    let parsed = crate::graphs::graph_id(&id).unwrap();
    let record = n1.client.migration(graph(&id)).await.unwrap().unwrap();
    n1.client
        .clear_migration(graph(&id), record.revision)
        .await
        .unwrap();
    ends(take_over_committed(&n1.service, &n1.config, parsed.clone())).await;
    // The move is forgotten: its place and its copy are gone.
    assert!(n1.cluster().take_move_slot(&parsed).is_none());
    assert!(!copy_dir(&root(&n1), &id).exists());
}

#[tokio::test]
async fn the_background_takeover_ends_once_the_graph_is_deleted() {
    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let (id, _blocker) = committed_not_installed(&n0, &n1).await;
    let parsed = crate::graphs::graph_id(&id).unwrap();
    let source = n0.service.cluster().unwrap();
    let kept = || source.data_dir().catalog().snapshot().graph(&id).is_some();
    let task = take_over_committed(&n1.service, &n1.config, parsed.clone());
    // The graph is deleted before n1 claimed it.
    let entry = n0.client.graph(graph(&id)).await.unwrap().unwrap();
    let deleting = n0
        .client
        .mark_deleting(graph(&id), entry.revision)
        .await
        .unwrap();
    n0.client
        .remove_graph(
            graph(&id),
            deleting.revision,
            ClusterNodeId::new("n0").unwrap(),
        )
        .await
        .unwrap();
    ends(task).await;
    assert!(n1.cluster().take_move_slot(&parsed).is_none());
    // The source stops waiting for a claim, and its copy stays
    // quarantined.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(kept());
}

#[tokio::test]
async fn the_background_takeover_ends_with_the_service() {
    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let (id, _blocker) = committed_not_installed(&n0, &n1).await;
    let parsed = crate::graphs::graph_id(&id).unwrap();
    let task = take_over_committed(&n1.service, &n1.config, parsed);
    tokio::time::sleep(Duration::from_millis(250)).await;
    drop(n1);
    ends(task).await;
}

#[tokio::test]
async fn a_claim_the_source_does_not_release_is_left_unsettled() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let (graphs, root) = (graphs(&n1), root(&n1));
    let id = create(&n0, json!({"mode": "durable"})).await;
    let this = prepared(&n1, &graphs, &id, &root).await;
    let (mut dest, _) = begin(&n1, &id).await;
    let _source = cut_over_by_hand(&n0, &dest, 0).await;
    dest.observe(&n1.client).await.unwrap();
    dest.commit(&n1.client, CutoverPosition(0)).await.unwrap();
    // The source keeps its claim: after its last read, the claim is left
    // to a later attempt.
    assert!(matches!(
        this.claim(&mut dest).await,
        Err(MoveError::Unsettled)
    ));
}

#[test]
fn move_errors_explain_themselves() {
    for error in [
        MoveError::Refused("why".into()),
        MoveError::ControlPlane(ControlPlaneError::Unavailable("down".into())),
        MoveError::Copy(CopyError::Stopped),
        MoveError::Ended,
        MoveError::Unsettled,
        MoveError::Install("disk".into()),
    ] {
        assert!(!error.to_string().is_empty());
    }
}

#[test]
fn an_image_copy_is_checked_and_restored_before_it_is_installed() {
    let dir = TempDir::new("image-install");
    let copy = dir.0.join("copy");
    std::fs::create_dir_all(&copy).unwrap();
    // No mark: not a published image.
    let error = verify_image(&copy, "g_1").unwrap_err();
    assert!(error.contains("not a published image"), "{error}");
    // An empty snapshot directory restores nothing.
    let config = crate::ServerConfig::default();
    let layout = knotrel_runtime::DataLayout::new(dir.0.join("data"));
    let graph = CataloguedGraph::new(
        &layout,
        crate::graphs::graph_id("g_01234567-89ab-4def-8123-456789abcdef").unwrap(),
        knotrel_runtime::TenantId::local_default(),
        GraphKind::new(Authority::External, Persistence::Snapshot).unwrap(),
        Residency::Resident,
        knotrel_runtime::GraphRecord::new(0)
            .with_engine("compact-bfs")
            .unwrap(),
    )
    .unwrap();
    let settings = crate::persistence::settings(&config, &graph).unwrap();
    let error = restore(&graph, settings, 16).err().unwrap();
    assert!(error.contains("no snapshot"), "{error}");
}
