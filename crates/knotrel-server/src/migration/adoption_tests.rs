//! Adoption of a restarted node's graphs (ADR 0026 decision 5, ADR 0031):
//! the node serves its graphs again without operator action, quarantines
//! for good a copy the catalog gave away or no longer lists, deletes only
//! what the catalog marks for deletion, leaves another node's copy to the
//! operator, and never joins another etcd cluster.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use knotrel_cluster::{
    ClaimRequest, ClusterNodeId, ControlPlane, ControlPlaneError, Epoch, MemoryControlPlane,
};
use knotrel_runtime::GraphId as LocalId;
use knotrel_storage::catalog::{GraphLifecycle, OwnershipStamp};
use serde_json::json;
use tower::ServiceExt;

use super::*;
use crate::migration::test_support::*;
use crate::scripted_plane::ScriptedPlane;

fn graph(id: &str) -> knotrel_cluster::GraphId {
    knotrel_cluster::GraphId::new(id).unwrap()
}

fn local(id: &str) -> LocalId {
    LocalId::parse(id).unwrap()
}

fn stamp(node: &str, epoch: u64) -> OwnershipStamp {
    OwnershipStamp {
        node: node.into(),
        epoch,
    }
}

/// The local catalog entry of `id` on `node`: its lifecycle and stamp.
fn recorded(node: &Node, id: &str) -> Option<(GraphLifecycle, Option<OwnershipStamp>)> {
    let catalog = node.config.persistence().unwrap().catalog().snapshot();
    let entry = catalog.graph(id)?;
    Some((entry.lifecycle, entry.ownership.clone()))
}

/// The directory of graph `id` on `node`.
fn graph_dir(node: &Node, id: &str) -> std::path::PathBuf {
    let persistence = node.config.persistence().unwrap();
    persistence.catalog().layout().graph(&local(id)).dir
}

/// Logs every event to nowhere for the current thread, so the fields of
/// log statements are evaluated.
fn quiet_logs() -> tracing::subscriber::DefaultGuard {
    tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(std::io::sink)
            .with_max_level(tracing::Level::TRACE)
            .finish(),
    )
}

/// Runs recovery rounds on `node` until nothing is left.
async fn recover(node: &Node) {
    let _logs = quiet_logs();
    let graphs = Graphs::new(&node.config);
    let mut recovery = Recovery::scan(&graphs);
    for _ in 0..100 {
        if recovery.round(&node.service, &graphs).await {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("recovery did not finish: {recovery:?}");
}

async fn status_of(node: &Node, method: &str, path: &str) -> StatusCode {
    let request = Request::builder()
        .method(method)
        .uri(path)
        .body(Body::empty())
        .unwrap();
    node.app.clone().oneshot(request).await.unwrap().status()
}

async fn connected(node: &Node, id: &str) -> bool {
    let query = json!({"op": "connected", "source": "0", "target": "1"});
    let (status, body) = post_json(&node.app, &format!("/v1/graphs/{id}/operations"), query).await;
    status == StatusCode::OK && body["connected"] == true
}

async fn entry(node: &Node, id: &str) -> Option<knotrel_cluster::CatalogEntry> {
    node.client
        .graph(graph(id))
        .await
        .unwrap()
        .map(|entry| entry.value)
}

#[tokio::test]
async fn a_restarted_node_serves_its_graphs_again() {
    let plane = MemoryControlPlane::new();
    let mut n1 = Process::start(&plane, "n1", Build::default).await;
    let durable = create(n1.node(), json!({"mode": "durable"})).await;
    let managed = create(n1.node(), json!({"mode": "source_managed"})).await;
    link(n1.node(), &durable, 0).await;
    // Each creation records the epoch claimed before it.
    for id in [&durable, &managed] {
        assert_eq!(
            recorded(n1.node(), id),
            Some((GraphLifecycle::Active, Some(stamp("n1", 1))))
        );
    }
    for restart in 1..=2u64 {
        n1.crash().await;
        n1.restart().await;
        let node = n1.node();
        // Before adoption nobody holds the claim.
        assert_eq!(
            try_link(node, &durable, 5).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        recover(node).await;
        for id in [&durable, &managed] {
            let epoch = restart + 1;
            assert_eq!(entry(node, id).await.unwrap().epoch, Epoch::new(epoch));
            assert_eq!(
                recorded(node, id),
                Some((GraphLifecycle::Active, Some(stamp("n1", epoch))))
            );
            assert_eq!(
                status_of(node, "GET", &format!("/v1/graphs/{id}")).await,
                StatusCode::OK
            );
        }
        // The confirmed writes are there, and new ones are accepted.
        assert!(connected(node, &durable).await);
        link(node, &durable, 10 * restart).await;
    }
}

/// `GET /ready/cluster` on `node`: its status and body.
async fn cluster_ready(node: &Node) -> (StatusCode, serde_json::Value) {
    let request = Request::builder()
        .uri("/ready/cluster")
        .body(Body::empty())
        .unwrap();
    let response = node.app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 16)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn cluster_readiness_waits_until_the_graphs_are_claimed_again() {
    let plane = MemoryControlPlane::new();
    let mut n1 = Process::start(&plane, "n1", Build::default).await;
    let id = create(n1.node(), json!({"mode": "durable"})).await;
    n1.crash().await;
    n1.restart().await;
    let node = n1.node();
    // `/ready` keeps its single-node meaning; the cluster signal waits for
    // the graph, which nobody serves yet.
    assert_eq!(status_of(node, "GET", "/ready").await, StatusCode::OK);
    let claiming = json!({"status": "claiming", "reasons": ["claiming"]});
    assert_eq!(
        cluster_ready(node).await,
        (StatusCode::SERVICE_UNAVAILABLE, claiming.clone())
    );
    // A round that cannot read the catalog leaves the graph unclaimed.
    let _logs = quiet_logs();
    let graphs = Graphs::new(&node.config);
    let mut recovery = Recovery::scan(&graphs);
    node.client.set_reachable(false);
    assert!(!recovery.round(&node.service, &graphs).await);
    node.client.set_reachable(true);
    assert_eq!(
        cluster_ready(node).await,
        (StatusCode::SERVICE_UNAVAILABLE, claiming)
    );
    // Once the graph is claimed again, the node is ready, and serves it.
    assert!(recovery.round(&node.service, &graphs).await);
    assert_eq!(
        cluster_ready(node).await,
        (StatusCode::OK, json!({"status": "ready", "reasons": []}))
    );
    assert_eq!(
        status_of(node, "GET", &format!("/v1/graphs/{id}")).await,
        StatusCode::OK
    );
}

/// The sequence number of `node`'s latest local catalog publication.
fn publication(node: &Node) -> u64 {
    let persistence = node.config.persistence().unwrap();
    let root = persistence.catalog().layout().root().to_owned();
    std::fs::read_dir(root)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().into_string().unwrap();
            name.strip_prefix("catalog-")?
                .strip_suffix(".knrc")?
                .parse()
                .ok()
        })
        .max()
        .unwrap()
}

#[cfg(unix)]
#[tokio::test]
async fn a_restarted_node_records_the_epochs_it_claims_at_once() {
    use std::os::unix::fs::PermissionsExt;
    let plane = MemoryControlPlane::new();
    let mut n1 = Process::start(&plane, "n1", Build::default).await;
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(create(n1.node(), json!({"mode": "source_managed"})).await);
    }
    n1.crash().await;
    n1.restart().await;
    let node = n1.node();
    let _logs = quiet_logs();
    let graphs = Graphs::new(&node.config);
    let mut recovery = Recovery::scan(&graphs);
    // Nothing can be recorded: nothing is claimed, and the next round
    // tries again.
    let root = node
        .config
        .persistence()
        .unwrap()
        .catalog()
        .layout()
        .root()
        .to_owned();
    let mode = std::fs::metadata(&root).unwrap().permissions();
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o500)).unwrap();
    let done = recovery.round(&node.service, &graphs).await;
    std::fs::set_permissions(&root, mode).unwrap();
    assert!(!done);
    for id in &ids {
        assert!(node.client.claim_of(graph(id)).await.unwrap().is_none());
    }
    assert!(recovery.round(&node.service, &graphs).await);
    drop((recovery, graphs));
    // After the next restart, one publication records the three epochs,
    // then each is claimed.
    n1.crash().await;
    n1.restart().await;
    let node = n1.node();
    let graphs = Graphs::new(&node.config);
    let mut recovery = Recovery::scan(&graphs);
    let before = publication(node);
    assert!(recovery.round(&node.service, &graphs).await);
    assert_eq!(publication(node), before + 1);
    for id in &ids {
        assert_eq!(entry(node, id).await.unwrap().epoch, Epoch::new(3));
        assert_eq!(
            recorded(node, id),
            Some((GraphLifecycle::Active, Some(stamp("n1", 3))))
        );
    }
}

#[tokio::test]
async fn a_copy_the_catalog_gave_away_is_quarantined_for_good() {
    let plane = MemoryControlPlane::new();
    let mut n1 = Process::start(&plane, "n1", Build::default).await;
    let n2 = node(&plane, "n2").await;
    let id = create(n1.node(), json!({"mode": "durable"})).await;
    n1.crash().await;
    // The operator gives the graph to n2 while n1 is down (ADR 0031).
    let n2_id = ClusterNodeId::new("n2").unwrap();
    let lease = n2
        .client
        .node(n2_id.clone())
        .await
        .unwrap()
        .unwrap()
        .value
        .lease;
    let request = ClaimRequest {
        graph: graph(&id),
        node: n2_id,
        lease,
        expected_epoch: Epoch::new(1),
    };
    n2.client
        .adopt(request, ClusterNodeId::new("n1").unwrap())
        .await
        .unwrap();
    n1.restart().await;
    recover(n1.node()).await;
    let quarantined = n1.node().service.runtime().quarantined();
    assert!(quarantined.iter().any(|(_, graph)| graph.as_str() == id));
    assert_eq!(
        recorded(n1.node(), &id).unwrap().0,
        GraphLifecycle::Quarantined
    );
    assert_eq!(
        try_link(n1.node(), &id, 0).await.0,
        StatusCode::MISDIRECTED_REQUEST
    );
    // After another restart the copy is neither loaded nor adopted; its
    // files are kept for the operator.
    n1.crash().await;
    n1.restart().await;
    let node = n1.node();
    let tenant = knotrel_runtime::TenantId::local_default();
    assert!(node.service.runtime().get(&tenant, &local(&id)).is_err());
    let graphs = Graphs::new(&node.config);
    let mut recovery = Recovery::scan(&graphs);
    assert!(recovery.round(&node.service, &graphs).await);
    assert!(graph_dir(node, &id).exists());
    assert_eq!(
        try_link(node, &id, 0).await.0,
        StatusCode::MISDIRECTED_REQUEST
    );
    assert_eq!(entry(node, &id).await.unwrap().owner.as_str(), "n2");
}

#[tokio::test]
async fn only_a_deletion_record_deletes_a_local_copy() {
    let plane = MemoryControlPlane::new();
    let mut n1 = Process::start(&plane, "n1", Build::default).await;
    let n2 = node(&plane, "n2").await;
    let unlisted = create(n1.node(), json!({"mode": "durable"})).await;
    let marked = create(n1.node(), json!({"mode": "durable"})).await;
    n1.crash().await;
    // Without a claim, another node removes the entry at once: nothing is
    // left in the catalog to tell n1 why the entry is gone.
    assert_eq!(
        status_of(&n2, "DELETE", &format!("/v1/graphs/{unlisted}")).await,
        StatusCode::NO_CONTENT
    );
    // A deletion marked for n1 to complete.
    let current = n2.client.graph(graph(&marked)).await.unwrap().unwrap();
    n2.client
        .mark_deleting(graph(&marked), current.revision)
        .await
        .unwrap();
    n1.restart().await;
    let node = n1.node();
    recover(node).await;
    assert!(entry(node, &marked).await.is_none());
    eventually(async || recorded(node, &marked).is_none() && !graph_dir(node, &marked).exists())
        .await;
    // The unlisted copy is quarantined, files kept, and not served.
    assert_eq!(
        recorded(node, &unlisted).unwrap().0,
        GraphLifecycle::Quarantined
    );
    assert!(graph_dir(node, &unlisted).exists());
    let quarantined = node.service.runtime().quarantined();
    assert!(
        quarantined
            .iter()
            .any(|(_, graph)| graph.as_str() == unlisted)
    );
    for id in [&unlisted, &marked] {
        assert_eq!(
            status_of(node, "GET", &format!("/v1/graphs/{id}")).await,
            StatusCode::NOT_FOUND
        );
    }
    // A later start keeps it, and never loads it.
    n1.crash().await;
    n1.restart().await;
    let node = n1.node();
    recover(node).await;
    assert!(graph_dir(node, &unlisted).exists());
    let tenant = knotrel_runtime::TenantId::local_default();
    assert!(
        node.service
            .runtime()
            .get(&tenant, &local(&unlisted))
            .is_err()
    );
}

/// Builds node `name` on `plane` with the data directory `dir`, in a
/// runtime of its own that is dropped afterwards, as a process that stops:
/// the outcome of the startup check, and whether the node joined.
fn start_on(
    plane: &MemoryControlPlane,
    name: &'static str,
    dir: &Arc<TempDir>,
) -> (Result<(), crate::ConfigError>, bool) {
    let (plane, dir) = (plane.clone(), Arc::clone(dir));
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let (config, _) = config_with(&plane, name, "127.0.0.1:0", &dir, Build::default());
            let checked = config.verify_etcd_cluster().await;
            let service = crate::service::Service::with_config(
                crate::empty_graph(&config),
                config.max_pending_jobs(),
                crate::Lifecycle::ready(),
                &config,
            );
            let joined = service.cluster().unwrap().join().await.is_ok();
            (checked, joined)
        })
    })
    .join()
    .unwrap()
}

#[tokio::test]
async fn a_node_never_joins_another_etcd_cluster() {
    let first = MemoryControlPlane::new();
    let mut n1 = Process::start(&first, "n1", Build::default).await;
    let id = create(n1.node(), json!({"mode": "durable"})).await;
    link(n1.node(), &id, 0).await;
    // The first join recorded the etcd cluster in the data directory.
    let pinned = first.connect().cluster_id().await.unwrap();
    let catalog = n1.node().config.persistence().unwrap().catalog().snapshot();
    assert_eq!(catalog.etcd_cluster_id(), Some(pinned.get()));
    let dir = n1.dir();
    n1.crash().await;

    // A fresh etcd (a wrong endpoint, or a rebuilt etcd): the startup
    // check refuses it, and so does every join.
    let fresh = MemoryControlPlane::new();
    let other = fresh.connect().cluster_id().await.unwrap();
    let (checked, joined) = start_on(&fresh, "n1", &dir);
    let error = checked.unwrap_err().to_string();
    assert!(error.contains("KNOTREL_CLUSTER_ETCD_ENDPOINTS"), "{error}");
    assert!(error.contains(&pinned.to_string()), "{error}");
    assert!(error.contains(&other.to_string()), "{error}");
    assert!(!joined);
    // Nothing reached the fresh etcd, and nothing changed locally.
    assert!(fresh.connect().nodes().await.unwrap().is_empty());
    assert!(
        fresh
            .connect()
            .claim_of(graph(&id))
            .await
            .unwrap()
            .is_none()
    );

    // Back on its own etcd, the node serves its graph again.
    n1.restart().await;
    let node = n1.node();
    recover(node).await;
    assert_eq!(recorded(node, &id).unwrap().0, GraphLifecycle::Active);
    assert!(connected(node, &id).await);
}

#[tokio::test]
async fn the_startup_check_records_the_cluster_or_waits_for_it() {
    // Outside cluster mode there is nothing to check.
    crate::ServerConfig::default()
        .verify_etcd_cluster()
        .await
        .unwrap();
    let plane = MemoryControlPlane::new();
    let dir = Arc::new(TempDir::new("pin"));
    // An etcd that cannot be reached is checked again before joining.
    let cut = plane.connect();
    cut.set_reachable(false);
    let build = Build {
        plane: Some(Arc::new(cut) as Arc<dyn ControlPlane>),
        ..Build::default()
    };
    let (config, _) = config_with(&plane, "n1", "127.0.0.1:0", &dir, build);
    config.verify_etcd_cluster().await.unwrap();
    assert_eq!(
        config
            .persistence()
            .unwrap()
            .catalog()
            .snapshot()
            .etcd_cluster_id(),
        None
    );
    drop(config);
    // The first start that reaches it records it.
    let (checked, joined) = start_on(&plane, "n1", &dir);
    checked.unwrap();
    assert!(joined);
    let reading = crate::cluster::PinError::Plane(ControlPlaneError::Unavailable("down".into()));
    assert!(reading.to_string().contains("cannot be read"), "{reading}");
}

#[tokio::test]
async fn a_recorded_epoch_is_claimed_or_refused_by_the_catalog() {
    let plane = MemoryControlPlane::new();
    let mut n1 = Process::start(&plane, "n1", Build::default).await;
    let failed = create(n1.node(), json!({"mode": "durable"})).await;
    let ahead = create(n1.node(), json!({"mode": "durable"})).await;
    {
        // n1 recorded epoch 2 of `failed`, and its claim never reached the
        // catalog; `ahead` carries an epoch the catalog never had.
        let persistence = n1.node().config.persistence().unwrap();
        let mut txn = persistence.catalog().transaction();
        txn.publish_ownership(&local(&failed), stamp("n1", 2))
            .unwrap();
        txn.publish_ownership(&local(&ahead), stamp("n1", 5))
            .unwrap();
    }
    n1.crash().await;
    n1.restart().await;
    let node = n1.node();
    recover(node).await;
    assert_eq!(entry(node, &failed).await.unwrap().epoch, Epoch::new(2));
    link(node, &failed, 0).await;
    assert_eq!(
        recorded(node, &ahead).unwrap().0,
        GraphLifecycle::Quarantined
    );
    assert_eq!(entry(node, &ahead).await.unwrap().epoch, Epoch::new(1));
}

#[tokio::test]
async fn a_local_graph_the_cluster_does_not_know_is_not_served() {
    use knotrel_storage::catalog::{CatalogStore, LocalCatalogStore};
    let plane = MemoryControlPlane::new();
    let mut n1 = Process::start(&plane, "n1", Build::default).await;
    let n2 = node(&plane, "n2").await;
    let id = create(n1.node(), json!({"mode": "source_managed"})).await;
    let root = n1
        .node()
        .config
        .persistence()
        .unwrap()
        .catalog()
        .layout()
        .root()
        .to_owned();
    n1.crash().await;
    assert_eq!(
        status_of(&n2, "DELETE", &format!("/v1/graphs/{id}")).await,
        StatusCode::NO_CONTENT
    );
    {
        // As if the graph had been created before the node joined a
        // cluster: no stamp, and no cluster catalog entry.
        let store = LocalCatalogStore::open(&root, Default::default()).unwrap();
        let mut catalog = store.load().unwrap();
        let mut graph = catalog.graph(&id).unwrap().clone();
        graph.ownership = None;
        catalog.update_graph(graph).unwrap();
        store.publish(&catalog).unwrap();
    }
    n1.restart().await;
    let node = n1.node();
    let graphs = Graphs::new(&node.config);
    let mut recovery = Recovery::scan(&graphs);
    assert!(recovery.round(&node.service, &graphs).await);
    // Nothing proves the copy is this node's to delete: it is kept, and
    // not served.
    assert_eq!(recorded(node, &id).unwrap().0, GraphLifecycle::Active);
    assert!(graph_dir(node, &id).exists());
    assert_ne!(try_link(node, &id, 0).await.0, StatusCode::OK);
}

/// A node on a scripted control plane, with one graph it created.
async fn scripted(plane: &MemoryControlPlane) -> (Node, Arc<ScriptedPlane>) {
    let script = Arc::new(ScriptedPlane::new(plane.connect()));
    let build = Build {
        plane: Some(Arc::clone(&script) as Arc<dyn ControlPlane>),
        ..Build::default()
    };
    (node_built(plane, "n1", build).await, script)
}

fn unavailable() -> ControlPlaneError {
    ControlPlaneError::Unavailable("scripted".into())
}

#[tokio::test]
async fn adoption_retries_until_the_catalog_settles_it() {
    let plane = MemoryControlPlane::new();
    let (n1, script) = scripted(&plane).await;
    let cluster = n1.cluster();
    let tenant = knotrel_runtime::TenantId::local_default();
    // A creation whose activation failed: the entry stays `loading`.
    script.fail("activate_graph", unavailable(), 1);
    let (status, _) = post_json(&n1.app, "/v1/graphs", json!({"mode": "durable"})).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let id = n1
        .config
        .persistence()
        .unwrap()
        .catalog()
        .snapshot()
        .graphs()
        .next()
        .unwrap()
        .graph_id
        .clone();
    let graph = graph(&id);
    // A name that is no local graph ID has no local copy to quarantine.
    cluster.quarantine_durably(&tenant, "not a graph").await;
    // A graph this node holds is adopted already.
    assert_eq!(
        cluster.adopt(&tenant, &graph, &stamp("n1", 1)).await,
        Adoption::Claimed(Epoch::new(1))
    );
    // As after a restart: the claim is gone.
    cluster.forget(&id);
    n1.client
        .release(
            graph.clone(),
            ClusterNodeId::new("n1").unwrap(),
            Epoch::new(1),
        )
        .await
        .unwrap();
    // Another node's copy is the operator's.
    assert_eq!(
        cluster.adopt(&tenant, &graph, &stamp("n9", 1)).await,
        Adoption::Foreign
    );
    script.fail("graph", unavailable(), 1);
    assert_eq!(
        cluster.adopt(&tenant, &graph, &stamp("n1", 1)).await,
        Adoption::Retry
    );
    script.fail("claim", unavailable(), 1);
    assert_eq!(
        cluster.adopt(&tenant, &graph, &stamp("n1", 1)).await,
        Adoption::Retry
    );
    // The activation of an adopted creation may fail: the claim stands.
    script.fail("activate_graph", unavailable(), 1);
    assert_eq!(
        cluster.adopt(&tenant, &graph, &stamp("n1", 1)).await,
        Adoption::Claimed(Epoch::new(2))
    );
    cluster.forget(&id);
    n1.client
        .release(
            graph.clone(),
            ClusterNodeId::new("n1").unwrap(),
            Epoch::new(2),
        )
        .await
        .unwrap();
    assert_eq!(
        cluster.adopt(&tenant, &graph, &stamp("n1", 2)).await,
        Adoption::Claimed(Epoch::new(3))
    );
    let entry = entry(&n1, &id).await.unwrap();
    assert_eq!(entry.state, knotrel_cluster::GraphState::Active);
    assert_eq!(entry.epoch, Epoch::new(3));
    // A deletion marked while the claim was gone is the owner's to finish.
    let current = n1.client.graph(graph.clone()).await.unwrap().unwrap();
    n1.client
        .mark_deleting(graph.clone(), current.revision)
        .await
        .unwrap();
    cluster.forget(&id);
    assert!(matches!(
        cluster.adopt(&tenant, &graph, &stamp("n1", 3)).await,
        Adoption::Deleting(_)
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn nothing_is_claimed_without_a_durable_record() {
    use std::os::unix::fs::PermissionsExt;
    let plane = MemoryControlPlane::new();
    let n1 = node(&plane, "n1").await;
    let id = create(&n1, json!({"mode": "durable"})).await;
    let cluster = n1.cluster();
    let tenant = knotrel_runtime::TenantId::local_default();
    cluster.forget(&id);
    n1.client
        .release(graph(&id), ClusterNodeId::new("n1").unwrap(), Epoch::new(1))
        .await
        .unwrap();
    let root = n1
        .config
        .persistence()
        .unwrap()
        .catalog()
        .layout()
        .root()
        .to_owned();
    let mode = std::fs::metadata(&root).unwrap().permissions();
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o500)).unwrap();
    let claimed = cluster.claim(&tenant, &graph(&id), Epoch::new(1)).await;
    // A quarantine that cannot be recorded is still in force in memory.
    cluster.quarantine_durably(&tenant, &id).await;
    std::fs::set_permissions(&root, mode).unwrap();
    assert!(matches!(claimed, Err(ControlPlaneError::Unavailable(_))));
    assert!(n1.client.claim_of(graph(&id)).await.unwrap().is_none());
    assert_eq!(entry(&n1, &id).await.unwrap().epoch, Epoch::new(1));
    assert_eq!(recorded(&n1, &id).unwrap().0, GraphLifecycle::Active);
    let quarantined = n1.service.runtime().quarantined();
    assert!(quarantined.iter().any(|(_, graph)| graph.as_str() == id));
}

#[cfg(unix)]
#[tokio::test]
async fn a_cluster_id_that_cannot_be_recorded_stops_the_node() {
    use std::os::unix::fs::PermissionsExt;
    let plane = MemoryControlPlane::new();
    let dir = Arc::new(TempDir::new("unpinned"));
    let cut = plane.connect();
    cut.set_reachable(false);
    let build = Build {
        plane: Some(Arc::new(cut) as Arc<dyn ControlPlane>),
        ..Build::default()
    };
    // A data directory that never reached etcd: nothing recorded yet.
    drop(config_with(&plane, "n1", "127.0.0.1:0", &dir, build));
    let mode = std::fs::metadata(&dir.0).unwrap().permissions();
    std::fs::set_permissions(&dir.0, std::fs::Permissions::from_mode(0o500)).unwrap();
    let (checked, joined) = start_on(&plane, "n1", &dir);
    std::fs::set_permissions(&dir.0, mode).unwrap();
    let error = checked.unwrap_err().to_string();
    assert!(error.contains("cannot be recorded"), "{error}");
    assert!(!joined);
    assert!(plane.connect().nodes().await.unwrap().is_empty());
}
