//! A lease lost after the sync of a write ([`super::lost_lease_tests`]), on
//! nodes whose control plane is a real etcd: the owner's lease ends (a
//! revocation, which etcd applies as an expiry) after the write was synced
//! and before its answer, and the client's retry with the same key on the
//! next owner applies nothing again.
//!
//! These tests run only when `KNOTREL_TEST_ETCD_ENDPOINTS` (comma-separated
//! `https://` URLs), `KNOTREL_TEST_ETCD_CA`, `KNOTREL_TEST_ETCD_CERT` and
//! `KNOTREL_TEST_ETCD_KEY` are set; otherwise each test returns at once.
//! With `KNOTREL_TEST_ETCD_REQUIRED=1` a missing setting fails instead.
//! `scripts/start-test-etcd.sh` starts such an etcd.

use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::StatusCode;
use knotrel_cluster::{
    ClusterNodeId, ControlPlane, EtcdConfig, EtcdControlPlane, GraphId, MemoryControlPlane,
};
use knotrel_runtime::LeaseClock;
use serde_json::json;

use super::abort_export_tests::{closed_at_once, serves};
use super::lost_lease_tests::{Ledger, Renewing, copying, refused_during_the_cutover};
use super::tests::root;
use super::*;
use crate::migration::test_support::*;

fn setting(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// A connection to the test etcd under a key prefix of the test's own, or
/// `None` when no etcd is configured.
fn etcd(test: &str) -> Option<Arc<dyn ControlPlane>> {
    let settings = [
        "KNOTREL_TEST_ETCD_ENDPOINTS",
        "KNOTREL_TEST_ETCD_CA",
        "KNOTREL_TEST_ETCD_CERT",
        "KNOTREL_TEST_ETCD_KEY",
    ]
    .map(setting);
    let configured = settings.iter().all(Option::is_some);
    let required = setting("KNOTREL_TEST_ETCD_REQUIRED").is_some();
    assert!(
        configured || !required,
        "KNOTREL_TEST_ETCD_REQUIRED is set but the etcd settings are missing"
    );
    let [endpoints, ca, cert, key] = settings;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let mut config = EtcdConfig::new(
        endpoints?.split(',').map(str::to_owned).collect(),
        ca?,
        cert?,
        key?,
    );
    config.prefix = format!("/knotrel-test/server-{test}-{nanos}/");
    Some(Arc::new(EtcdControlPlane::connect(config).unwrap()))
}

/// The source n0 (on a clock the test trips, serving its internal routes)
/// and the destination n1, both on `plane`. The in-memory control plane
/// only gives the nodes a client they do not use.
async fn nodes(plane: &Arc<dyn ControlPlane>) -> (Node, Arc<TripClock>, Node) {
    let unused = MemoryControlPlane::new();
    let clock = TripClock::new();
    let source = Build {
        listening: true,
        clock: Some(Arc::clone(&clock) as Arc<dyn LeaseClock>),
        plane: Some(Arc::clone(plane)),
        ..Build::default()
    };
    let n0 = node_built(&unused, "n0", source).await;
    let destination = Build {
        plane: Some(Arc::clone(plane)),
        ..Build::default()
    };
    let n1 = node_built(&unused, "n1", destination).await;
    keep_lease(&n1);
    (n0, clock, n1)
}

/// Ends n0's lease in etcd; n0 learns it from its next renewal.
async fn revoke(plane: &Arc<dyn ControlPlane>, n0: &Node) {
    let id = ClusterNodeId::new("n0").unwrap();
    let lease = plane.node(id).await.unwrap().unwrap().value.lease;
    plane.revoke_lease(lease).await.unwrap();
    let _ = n0.cluster().renew().await;
    assert!(!n0.cluster().has_valid_lease());
}

async fn owner(plane: &Arc<dyn ControlPlane>, id: &str) -> (String, u64) {
    let graph = GraphId::new(id).unwrap();
    let entry = plane.graph(graph).await.unwrap().unwrap().value;
    (entry.owner.as_str().to_owned(), entry.epoch.get())
}

#[tokio::test]
async fn on_etcd_a_write_synced_before_a_lost_lease_applies_once_at_the_next_epoch() {
    let Some(cp) = etcd("lease") else { return };
    let plane = cp;
    let (n0, clock, n1) = nodes(&plane).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let mut ledger = Ledger::default();
    ledger.write(&n0, &id, "confirmed-1").await;
    let lost = ledger.lose_an_answer(&n0, &clock, &id, "lost").await;

    revoke(&plane, &n0).await;
    for node in [&n0, &n1] {
        let (status, body) = ledger.write(node, &id, &lost).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["code"], "graph_owner_unavailable");
    }
    n0.cluster().join().await.unwrap();
    assert_eq!(owner(&plane, &id).await, ("n0".into(), 2));
    ledger.settle(&n0, &id, &lost).await;
}

#[tokio::test]
async fn on_etcd_a_write_synced_before_p_survives_a_lease_lost_after_p() {
    let Some(cp) = etcd("after-p") else { return };
    let plane = cp;
    let (n0, clock, n1) = nodes(&plane).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let mut ledger = Ledger::default();
    ledger.write(&n0, &id, "confirmed-1").await;
    let (graphs, root) = (Graphs::new(&n1.config), root(&n1));
    let mut moving = copying(&n1, &graphs, &id, &root).await;
    let lost = ledger.lose_an_answer(&n0, &clock, &id, "lost").await;
    let renewing = Renewing::start(&n0);
    let position = moving.cut_over().await;

    drop(renewing);
    revoke(&plane, &n0).await;
    refused_during_the_cutover(&mut ledger, [&n0, &n1], &id, &lost).await;
    moving.publish_and_commit(position).await;
    assert_eq!(
        moving.this.take_over(&mut moving.mv).await.unwrap(),
        Epoch::new(2)
    );
    assert_eq!(owner(&plane, &id).await, ("n1".into(), 2));
    ledger.settle(&n1, &id, &lost).await;
}

#[tokio::test]
async fn on_etcd_a_committed_move_deletes_the_source_copy() {
    let Some(plane) = etcd("handed-over") else {
        return;
    };
    let (n0, _clock, n1) = nodes(&plane).await;
    keep_lease(&n0);
    keep_lease(&n1);
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    let (graphs, root) = (Graphs::new(&n1.config), root(&n1));
    let mut moving = copying(&n1, &graphs, &id, &root).await;
    let position = moving.cut_over().await;
    moving.publish_and_commit(position).await;
    assert_eq!(
        moving.this.take_over(&mut moving.mv).await.unwrap(),
        Epoch::new(2)
    );
    // The source learns the commit, releases its claim and deletes its
    // copy: it keeps none, and its capacity falls to 0.
    let source = n0.cluster();
    eventually(async || source.data_dir().catalog().snapshot().graph(&id).is_none()).await;
    let capacity = source.capacity();
    assert_eq!((capacity.graphs, capacity.kept_copies), (0, 0));
    assert!(source.copies().is_empty());
    assert_eq!(owner(&plane, &id).await, ("n1".into(), 2));
}

#[tokio::test]
async fn on_etcd_an_aborted_move_closes_its_export_at_once() {
    let Some(plane) = etcd("abort-export") else {
        return;
    };
    let (n0, _clock, n1) = nodes(&plane).await;
    keep_lease(&n0);
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    let graph = GraphId::new(&id).unwrap();
    let n0_id = ClusterNodeId::new("n0").unwrap();
    let destination = n1.cluster().node_id().clone();
    let mut mv = DestinationMove::begin(
        plane.as_ref(),
        graph.clone(),
        n0_id.clone(),
        destination.clone(),
    )
    .await
    .unwrap();
    let request = knotrel_cluster::TransferRequest {
        graph,
        epoch: mv.epoch(),
        destination,
        token: mv.token().unwrap().expose_hex(),
    };
    let internal = plane.node(n0_id).await.unwrap().unwrap().value.internal_url;
    let peer = HttpPeer::new(
        &crate::internal::InternalClient::plain(),
        &internal,
        request.clone(),
    )
    .unwrap();
    peer.open().await.unwrap();
    assert!(n0.exports.is_open(&request));

    mv.abort(plane.as_ref()).await.unwrap();
    closed_at_once(&n0, &request).await;
    serves(&n0, &id, 10).await;
    migrate(&n1.service, &Graphs::new(&n1.config), &id)
        .await
        .unwrap();
    assert_eq!(owner(&plane, &id).await, ("n1".into(), 2));
}
