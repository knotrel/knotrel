//! `GET /ready/cluster` ([`super::readiness`]) on a node of an in-memory
//! control plane: each cause that keeps the node from serving its graphs,
//! and the transition to ready once none holds. `/ready` keeps its
//! single-node meaning throughout.

use super::*;
use crate::migration::recovery::Recovery;
use knotrel_cluster::SourceStatus;

/// `GET` on `path` of `node`: its status and body, after checking that the
/// answer is never cached.
async fn probe(node: &Node, path: &str) -> (StatusCode, Value) {
    let (status, headers, body) = send(node, "GET", path, &[], None).await;
    assert_eq!(headers["cache-control"], "no-store", "{path}");
    (status, body)
}

/// Asserts that `/ready/cluster` answers `status` with `reasons`, and that
/// `/ready` still answers 200.
async fn assert_cluster(node: &Node, status: &str, reasons: &[&str]) {
    let code = if status == "ready" {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    assert_eq!(
        probe(node, "/ready/cluster").await,
        (code, json!({"status": status, "reasons": reasons}))
    );
    assert_eq!(
        probe(node, "/ready").await,
        (StatusCode::OK, json!({"status": "ready"}))
    );
}

/// Runs the recovery after the start until nothing is left.
async fn recover(node: &Node) {
    let graphs = crate::graphs::Graphs::new(&node.config);
    assert!(Recovery::scan(&graphs).round(&node.service, &graphs).await);
}

#[tokio::test]
async fn cluster_readiness_reports_each_cause_until_the_node_serves_its_graphs() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let n1 = build("n1", "cluster-ready").service(&plane);
    let cluster = n1.cluster();

    // Before the first join: no lease, and nothing claimed yet.
    assert_cluster(&n1, "no_lease", &["no_lease", "claiming"]).await;
    // A join that cannot reach etcd.
    n1.client.inject(Fault::Unavailable);
    assert!(cluster.maintain().await.is_err());
    assert_cluster(
        &n1,
        "no_lease",
        &["no_lease", "etcd_unreachable", "claiming"],
    )
    .await;
    // Joined: the recovery after the start is left.
    cluster.maintain().await.unwrap();
    assert_cluster(&n1, "claiming", &["claiming"]).await;
    recover(&n1).await;
    assert_cluster(&n1, "ready", &[]).await;
    let id = create(&n1, json!({})).await;

    // A renewal that cannot reach etcd: the lease still holds, but the node
    // is not ready until a renewal reaches etcd again.
    n1.client.inject(Fault::Unavailable);
    assert!(cluster.maintain().await.is_err());
    assert!(cluster.has_valid_lease());
    assert_cluster(&n1, "etcd_unreachable", &["etcd_unreachable"]).await;
    cluster.maintain().await.unwrap();
    assert_cluster(&n1, "ready", &[]).await;

    // A write cutover within its bound is no reason; past it, or with an
    // unknown outcome, it is stuck until the move ends.
    let gates = cluster.gates();
    let epoch = Epoch::new(1);
    let later = cluster.now() + Duration::from_secs(3600);
    gates.set_for_test(&id, epoch, None, later);
    assert_cluster(&n1, "ready", &[]).await;
    gates.set_for_test(&id, epoch, Some(SourceStatus::Draining), cluster.now());
    assert_cluster(&n1, "cutover_stuck", &["cutover_stuck"]).await;
    gates.set_for_test(&id, epoch, Some(SourceStatus::Uncertain), later);
    assert_cluster(&n1, "cutover_stuck", &["cutover_stuck"]).await;
    gates.set_for_test(&id, epoch, Some(SourceStatus::Resumed), later);
    assert_cluster(&n1, "ready", &[]).await;

    // An expired lease: the node serves nothing until it joins again and
    // claims its graphs again.
    assert_eq!(plane.advance(Duration::from_secs(3600)), 1);
    cluster.maintain().await.unwrap();
    assert!(!cluster.has_valid_lease());
    assert_cluster(&n1, "no_lease", &["no_lease"]).await;
    cluster.maintain().await.unwrap();
    assert_cluster(&n1, "ready", &[]).await;
    let (status, _, body) = send(&n1, "GET", &format!("/v1/graphs/{id}"), &[], None).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // A state of `/ready` that is not ready wins; the causes are listed.
    n1.lifecycle.begin_draining();
    assert_eq!(
        probe(&n1, "/ready/cluster").await,
        (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"status": "draining", "reasons": []})
        )
    );
    n1.lifecycle.drained().await;
    assert_eq!(
        probe(&n1, "/ready/cluster").await,
        (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"status": "draining", "reasons": ["no_lease"]})
        )
    );
    // A probe during the drain, not new work.
    let (status, _, _) = send(&n1, "HEAD", "/ready/cluster", &[], None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}
