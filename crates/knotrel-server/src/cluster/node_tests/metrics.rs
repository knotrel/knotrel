//! The cluster metrics (#405) in a node's exposition: every series exists
//! from startup, each one moves with the event it counts, and every label
//! takes its values from a closed set.

use super::*;
use std::collections::{BTreeMap, BTreeSet};

use knotrel_cluster::{EtcdAuthOutcome, EtcdAuthReason, EtcdObserver, EtcdOutcome, EtcdRpc};

use crate::cluster::audit;

/// The `knotrel_cluster_*` samples of `node`'s exposition: name with its
/// labels, as written, to value.
pub(super) async fn scrape(node: &Node) -> BTreeMap<String, f64> {
    let request = Request::builder()
        .uri("/metrics")
        .body(Body::empty())
        .unwrap();
    let response = node.app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), 1 << 22).await.unwrap();
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    text.lines()
        .filter(|line| line.starts_with("knotrel_cluster_"))
        .map(|line| {
            let (series, value) = line.rsplit_once(' ').unwrap();
            (series.to_owned(), value.parse().unwrap())
        })
        .collect()
}

/// The value of `series` (name and labels as exposed), or 0 when absent.
pub(super) fn value(samples: &BTreeMap<String, f64>, series: &str) -> f64 {
    samples.get(series).copied().unwrap_or_default()
}

/// The values each label takes in the samples of `family`.
pub(super) fn label_values(
    samples: &BTreeMap<String, f64>,
    family: &str,
) -> BTreeMap<String, BTreeSet<String>> {
    let mut labels: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let prefix = format!("{family}{{");
    let labelled = samples
        .keys()
        .filter_map(|series| series.strip_prefix(&prefix)?.strip_suffix('}'));
    for inner in labelled {
        for pair in inner.split(',') {
            let (name, value) = pair.split_once('=').unwrap();
            if name != "le" {
                labels
                    .entry(name.to_owned())
                    .or_default()
                    .insert(value.trim_matches('"').to_owned());
            }
        }
    }
    labels
}

pub(super) fn set(values: &[&str]) -> BTreeSet<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

pub(super) fn metrics_node(plane: &MemoryControlPlane, test: &str) -> Node {
    let mut build = build("n1", test);
    build.configure = |config| config.with_metrics_enabled(true);
    build.service(plane)
}

#[tokio::test]
async fn every_cluster_series_exists_from_startup_with_closed_labels() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let node = metrics_node(&plane, "metrics-closed");
    let samples = scrape(&node).await;

    let rpcs: Vec<_> = EtcdRpc::ALL.iter().map(|rpc| rpc.as_str()).collect();
    let outcomes: Vec<_> = EtcdOutcome::ALL.iter().map(|o| o.as_str()).collect();
    let etcd = label_values(&samples, "knotrel_cluster_etcd_requests_total");
    assert_eq!(etcd["rpc"], set(&rpcs));
    assert_eq!(etcd["outcome"], set(&outcomes));
    assert_eq!(etcd.len(), 2, "{etcd:?}");
    let durations = label_values(
        &samples,
        "knotrel_cluster_etcd_request_duration_seconds_count",
    );
    assert_eq!(durations["rpc"], set(&rpcs));
    assert_eq!(durations.len(), 1);
    let claims = label_values(&samples, "knotrel_cluster_claim_duration_seconds_count");
    assert_eq!(claims["outcome"], set(&["success", "conflict", "error"]));
    assert_eq!(claims.len(), 1);
    let renewals = label_values(
        &samples,
        "knotrel_cluster_lease_renewal_duration_seconds_count",
    );
    assert_eq!(renewals["outcome"], set(&["success", "lost", "error"]));
    assert_eq!(renewals.len(), 1);
    assert_eq!(value(&samples, "knotrel_cluster_lease_losses_total"), 0.0);
    assert!(samples.contains_key("knotrel_cluster_lease_losses_total"));
    assert_eq!(value(&samples, "knotrel_cluster_lease_valid"), 0.0);
    assert!(samples.contains_key("knotrel_cluster_lease_valid"));
    let events = label_values(&samples, "knotrel_cluster_audit_events_total");
    let names: Vec<_> = audit::Kind::ALL.iter().map(|kind| kind.as_str()).collect();
    assert_eq!(events["event"], set(&names));
    assert_eq!(events["outcome"], set(&["applied", "refused", "lost"]));
    assert_eq!(events.len(), 2);
    let authentications = label_values(&samples, "knotrel_cluster_etcd_authentications_total");
    let reasons: Vec<_> = EtcdAuthReason::ALL.iter().map(|r| r.as_str()).collect();
    let outcomes: Vec<_> = EtcdAuthOutcome::ALL.iter().map(|o| o.as_str()).collect();
    assert_eq!(authentications["reason"], set(&reasons));
    assert_eq!(authentications["outcome"], set(&outcomes));
    assert_eq!(authentications.len(), 2);
    let probes = label_values(&samples, "knotrel_cluster_etcd_auth_probes_total");
    assert_eq!(
        probes["result"],
        set(&[
            "enabled",
            "migrating",
            "rolled_back",
            "disabled",
            "refused",
            "no_answer"
        ])
    );
    assert_eq!(probes.len(), 1);
    let refusals = label_values(&samples, "knotrel_cluster_internal_tls_refusals_total");
    assert_eq!(refusals["side"], set(&["listener", "client"]));
    let reasons: Vec<_> = crate::internal::Refusal::ALL
        .iter()
        .map(|reason| reason.label())
        .collect();
    assert_eq!(refusals["reason"], set(&reasons));
    assert_eq!(refusals.len(), 2);
    let reloads = label_values(&samples, "knotrel_cluster_internal_tls_reloads_total");
    assert_eq!(reloads["result"], set(&["success", "failure"]));
    assert_eq!(reloads.len(), 1);
    assert_eq!(value(&samples, "knotrel_cluster_etcd_auth_fenced"), 0.0);
    assert!(samples.contains_key("knotrel_cluster_etcd_auth_fenced"));

    let placements = label_values(&samples, "knotrel_cluster_placements_total");
    assert_eq!(placements["operation"], set(&["create", "drain"]));
    let outcomes = [
        "local",
        "remote",
        "no_room",
        "tenant_quota",
        "fallback",
        "error",
    ];
    assert_eq!(placements["outcome"], set(&outcomes));
    assert_eq!(placements.len(), 2);
    let refused = label_values(&samples, "knotrel_cluster_reservation_refusals_total");
    let reasons = ["capacity", "changed", "not_registered", "draining"];
    assert_eq!(refused["reason"], set(&reasons));
    assert_eq!(refused.len(), 1);
    let moves = label_values(&samples, "knotrel_cluster_moves_total");
    let outcomes = ["completed", "refused", "aborted", "copy_failed", "error"];
    assert_eq!(moves["outcome"], set(&outcomes));
    assert_eq!(moves.len(), 1);
    let slots = label_values(&samples, "knotrel_cluster_graph_slots");
    let states = ["graphs", "quarantined", "foreign", "free"];
    assert_eq!(slots["state"], set(&states));
    assert_eq!(slots.len(), 1);
    for (family, label, values) in [
        ("replicated_graphs", "writes", ["accepted", "refused"]),
        ("graph_replicas", "state", ["in_sync", "behind"]),
        ("held_replicas", "state", ["applied", "stored"]),
    ] {
        let labels = label_values(&samples, &format!("knotrel_cluster_{family}"));
        assert_eq!(labels[label], set(&values));
        assert_eq!(labels.len(), 1);
    }

    // Nothing else: every cluster family is listed here, and no series
    // carries a graph, tenant or node identifier.
    let families: BTreeSet<_> = samples
        .keys()
        .map(|series| series.split('{').next().unwrap().to_owned())
        .collect();
    let expected: BTreeSet<String> = [
        "knotrel_cluster_etcd_requests_total",
        "knotrel_cluster_lease_losses_total",
        "knotrel_cluster_lost_acknowledged_writes_total",
        "knotrel_cluster_lease_valid",
        "knotrel_cluster_audit_events_total",
        "knotrel_cluster_etcd_authentications_total",
        "knotrel_cluster_etcd_auth_probes_total",
        "knotrel_cluster_etcd_auth_fenced",
        "knotrel_cluster_excluded",
        "knotrel_cluster_internal_tls_refusals_total",
        "knotrel_cluster_internal_tls_reloads_total",
        "knotrel_cluster_placements_total",
        "knotrel_cluster_reservation_refusals_total",
        "knotrel_cluster_moves_total",
        "knotrel_cluster_graph_slots",
        "knotrel_cluster_replicated_graphs",
        "knotrel_cluster_graph_replicas",
        "knotrel_cluster_held_replicas",
        "knotrel_cluster_replica_lag_records",
        "knotrel_cluster_replica_lag_seconds",
        "knotrel_cluster_blocked_commits",
    ]
    .into_iter()
    .map(str::to_owned)
    .chain(
        [
            "knotrel_cluster_etcd_request_duration_seconds",
            "knotrel_cluster_claim_duration_seconds",
            "knotrel_cluster_lease_renewal_duration_seconds",
        ]
        .into_iter()
        .flat_map(|name| ["_bucket", "_count", "_sum"].map(|end| format!("{name}{end}"))),
    )
    .collect();
    assert_eq!(families, expected);
    // 36 request counters, 9 + 3 + 3 histograms of 15 buckets, a sum and a
    // count each, the two loss counters, the lease gauge, 34 x 3 audit counters,
    // 3 x 4 authentication counters, 6 probe counters, the fence and
    // exclusion gauges, 2 x 9 internal TLS refusal counters and 2 reload
    // counters, 2 x 6 placement counters, 4 reservation refusal counters, 5
    // move counters, 4 slot gauges, 3 x 2 replica gauges, 2 lag gauges
    // and the blocked commits (no layout gauges without etcd, no
    // reservation gauges before the first reading).
    assert_eq!(
        samples.len(),
        36 + (9 + 3 + 3) * 17 + 3 + 102 + 12 + 6 + 2 + 18 + 2 + 12 + 4 + 5 + 4 + 6 + 3
    );
}

#[tokio::test]
async fn claims_renewals_and_lease_losses_are_counted() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let node = metrics_node(&plane, "metrics-counted");
    let cluster = node.cluster();
    cluster.join().await.unwrap();
    let samples = scrape(&node).await;
    assert_eq!(value(&samples, "knotrel_cluster_lease_valid"), 1.0);

    // A creation claims its graph.
    create(&node, json!({})).await;
    let samples = scrape(&node).await;
    let claimed = r#"knotrel_cluster_claim_duration_seconds_count{outcome="success"}"#;
    assert_eq!(value(&samples, claimed), 1.0);

    // A refused claim and an unreachable control plane.
    let tenant = knotrel_runtime::TenantId::local_default();
    let id = graph("g_0123456789abcdef0123456789abcdef");
    node.script.fail(
        "claim",
        ControlPlaneError::Conflict(Conflict::ClaimNotHeld),
        1,
    );
    assert!(cluster.claim(&tenant, &id, Epoch::ZERO).await.is_err());
    node.script
        .fail("claim", ControlPlaneError::Unavailable("down".into()), 1);
    assert!(cluster.claim(&tenant, &id, Epoch::ZERO).await.is_err());
    let samples = scrape(&node).await;
    let count = |outcome: &str| {
        value(
            &samples,
            &format!(r#"knotrel_cluster_claim_duration_seconds_count{{outcome="{outcome}"}}"#),
        )
    };
    assert_eq!(
        (count("success"), count("conflict"), count("error")),
        (1.0, 1.0, 1.0)
    );

    // A renewal, a failed renewal, then the lease is found expired.
    cluster.renew().await.unwrap();
    node.script.fail(
        "keep_alive",
        ControlPlaneError::Unavailable("down".into()),
        1,
    );
    assert!(cluster.renew().await.is_err());
    plane.advance(Duration::from_secs(11));
    cluster.renew().await.unwrap();
    let samples = scrape(&node).await;
    let renewals = |outcome: &str| {
        value(
            &samples,
            &format!(
                r#"knotrel_cluster_lease_renewal_duration_seconds_count{{outcome="{outcome}"}}"#
            ),
        )
    };
    assert_eq!(
        (renewals("success"), renewals("error"), renewals("lost")),
        (1.0, 1.0, 1.0)
    );
    assert_eq!(value(&samples, "knotrel_cluster_lease_losses_total"), 1.0);
    assert_eq!(value(&samples, "knotrel_cluster_lease_valid"), 0.0);

    // Joining again is no loss; the lease is valid again.
    cluster.join().await.unwrap();
    let samples = scrape(&node).await;
    assert_eq!(value(&samples, "knotrel_cluster_lease_losses_total"), 1.0);
    assert_eq!(value(&samples, "knotrel_cluster_lease_valid"), 1.0);
}

#[tokio::test]
async fn etcd_requests_reported_by_the_client_reach_the_exposition() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let node = metrics_node(&plane, "metrics-etcd");
    let telemetry = node.cluster().telemetry();
    telemetry.request(
        EtcdRpc::LeaseKeepAlive,
        EtcdOutcome::NoAnswer,
        Duration::from_secs(4),
    );
    telemetry.request(EtcdRpc::Txn, EtcdOutcome::Success, Duration::from_millis(3));
    let samples = scrape(&node).await;
    let requests = |rpc: &str, outcome: &str| {
        value(
            &samples,
            &format!(r#"knotrel_cluster_etcd_requests_total{{rpc="{rpc}",outcome="{outcome}"}}"#),
        )
    };
    assert_eq!(requests("lease_keepalive", "no_answer"), 1.0);
    assert_eq!(requests("txn", "success"), 1.0);
    assert_eq!(requests("txn", "error"), 0.0);
    let bucket = |rpc: &str, le: &str| {
        value(
            &samples,
            &format!(
                r#"knotrel_cluster_etcd_request_duration_seconds_bucket{{rpc="{rpc}",le="{le}"}}"#
            ),
        )
    };
    assert_eq!(bucket("txn", "0.005"), 1.0);
    assert_eq!(bucket("txn", "0.0025"), 0.0);
    assert_eq!(bucket("lease_keepalive", "5"), 1.0);
    assert_eq!(bucket("lease_keepalive", "2.5"), 0.0);
}

#[tokio::test]
async fn cluster_alert_rules_reference_only_exported_series() {
    let _logs = quiet_logs();
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../examples/observability/prometheus-alerts-cluster.yml"
    );
    let rules = std::fs::read_to_string(path).unwrap();
    let plane = MemoryControlPlane::new();
    let node = metrics_node(&plane, "metrics-alerts");
    node.cluster().read_reservations().await;
    let samples = scrape(&node).await;
    let families: BTreeSet<_> = samples
        .keys()
        .map(|series| series.split('{').next().unwrap())
        .collect();

    // The PromQL expressions: an `expr:` line and its indented continuation.
    let mut exprs: Vec<String> = Vec::new();
    let mut in_block = false;
    for line in rules.lines() {
        let trimmed = line.trim_start();
        if let Some(inline) = trimmed.strip_prefix("expr:") {
            exprs.push(inline.trim().trim_start_matches('|').to_owned());
            in_block = true;
        } else if in_block && line.starts_with("          ") {
            let expr = exprs.last_mut().unwrap();
            expr.push(' ');
            expr.push_str(trimmed);
        } else {
            in_block = false;
        }
    }
    assert_eq!(exprs.len(), 24, "{exprs:#?}");

    let is_ident = |c: char| c.is_ascii_alphanumeric() || c == '_';
    for expr in &exprs {
        let mut names = 0;
        for (start, _) in expr.match_indices("knotrel_") {
            if expr[..start].ends_with(is_ident) {
                continue;
            }
            let name: String = expr[start..].chars().take_while(|c| is_ident(*c)).collect();
            assert!(
                families.contains(name.as_str()),
                "alert rules reference unexported series {name}"
            );
            names += 1;
        }
        assert!(names > 0, "{expr}");
        // Every positive matcher names a label value some series carries.
        let quoted: Vec<usize> = expr.match_indices('"').map(|(at, _)| at).collect();
        assert!(
            quoted.len().is_multiple_of(2),
            "unbalanced quotes in {expr}"
        );
        for &[open, close] in quoted.as_chunks::<2>().0 {
            let before = &expr[..open];
            if before.ends_with("!=") {
                continue;
            }
            assert!(before.ends_with('='), "{expr}");
            let label_start = before[..before.len() - 1]
                .rfind(|c: char| !is_ident(c))
                .map_or(0, |at| at + 1);
            let matcher = &expr[label_start..=close];
            assert!(
                samples.keys().any(|series| series.contains(matcher)),
                "no series carries {matcher}"
            );
        }
    }
}

#[tokio::test]
async fn audit_events_and_authentications_are_counted() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let node = metrics_node(&plane, "metrics-audit");
    let cluster = node.cluster();
    cluster.join().await.unwrap();
    create(&node, json!({})).await;
    let tenant = knotrel_runtime::TenantId::local_default();
    let id = graph("g_0123456789abcdef0123456789abcdef");
    node.script.fail(
        "claim",
        ControlPlaneError::Conflict(Conflict::ClaimNotHeld),
        1,
    );
    assert!(cluster.claim(&tenant, &id, Epoch::ZERO).await.is_err());
    node.script
        .fail("claim", ControlPlaneError::OutcomeUnknown("lost".into()), 1);
    assert!(cluster.claim(&tenant, &id, Epoch::ZERO).await.is_err());
    cluster
        .telemetry()
        .authentication(EtcdAuthReason::StaleToken, EtcdAuthOutcome::Success);

    let samples = scrape(&node).await;
    let events = |event: &str, outcome: &str| {
        value(
            &samples,
            &format!(
                r#"knotrel_cluster_audit_events_total{{event="{event}",outcome="{outcome}"}}"#
            ),
        )
    };
    assert_eq!(events("register", "applied"), 1.0);
    assert_eq!(events("create_place", "applied"), 1.0);
    assert_eq!(events("claim", "applied"), 1.0);
    assert_eq!(events("claim", "refused"), 1.0);
    assert_eq!(events("claim", "lost"), 1.0);
    assert_eq!(events("lease_lost", "lost"), 0.0);
    let stale =
        r#"knotrel_cluster_etcd_authentications_total{reason="stale_token",outcome="success"}"#;
    assert_eq!(value(&samples, stale), 1.0);
}

#[tokio::test]
async fn slots_and_reservations_are_read_from_the_node() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let node = metrics_node(&plane, "metrics-slots");
    let cluster = node.cluster();
    cluster.join().await.unwrap();
    let slots = async |state: &str| {
        let series = format!(r#"knotrel_cluster_graph_slots{{state="{state}"}}"#);
        value(&scrape(&node).await, &series)
    };
    let limit = slots("free").await;
    assert!(limit > 2.0);
    // A graph with persistence none takes no slot.
    create(&node, json!({})).await;
    let id = create(&node, json!({"mode": "durable"})).await;
    create(&node, json!({"mode": "durable"})).await;
    assert_eq!(slots("graphs").await, 2.0);
    assert_eq!(slots("free").await, limit - 2.0);
    let tenant = knotrel_runtime::TenantId::local_default();
    cluster.quarantine_durably(&tenant, &id).await;
    assert_eq!(slots("graphs").await, 1.0);
    assert_eq!(slots("quarantined").await, 1.0);
    assert_eq!(slots("foreign").await, 0.0);
    assert_eq!(slots("free").await, limit - 2.0);

    // The reservations: absent until read, and after a failed reading.
    let count = "knotrel_cluster_reservations";
    let bytes = "knotrel_cluster_reserved_bytes";
    let age = "knotrel_cluster_oldest_reservation_age_seconds";
    assert!(!scrape(&node).await.contains_key(count));
    cluster.read_reservations().await;
    let samples = scrape(&node).await;
    for series in [count, bytes, age] {
        assert_eq!(samples.get(series), Some(&0.0), "{series}");
    }
    let client = plane.connect();
    let registration = client.node(node_id("n1")).await.unwrap().unwrap();
    client
        .create_graph(knotrel_cluster::NewGraph {
            graph: graph("g_0123456789abcdef0123456789abcdef"),
            tenant: TenantId::local_default(),
            record: "{}".into(),
            owner: node_id("n1"),
            creation: None,
            tenant_max_graphs: None,
            reservation: knotrel_cluster::ReservationRequest {
                bytes: 4096,
                registration: registration.revision,
                room: knotrel_cluster::Room::UNBOUNDED,
            },
            replica_set: None,
            now_ms: 0,
        })
        .await
        .unwrap();
    cluster.read_reservations().await;
    let samples = scrape(&node).await;
    assert_eq!(value(&samples, count), 1.0);
    assert_eq!(value(&samples, bytes), 4096.0);
    assert!(value(&samples, age) > 1e9, "made at the Unix epoch");
    node.script.fail(
        "reservations",
        ControlPlaneError::Unavailable("down".into()),
        1,
    );
    cluster.read_reservations().await;
    let samples = scrape(&node).await;
    for series in [count, bytes, age] {
        assert!(!samples.contains_key(series), "{series}");
    }
}
