//! Opt-in Prometheus exposition: configuration, label bounds, scrape
//! availability under saturation, draining and worker failure, and HTTP
//! accounting for completed, timed-out and cancelled requests.

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
use knotrel_core::EngineConfig;
use knotrel_server::{Lifecycle, ServerConfig, router, router_with_config, router_with_lifecycle};
use std::collections::BTreeMap;
use tower::ServiceExt;

const ROUTES: [&str; 13] = [
    "/health",
    "/ready",
    "/metrics",
    "/v1/info",
    "/v1/stats",
    "/v1/operations",
    "/v1/batch",
    "/v1/feeder/session",
    "/v1/feeder/heartbeat",
    "/v1/feeder/import",
    "/v1/feeder/events",
    "/v1/feeder/gap",
    "/v1/feeder/barrier",
];
const METHODS: [&str; 10] = [
    "GET", "HEAD", "POST", "PUT", "DELETE", "CONNECT", "OPTIONS", "TRACE", "PATCH", "other",
];
const STATUS_CLASSES: [&str; 7] = ["1xx", "2xx", "3xx", "4xx", "5xx", "other", "cancelled"];
const READINESS_STATES: [&str; 9] = [
    "unavailable",
    "draining",
    "starting",
    "ready",
    "uninitialized",
    "loading",
    "catching_up",
    "stale",
    "desynchronized",
];

const REJECTION_REASONS: [&str; 5] = [
    "busy",
    "import_capacity",
    "shutting_down",
    "unavailable",
    "tenant_quota",
];
/// `lane` values of the admission gauges, in exposition order.
const LANES: [&str; 4] = ["shared", "feeder_data", "feeder_control", "import"];
/// `lane` values of `requests_rejected_total`: the lanes plus `none`.
const REJECTION_LANES: [&str; 5] = ["shared", "feeder_data", "feeder_control", "import", "none"];
/// Every `(reason, lane)` series of `requests_rejected_total` in
/// source-managed mode; standalone mode lacks the two feeder `busy` series.
const REJECTION_SERIES: [(&str, &str); 7] = [
    ("busy", "shared"),
    ("busy", "feeder_data"),
    ("busy", "feeder_control"),
    ("import_capacity", "import"),
    ("shutting_down", "none"),
    ("unavailable", "none"),
    ("tenant_quota", "none"),
];
const UNCERTAINTY_CAUSES: [&str; 3] = ["request_timeout", "cancelled", "worker_panic"];
const JOB_KINDS: [&str; 9] = [
    "operation",
    "batch",
    "stats",
    "feeder_session",
    "feeder_heartbeat",
    "feeder_events",
    "feeder_gap",
    "feeder_barrier",
    "import_publish",
];
const GRAPH_OPS: [&str; 4] = ["add_node", "link", "cut", "connected"];
const OPERATION_OUTCOMES: [&str; 5] = ["changed", "unchanged", "true", "false", "error"];
const EVENT_RESULTS: [&str; 4] = ["changed", "unchanged", "duplicate", "rejected"];
const FEEDER_REJECTION_CODES: [&str; 20] = [
    "session_required",
    "fenced_feeder_session",
    "lease_expired",
    "invalid_lease_duration",
    "graph_uninitialized",
    "graph_desynchronized",
    "stale_generation",
    "source_mismatch",
    "source_epoch_mismatch",
    "out_of_order_sequence",
    "source_predecessor_mismatch",
    "conflicting_duplicate",
    "unverifiable_duplicate",
    "sequence_exhausted",
    "invalid_request",
    "topology_lifecycle_disabled",
    "event_failed",
    "barrier_position_mismatch",
    "barrier_not_reached",
    "superseded_barrier",
];
const IMPORT_RESULTS: [&str; 5] = [
    "published",
    "payload_rejected",
    "publication_rejected",
    "worker_failed",
    "abandoned",
];
const IMPORT_PHASES: [&str; 3] = ["receive", "prepare", "publish"];
const CATCHUP_KINDS: [&str; 2] = ["initial", "replacement"];
const DESYNC_CAUSES: [&str; 4] = [
    "gap_declared",
    "source_epoch_mismatch",
    "source_predecessor_mismatch",
    "conflicting_duplicate",
];

fn config(capacity: usize) -> ServerConfig {
    ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        EngineConfig::CompactBfs,
        capacity,
    )
    .unwrap()
    .with_metrics_enabled(true)
}

async fn send(app: &Router, method: Method, path: &str, body: &str) -> (StatusCode, String) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_owned()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

const LINK: &str = r#"{"op":"link","source":"1","target":"2"}"#;

#[derive(Debug)]
struct Sample {
    name: String,
    labels: BTreeMap<String, String>,
    value: f64,
}

/// Parses Prometheus text format 0.0.4, panicking on any malformed line.
///
/// Every sample must belong to a family announced by a preceding `# TYPE`
/// line; histogram samples use the `_bucket`, `_sum` and `_count` suffixes.
fn parse(text: &str) -> Vec<Sample> {
    assert!(text.ends_with('\n'), "exposition must end with a newline");
    let mut families: BTreeMap<String, String> = BTreeMap::new();
    let mut samples = Vec::new();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (name, kind) = rest.split_once(' ').expect("TYPE line");
            assert!(
                matches!(kind, "counter" | "gauge" | "histogram"),
                "unexpected type {kind}"
            );
            assert!(name.starts_with("knotrel_"), "unprefixed family {name}");
            assert!(families.insert(name.into(), kind.into()).is_none());
            continue;
        }
        if line.starts_with("# HELP ") {
            assert!(!line.ends_with(".."), "doubled HELP punctuation: {line}");
            continue;
        }
        assert!(!line.starts_with('#'), "unexpected comment {line}");
        let (series, value) = line.rsplit_once(' ').expect("sample line");
        let value: f64 = match value {
            "+Inf" => f64::INFINITY,
            other => other.parse().unwrap_or_else(|_| panic!("value in {line}")),
        };
        let (name, labels) = match series.split_once('{') {
            None => (series.to_owned(), BTreeMap::new()),
            Some((name, rest)) => {
                let body = rest.strip_suffix('}').expect("closing brace");
                let mut labels = BTreeMap::new();
                for pair in body.split(',') {
                    let (key, quoted) = pair.split_once('=').expect("label pair");
                    let value = quoted
                        .strip_prefix('"')
                        .and_then(|v| v.strip_suffix('"'))
                        .expect("quoted label value");
                    assert!(
                        value.chars().all(|c| c.is_ascii_graphic()),
                        "label value {value:?} needs escaping"
                    );
                    assert!(labels.insert(key.to_owned(), value.to_owned()).is_none());
                }
                (name.to_owned(), labels)
            }
        };
        let family = ["_bucket", "_sum", "_count"]
            .iter()
            .find_map(|suffix| {
                name.strip_suffix(suffix)
                    .filter(|base| families.get(*base).map(String::as_str) == Some("histogram"))
            })
            .unwrap_or(&name);
        assert!(families.contains_key(family), "sample {name} without TYPE");
        samples.push(Sample {
            name,
            labels,
            value,
        });
    }
    samples
}

fn value(samples: &[Sample], name: &str, labels: &[(&str, &str)]) -> Option<f64> {
    let wanted: BTreeMap<String, String> = labels
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    samples
        .iter()
        .find(|s| s.name == name && s.labels == wanted)
        .map(|s| s.value)
}

fn requests(samples: &[Sample], route: &str, method: &str, class: &str) -> f64 {
    value(
        samples,
        "knotrel_http_requests_total",
        &[
            ("route", route),
            ("method", method),
            ("status_class", class),
        ],
    )
    .unwrap_or(0.0)
}

fn route_total(samples: &[Sample], route: &str) -> f64 {
    samples
        .iter()
        .filter(|s| {
            s.name == "knotrel_http_requests_total"
                && s.labels.get("route").map(String::as_str) == Some(route)
        })
        .map(|s| s.value)
        .sum()
}

fn duration_count(samples: &[Sample], route: &str) -> f64 {
    value(
        samples,
        "knotrel_http_request_duration_seconds_count",
        &[("route", route)],
    )
    .unwrap_or(0.0)
}

fn readiness(samples: &[Sample]) -> Vec<&str> {
    samples
        .iter()
        .filter(|s| s.name == "knotrel_readiness_state" && s.value == 1.0)
        .map(|s| s.labels["state"].as_str())
        .collect()
}

async fn scrape(app: &Router) -> Vec<Sample> {
    let response = app
        .clone()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/plain; version=0.0.4; charset=utf-8"
    );
    let bytes = to_bytes(response.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    parse(std::str::from_utf8(&bytes).unwrap())
}

#[tokio::test]
async fn metrics_route_is_absent_when_disabled() {
    let disabled =
        ServerConfig::new("127.0.0.1:0".parse().unwrap(), EngineConfig::CompactBfs, 4).unwrap();
    assert!(!disabled.metrics_enabled());
    for app in [
        router(knotrel_core::Graph::new()),
        router_with_config(disabled),
    ] {
        let (status, body) = send(&app, Method::GET, "/metrics", "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(!body.contains("knotrel_"));
    }
}

/// Bucket upper bounds per histogram family, written independently of
/// `metrics.rs` so a mistyped bound fails here.
#[tokio::test]
async fn histogram_bucket_bounds_are_exact() {
    const HTTP: [f64; 15] = [
        0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
    ];
    const PHASE: [f64; 14] = [
        0.00001, 0.00005, 0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0,
    ];
    const CATCHUP: [f64; 13] = [
        0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0, 60.0, 300.0, 600.0, 1800.0, 3600.0,
    ];
    let expected = |family: &str| -> &[f64] {
        match family {
            "knotrel_http_request_duration_seconds" => &HTTP,
            "knotrel_graph_job_queue_seconds"
            | "knotrel_graph_lock_wait_seconds"
            | "knotrel_graph_job_execution_seconds"
            | "knotrel_import_duration_seconds" => &PHASE,
            "knotrel_catchup_duration_seconds" => &CATCHUP,
            other => panic!("unexpected histogram {other}"),
        }
    };
    let app = router_with_config(config(4).with_mode(knotrel_server::ServerMode::SourceManaged));
    send(&app, Method::GET, "/v1/info", "").await;
    let mut seen = BTreeMap::<String, usize>::new();
    let mut series = BTreeMap::<String, Vec<f64>>::new();
    for sample in scrape(&app).await {
        let Some(family) = sample.name.strip_suffix("_bucket") else {
            continue;
        };
        let le = &sample.labels["le"];
        let mut key = family.to_owned();
        for (name, value) in sample.labels.iter().filter(|(name, _)| *name != "le") {
            key.push_str(&format!(",{name}={value}"));
        }
        if le != "+Inf" {
            series.entry(key).or_default().push(le.parse().unwrap());
        } else {
            *seen.entry(family.to_owned()).or_default() += 1;
            series.entry(key).or_default();
        }
    }
    for family in [
        "knotrel_http_request_duration_seconds",
        "knotrel_graph_job_queue_seconds",
        "knotrel_graph_lock_wait_seconds",
        "knotrel_graph_job_execution_seconds",
        "knotrel_import_duration_seconds",
        "knotrel_catchup_duration_seconds",
    ] {
        assert!(
            seen.get(family).is_some_and(|n| *n > 0),
            "no series for {family}"
        );
    }
    for (key, bounds) in &series {
        let family = key.split(',').next().unwrap();
        assert_eq!(bounds.as_slice(), expected(family), "{key}");
    }
}

#[tokio::test]
async fn exposition_is_valid_and_uses_only_bounded_labels() {
    let app = router_with_config(config(4));
    send(&app, Method::POST, "/v1/operations", LINK).await;
    send(&app, Method::GET, "/v1/nodes/12345/neighbors", "").await;
    send(&app, Method::GET, "/v1/info?node=987654", "").await;
    let purge = Method::from_bytes(b"PURGE").unwrap();
    let (status, _) = send(&app, purge.clone(), "/v1/info", "").await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    send(&app, purge, "/no/such/route", "").await;

    let samples = scrape(&app).await;
    let mut feeder_samples = scrape(&router_with_config(
        config(4).with_mode(knotrel_server::ServerMode::SourceManaged),
    ))
    .await;
    feeder_samples.extend(scrape(&app).await);
    for sample in &feeder_samples {
        // The family a sample belongs to, so label domains are checked per
        // family rather than per label name.
        let family = ["_bucket", "_sum", "_count"]
            .iter()
            .find_map(|suffix| sample.name.strip_suffix(suffix))
            .filter(|base| base.ends_with("_seconds"))
            .unwrap_or(&sample.name);
        let family = family.strip_prefix("knotrel_").unwrap_or(family);
        for (key, label) in &sample.labels {
            let allowed: &[&str] = match (family, key.as_str()) {
                ("http_requests_total" | "http_request_duration_seconds", "route") => &ROUTES,
                ("http_requests_total", "method") => &METHODS,
                ("http_requests_total", "status_class") => &STATUS_CLASSES,
                ("readiness_state", "state") => &READINESS_STATES,
                ("requests_rejected_total", "reason") => &REJECTION_REASONS,
                ("requests_rejected_total", "lane") => &REJECTION_LANES,
                ("graph_jobs_outstanding" | "graph_job_capacity", "lane") => &LANES,
                ("requests_outcome_uncertain_total", "cause") => &UNCERTAINTY_CAUSES,
                ("desynchronizations_total", "cause") => &DESYNC_CAUSES,
                ("feeder_rejections_total", "code") => &FEEDER_REJECTION_CODES,
                ("catchup_duration_seconds", "kind") => &CATCHUP_KINDS,
                (
                    "graph_job_queue_seconds"
                    | "graph_lock_wait_seconds"
                    | "graph_job_execution_seconds",
                    "kind",
                ) => &JOB_KINDS,
                ("graph_operations_total", "op") => &GRAPH_OPS,
                ("graph_operations_total", "outcome") => &OPERATION_OUTCOMES,
                ("imports_total", "result") => &IMPORT_RESULTS,
                ("feeder_events_total", "result") => &EVENT_RESULTS,
                ("import_duration_seconds", "phase") => &IMPORT_PHASES,
                (_, "le") if family.ends_with("_seconds") => &[],
                ("build_info", "version" | "engine" | "mode") => &[],
                (family, other) => panic!("unexpected label {other} on {family}"),
            };
            if key == "route" {
                assert!(
                    allowed.contains(&label.as_str()) || label == "unmatched",
                    "route {label}"
                );
            } else if !allowed.is_empty() {
                assert!(allowed.contains(&label.as_str()), "{key}={label}");
            }
        }
    }
    assert_eq!(requests(&samples, "/v1/operations", "POST", "2xx"), 1.0);
    assert_eq!(requests(&samples, "unmatched", "GET", "4xx"), 1.0);
    assert_eq!(requests(&samples, "/v1/info", "GET", "2xx"), 1.0);
    assert_eq!(requests(&samples, "/v1/info", "other", "4xx"), 1.0);
    assert_eq!(requests(&samples, "unmatched", "other", "4xx"), 1.0);
    let text = format!("{samples:?}");
    for raw in ["12345", "987654", "PURGE", "/no/such/route"] {
        assert!(!text.contains(raw), "raw value {raw} leaked into labels");
    }

    assert_eq!(
        value(
            &samples,
            "knotrel_graph_jobs_outstanding",
            &[("lane", "shared")]
        ),
        Some(0.0)
    );
    assert_eq!(
        value(
            &samples,
            "knotrel_graph_job_capacity",
            &[("lane", "shared")]
        ),
        Some(4.0)
    );
    assert_eq!(
        value(&samples, "knotrel_service_unavailable", &[]),
        Some(0.0)
    );
    assert_eq!(readiness(&samples), ["ready"]);
    let states: Vec<_> = samples
        .iter()
        .filter(|s| s.name == "knotrel_readiness_state")
        .map(|s| s.labels["state"].as_str())
        .collect();
    assert_eq!(states, ["unavailable", "draining", "starting", "ready"]);
    let build = value(
        &samples,
        "knotrel_build_info",
        &[
            ("version", env!("CARGO_PKG_VERSION")),
            ("engine", "compact-bfs"),
            ("mode", "standalone"),
        ],
    );
    assert_eq!(build, Some(1.0));
    let buckets = samples
        .iter()
        .filter(|s| {
            s.name == "knotrel_http_request_duration_seconds_bucket"
                && s.labels["route"] == "/v1/operations"
        })
        .count();
    assert_eq!(buckets, 16, "15 explicit buckets plus +Inf");
}

#[tokio::test]
async fn capacity_help_describes_the_admission_permit_limit() {
    let app = router_with_config(config(4));
    let (status, body) = send(&app, Method::GET, "/metrics", "").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body.lines().any(|line| line
            == "# HELP knotrel_graph_job_capacity Admission permit limit of the lane: shared max_pending_jobs, feeder_data KNOTREL_FEEDER_RESERVED_JOBS, feeder_control 2, import 1."),
        "capacity HELP line missing or changed"
    );
}

#[tokio::test]
async fn every_registered_route_is_labelled_with_its_template() {
    let app = router_with_config(config(4).with_mode(knotrel_server::ServerMode::SourceManaged));
    for route in ROUTES {
        send(&app, Method::GET, route, "").await;
    }
    let samples = scrape(&app).await;
    for route in ROUTES {
        assert!(route_total(&samples, route) >= 1.0, "{route} not counted");
    }
    assert_eq!(route_total(&samples, "unmatched"), 0.0);
    let states: Vec<_> = samples
        .iter()
        .filter(|s| s.name == "knotrel_readiness_state")
        .map(|s| s.labels["state"].as_str())
        .collect();
    assert_eq!(states, READINESS_STATES);
    assert_eq!(readiness(&samples), ["uninitialized"]);
}

#[tokio::test]
async fn a_scrape_is_counted_after_it_completes() {
    let app = router_with_config(config(4));
    let first = scrape(&app).await;
    assert_eq!(route_total(&first, "/metrics"), 0.0);
    let second = scrape(&app).await;
    assert_eq!(requests(&second, "/metrics", "GET", "2xx"), 1.0);
    assert_eq!(duration_count(&second, "/metrics"), 1.0);
}

#[tokio::test]
async fn completed_request_is_counted_once_with_duration() {
    let app = router_with_config(config(4));
    let (status, _) = send(&app, Method::POST, "/v1/operations", LINK).await;
    assert_eq!(status, StatusCode::OK);
    let samples = scrape(&app).await;
    assert_eq!(route_total(&samples, "/v1/operations"), 1.0);
    assert_eq!(requests(&samples, "/v1/operations", "POST", "2xx"), 1.0);
    assert_eq!(duration_count(&samples, "/v1/operations"), 1.0);
    let inf = value(
        &samples,
        "knotrel_http_request_duration_seconds_bucket",
        &[("route", "/v1/operations"), ("le", "+Inf")],
    );
    assert_eq!(inf, Some(1.0));
}

#[tokio::test]
async fn scrape_is_served_while_draining() {
    let lifecycle = Lifecycle::new();
    let app = router_with_lifecycle(config(4), lifecycle.clone());
    lifecycle.mark_ready();
    lifecycle.begin_draining();

    let response = app
        .clone()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CONNECTION], "close");
    let (status, body) = send(&app, Method::POST, "/v1/operations", LINK).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.contains("shutting_down"));

    let samples = scrape(&app).await;
    assert_eq!(readiness(&samples), ["draining"]);
    assert_eq!(requests(&samples, "/v1/operations", "POST", "5xx"), 1.0);
}

#[tokio::test]
async fn disabled_metrics_path_is_not_a_probe_while_draining() {
    let lifecycle = Lifecycle::new();
    lifecycle.mark_ready();
    let disabled =
        ServerConfig::new("127.0.0.1:0".parse().unwrap(), EngineConfig::CompactBfs, 4).unwrap();
    let app = router_with_lifecycle(disabled, lifecycle.clone());
    lifecycle.begin_draining();
    let (status, body) = send(&app, Method::GET, "/metrics", "").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.contains("shutting_down"));
}

/// `engine="ett"` and `engine="hdt"` of `knotrel_build_info` are stable label
/// values (stable interfaces, experimental engines; docs/stability.md,
/// "Metrics").
#[tokio::test]
async fn build_info_reports_the_stable_experimental_engine_labels() {
    for (engine, label) in [(EngineConfig::EulerTour, "ett"), (EngineConfig::Hdt, "hdt")] {
        let config = ServerConfig::new("127.0.0.1:0".parse().unwrap(), engine, 4)
            .unwrap()
            .with_metrics_enabled(true);
        let samples = scrape(&router_with_config(config)).await;
        let build = value(
            &samples,
            "knotrel_build_info",
            &[
                ("version", env!("CARGO_PKG_VERSION")),
                ("engine", label),
                ("mode", "standalone"),
            ],
        );
        assert_eq!(build, Some(1.0), "{label}");
    }
}

#[tokio::test]
async fn scrape_reports_starting_before_the_listener_is_ready() {
    let lifecycle = Lifecycle::new();
    let app = router_with_lifecycle(config(4), lifecycle);
    assert_eq!(readiness(&scrape(&app).await), ["starting"]);
}

#[tokio::test]
async fn server_instances_have_isolated_registries() {
    let first = router_with_config(config(4));
    let second = router_with_config(config(7));
    send(&first, Method::POST, "/v1/operations", LINK).await;
    send(&first, Method::POST, "/v1/operations", LINK).await;
    let a = scrape(&first).await;
    let b = scrape(&second).await;
    assert_eq!(route_total(&a, "/v1/operations"), 2.0);
    assert_eq!(route_total(&b, "/v1/operations"), 0.0);
    assert_eq!(
        value(&b, "knotrel_graph_job_capacity", &[("lane", "shared")]),
        Some(7.0)
    );
    let cloned = first.clone();
    assert_eq!(route_total(&scrape(&cloned).await, "/v1/operations"), 2.0);
}

#[cfg(feature = "test-support")]
mod paused {
    use super::*;
    use std::time::Duration;

    async fn wait_idle(lifecycle: &Lifecycle) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while lifecycle.outstanding_jobs() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn scrape_is_served_while_graph_jobs_are_saturated() {
        let lifecycle = Lifecycle::new();
        lifecycle.mark_ready();
        let app = router_with_lifecycle(config(1), lifecycle.clone());
        let mut pause = lifecycle.pause_next_worker();
        let held = tokio::spawn({
            let app = app.clone();
            async move { send(&app, Method::POST, "/v1/operations", LINK).await }
        });
        pause.wait_started().await;

        let (status, body) = send(&app, Method::GET, "/v1/stats", "").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("busy"));
        let samples = scrape(&app).await;
        assert_eq!(
            value(
                &samples,
                "knotrel_graph_jobs_outstanding",
                &[("lane", "shared")]
            ),
            Some(1.0)
        );
        assert_eq!(
            value(
                &samples,
                "knotrel_graph_job_capacity",
                &[("lane", "shared")]
            ),
            Some(1.0)
        );
        assert_eq!(requests(&samples, "/v1/stats", "GET", "5xx"), 1.0);
        assert_eq!(route_total(&samples, "/v1/operations"), 0.0);

        pause.release();
        assert_eq!(held.await.unwrap().0, StatusCode::OK);
        let samples = scrape(&app).await;
        assert_eq!(requests(&samples, "/v1/operations", "POST", "2xx"), 1.0);
        assert_eq!(
            value(
                &samples,
                "knotrel_graph_jobs_outstanding",
                &[("lane", "shared")]
            ),
            Some(0.0)
        );
    }

    #[tokio::test]
    async fn scrape_reports_worker_failure_as_unavailable() {
        let lifecycle = Lifecycle::new();
        lifecycle.mark_ready();
        let app = router_with_lifecycle(config(4), lifecycle.clone());
        let mut pause = lifecycle.pause_next_worker();
        let failed = tokio::spawn({
            let app = app.clone();
            async move { send(&app, Method::POST, "/v1/operations", LINK).await }
        });
        pause.wait_started().await;
        pause.panic_on_release();
        assert_eq!(failed.await.unwrap().0, StatusCode::SERVICE_UNAVAILABLE);
        wait_idle(&lifecycle).await;

        let samples = scrape(&app).await;
        assert_eq!(
            value(&samples, "knotrel_service_unavailable", &[]),
            Some(1.0)
        );
        assert_eq!(readiness(&samples), ["unavailable"]);
        assert_eq!(requests(&samples, "/v1/operations", "POST", "5xx"), 1.0);
    }

    fn unavailable_rejections(samples: &[Sample]) -> Option<f64> {
        value(
            samples,
            "knotrel_requests_rejected_total",
            &[("reason", "unavailable"), ("lane", "none")],
        )
    }

    /// A job admitted before another worker failed is rejected as
    /// `unavailable` when it reaches the graph, and counted once.
    #[tokio::test]
    async fn queued_graph_job_after_worker_failure_is_an_unavailable_rejection() {
        let lifecycle = Lifecycle::new();
        lifecycle.mark_ready();
        let app = router_with_lifecycle(config(4), lifecycle.clone());
        let mut queued_pause = lifecycle.pause_next_worker();
        let queued = tokio::spawn({
            let app = app.clone();
            async move { send(&app, Method::POST, "/v1/operations", LINK).await }
        });
        queued_pause.wait_started().await;

        let mut failing_pause = lifecycle.pause_next_worker();
        let failing = tokio::spawn({
            let app = app.clone();
            async move { send(&app, Method::POST, "/v1/operations", LINK).await }
        });
        failing_pause.wait_started().await;
        failing_pause.panic_on_release();
        assert_eq!(failing.await.unwrap().0, StatusCode::SERVICE_UNAVAILABLE);

        queued_pause.release();
        assert_eq!(queued.await.unwrap().0, StatusCode::SERVICE_UNAVAILABLE);
        wait_idle(&lifecycle).await;
        assert_eq!(unavailable_rejections(&scrape(&app).await), Some(1.0));
    }

    /// The feeder counterpart: a feeder worker that panics fails the service,
    /// and a feeder batch admitted before that is rejected as `unavailable`.
    #[tokio::test]
    async fn queued_feeder_batch_after_feeder_worker_failure_is_an_unavailable_rejection() {
        use super::graph_counts::{bootstrap, event, events, feeder, source_managed};

        let lifecycle = Lifecycle::new();
        lifecycle.mark_ready();
        let app = router_with_lifecycle(source_managed(), lifecycle.clone());
        let instance = bootstrap(&app, &["1", "2"], &[]).await;
        let batch = |seq: u64| {
            events(
                &instance,
                1,
                serde_json::json!([event(
                    seq,
                    serde_json::json!({"op": "link", "source": "1", "target": "2"})
                )]),
            )
        };

        let mut queued_pause = lifecycle.pause_next_worker();
        let queued = tokio::spawn({
            let (app, instance, body) = (app.clone(), instance.clone(), batch(1));
            async move { feeder(&app, &instance, "/v1/feeder/events", None, body).await }
        });
        queued_pause.wait_started().await;

        let mut failing_pause = lifecycle.pause_next_worker();
        let failing = tokio::spawn({
            let (app, instance, body) = (app.clone(), instance.clone(), batch(1));
            async move { feeder(&app, &instance, "/v1/feeder/events", None, body).await }
        });
        failing_pause.wait_started().await;
        failing_pause.panic_on_release();
        let (status, body) = failing.await.unwrap();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");

        queued_pause.release();
        let (status, body) = queued.await.unwrap();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        wait_idle(&lifecycle).await;
        let samples = scrape(&app).await;
        assert_eq!(unavailable_rejections(&samples), Some(1.0));
        assert_eq!(
            value(&samples, "knotrel_service_unavailable", &[]),
            Some(1.0)
        );
    }

    #[tokio::test]
    async fn timed_out_request_is_completed_while_its_worker_stays_outstanding() {
        let lifecycle = Lifecycle::new();
        lifecycle.mark_ready();
        let app = router_with_lifecycle(
            config(4)
                .with_request_timeout(Duration::from_millis(50))
                .unwrap(),
            lifecycle.clone(),
        );
        let mut pause = lifecycle.pause_next_worker();
        let (status, body) = send(&app, Method::POST, "/v1/operations", LINK).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("request_timeout"));
        pause.wait_started().await;

        let samples = scrape(&app).await;
        assert_eq!(requests(&samples, "/v1/operations", "POST", "5xx"), 1.0);
        assert_eq!(route_total(&samples, "/v1/operations"), 1.0);
        assert_eq!(duration_count(&samples, "/v1/operations"), 1.0);
        assert_eq!(
            value(
                &samples,
                "knotrel_graph_jobs_outstanding",
                &[("lane", "shared")]
            ),
            Some(1.0)
        );

        pause.release();
        wait_idle(&lifecycle).await;
        let samples = scrape(&app).await;
        assert_eq!(route_total(&samples, "/v1/operations"), 1.0);
        assert_eq!(duration_count(&samples, "/v1/operations"), 1.0);
        assert_eq!(
            value(
                &samples,
                "knotrel_graph_jobs_outstanding",
                &[("lane", "shared")]
            ),
            Some(0.0)
        );
    }

    #[tokio::test]
    async fn cancelled_request_future_is_counted_once_without_a_status() {
        let lifecycle = Lifecycle::new();
        lifecycle.mark_ready();
        let app = router_with_lifecycle(config(4), lifecycle.clone());
        let mut pause = lifecycle.pause_next_worker();
        let request = tokio::spawn({
            let app = app.clone();
            async move { send(&app, Method::POST, "/v1/operations", LINK).await }
        });
        pause.wait_started().await;
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());

        let samples = scrape(&app).await;
        assert_eq!(
            requests(&samples, "/v1/operations", "POST", "cancelled"),
            1.0
        );
        assert_eq!(route_total(&samples, "/v1/operations"), 1.0);
        assert_eq!(duration_count(&samples, "/v1/operations"), 0.0);
        assert_eq!(
            value(
                &samples,
                "knotrel_graph_jobs_outstanding",
                &[("lane", "shared")]
            ),
            Some(1.0)
        );

        pause.release();
        wait_idle(&lifecycle).await;
        let samples = scrape(&app).await;
        assert_eq!(route_total(&samples, "/v1/operations"), 1.0);
        assert_eq!(
            requests(&samples, "/v1/operations", "POST", "cancelled"),
            1.0
        );
        assert_eq!(
            value(
                &samples,
                "knotrel_graph_jobs_outstanding",
                &[("lane", "shared")]
            ),
            Some(0.0)
        );
    }
}

mod outcomes {
    use super::*;

    const REJECTED: &str = "knotrel_requests_rejected_total";
    const UNCERTAIN: &str = "knotrel_requests_outcome_uncertain_total";

    /// Asserts every rejection and uncertainty series, treating unlisted ones
    /// as zero. A rejection key is `reason:lane`, or a bare reason for its
    /// only lane in standalone mode (`busy` is `busy:shared`).
    fn assert_outcomes(samples: &[Sample], nonzero: &[(&str, f64)]) {
        let expected = |key: &str| {
            nonzero
                .iter()
                .find(|(k, _)| *k == key)
                .map_or(0.0, |(_, v)| *v)
        };
        let mut seen = 0;
        for (reason, lane) in REJECTION_SERIES {
            let Some(actual) = value(samples, REJECTED, &[("reason", reason), ("lane", lane)])
            else {
                assert!(
                    reason == "busy" && lane.starts_with("feeder_"),
                    "missing {REJECTED}{{reason={reason},lane={lane}}}"
                );
                continue;
            };
            seen += 1;
            let key = format!("{reason}:{lane}");
            let only_lane = REJECTION_SERIES
                .iter()
                .filter(|(r, _)| *r == reason)
                .count()
                == 1
                || lane == "shared";
            let wanted = if only_lane {
                expected(&key) + expected(reason)
            } else {
                expected(&key)
            };
            assert_eq!(actual, wanted, "rejected {key}");
        }
        let total = samples.iter().filter(|s| s.name == REJECTED).count();
        assert_eq!(total, seen, "unexpected {REJECTED} series");
        for cause in UNCERTAINTY_CAUSES {
            let actual = value(samples, UNCERTAIN, &[("cause", cause)])
                .unwrap_or_else(|| panic!("missing {UNCERTAIN}{{cause={cause}}}"));
            assert_eq!(actual, expected(cause), "uncertain cause={cause}");
        }
    }

    #[tokio::test]
    async fn outcome_series_exist_at_zero_in_both_modes() {
        for config in [
            config(4),
            config(4).with_mode(knotrel_server::ServerMode::SourceManaged),
        ] {
            let app = router_with_config(config);
            let text = send(&app, Method::GET, "/metrics", "").await.1;
            assert!(text.contains(&format!("# TYPE {REJECTED} counter")));
            assert!(text.contains(&format!("# TYPE {UNCERTAIN} counter")));
            assert_outcomes(&scrape(&app).await, &[]);
        }
    }

    #[tokio::test]
    async fn shutdown_rejection_is_counted_once_and_probes_are_not() {
        let lifecycle = Lifecycle::new();
        lifecycle.mark_ready();
        let app = router_with_lifecycle(config(4), lifecycle.clone());
        lifecycle.begin_draining();
        let (status, body) = send(&app, Method::POST, "/v1/operations", LINK).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("shutting_down"));
        send(&app, Method::GET, "/ready", "").await;
        send(&app, Method::GET, "/health", "").await;
        assert_outcomes(&scrape(&app).await, &[("shutting_down", 1.0)]);
    }

    #[tokio::test]
    async fn validation_and_domain_errors_are_not_rejections() {
        let app = router_with_config(config(4));
        let (status, _) = send(&app, Method::POST, "/v1/operations", "{").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let cut = r#"{"operations":[{"op":"cut","source":"1","target":"2"},{"op":"connected","source":"1","target":"2"}]}"#;
        let (status, _) = send(&app, Method::POST, "/v1/batch", cut).await;
        assert_eq!(status, StatusCode::OK);
        assert_outcomes(&scrape(&app).await, &[]);
    }

    #[tokio::test]
    async fn server_instances_count_outcomes_independently() {
        let draining = Lifecycle::new();
        draining.mark_ready();
        let first = router_with_lifecycle(config(4), draining.clone());
        let ready = Lifecycle::new();
        ready.mark_ready();
        let second = router_with_lifecycle(config(4), ready);
        draining.begin_draining();
        send(&first, Method::POST, "/v1/operations", LINK).await;
        send(&second, Method::POST, "/v1/operations", LINK).await;
        assert_outcomes(&scrape(&first).await, &[("shutting_down", 1.0)]);
        assert_outcomes(&scrape(&second).await, &[]);
    }

    #[cfg(feature = "test-support")]
    mod paused {
        use super::*;
        use std::time::Duration;

        const CONNECTED: &str = r#"{"op":"connected","source":"1","target":"2"}"#;

        async fn wait_idle(lifecycle: &Lifecycle) {
            tokio::time::timeout(Duration::from_secs(5), async {
                while lifecycle.outstanding_jobs() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }

        fn source_managed(capacity: usize) -> ServerConfig {
            config(capacity).with_mode(knotrel_server::ServerMode::SourceManaged)
        }

        fn timed(capacity: usize) -> ServerConfig {
            config(capacity)
                .with_request_timeout(Duration::from_millis(50))
                .unwrap()
        }

        async fn instance_id(app: &Router) -> String {
            let (_, body) = send(app, Method::GET, "/v1/info", "").await;
            let info: serde_json::Value = serde_json::from_str(&body).unwrap();
            info["instance_id"].as_str().unwrap().to_owned()
        }

        async fn send_feeder(
            app: &Router,
            instance: &str,
            path: &str,
            body: String,
        ) -> (StatusCode, String) {
            let response = app
                .clone()
                .oneshot(
                    Request::post(path)
                        .header(header::CONTENT_TYPE, "application/json")
                        .header("x-knotrel-instance-id", instance)
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = response.status();
            let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
            (status, String::from_utf8(bytes.to_vec()).unwrap())
        }

        fn gap_body(instance: &str) -> String {
            serde_json::json!({
                "instance_id": instance,
                "graph_id": "default",
                "generation": 1,
                "feeder_session_id": "s",
                "feeder_epoch": 1,
                "failed_delivery_sequence": 1,
            })
            .to_string()
        }

        #[tokio::test]
        async fn busy_rejection_is_counted_once_through_service_and_api_layers() {
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            let app = router_with_lifecycle(config(1), lifecycle.clone());
            let mut pause = lifecycle.pause_next_worker();
            let held = tokio::spawn({
                let app = app.clone();
                async move { send(&app, Method::POST, "/v1/operations", LINK).await }
            });
            pause.wait_started().await;

            let (status, body) = send(
                &app,
                Method::POST,
                "/v1/batch",
                &format!(r#"{{"operations":[{LINK}]}}"#),
            )
            .await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(body.contains("\"busy\""));
            assert_outcomes(&scrape(&app).await, &[("busy", 1.0)]);

            pause.release();
            assert_eq!(held.await.unwrap().0, StatusCode::OK);
            wait_idle(&lifecycle).await;
            assert_outcomes(&scrape(&app).await, &[("busy", 1.0)]);
        }

        #[tokio::test]
        async fn feeder_admission_rejection_answers_busy_and_counts_busy() {
            // The feeder data lane has one permit; a paused feeder job holds it.
            // (A query holding the shared permits can no longer refuse feeder
            // requests: they have their own lane.)
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            let config = source_managed(1).with_feeder_reserved_jobs(1).unwrap();
            let app = router_with_lifecycle(config, lifecycle.clone());
            let instance = instance_id(&app).await;
            let mut pause = lifecycle.pause_next_worker();
            let held = tokio::spawn({
                let app = app.clone();
                let instance = instance.clone();
                async move { send_feeder(&app, &instance, "/v1/feeder/gap", gap_body(&instance)).await }
            });
            pause.wait_started().await;

            let (status, body) =
                send_feeder(&app, &instance, "/v1/feeder/gap", gap_body(&instance)).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(body.contains("\"busy\""), "{body}");
            assert!(!body.contains("import_in_progress"), "{body}");
            assert_outcomes(&scrape(&app).await, &[("busy:feeder_data", 1.0)]);

            pause.release();
            // The held job ran to its own outcome; only the admission is tested.
            let _ = held.await.unwrap();
        }

        #[tokio::test]
        async fn import_permit_rejection_is_counted_as_import_capacity() {
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            let app = router_with_lifecycle(source_managed(4), lifecycle.clone());
            let instance = instance_id(&app).await;
            let mut pause = lifecycle.pause_next_worker();
            let held = tokio::spawn({
                let app = app.clone();
                let instance = instance.clone();
                async move { send_feeder(&app, &instance, "/v1/feeder/import", "{}".into()).await }
            });
            pause.wait_started().await;

            let (status, body) =
                send_feeder(&app, &instance, "/v1/feeder/import", "{}".into()).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(body.contains("import_in_progress"), "{body}");
            assert_outcomes(&scrape(&app).await, &[("import_capacity", 1.0)]);

            pause.release();
            assert_eq!(held.await.unwrap().0, StatusCode::UNPROCESSABLE_ENTITY);
            wait_idle(&lifecycle).await;
            assert_outcomes(&scrape(&app).await, &[("import_capacity", 1.0)]);
        }

        #[tokio::test]
        async fn timeout_with_outstanding_worker_then_success_counts_one_observation() {
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            let app = router_with_lifecycle(timed(4), lifecycle.clone());
            let mut pause = lifecycle.pause_next_worker();
            let (status, body) = send(&app, Method::POST, "/v1/operations", LINK).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(body.contains("request_timeout"));
            pause.wait_started().await;
            assert_outcomes(&scrape(&app).await, &[("request_timeout", 1.0)]);

            pause.release();
            wait_idle(&lifecycle).await;
            let samples = scrape(&app).await;
            assert_outcomes(&samples, &[("request_timeout", 1.0)]);
            assert_eq!(
                value(&samples, "knotrel_service_unavailable", &[]),
                Some(0.0)
            );
        }

        #[tokio::test]
        async fn worker_panic_after_caller_cancellation_is_counted() {
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            let app = router_with_lifecycle(config(4), lifecycle.clone());
            let mut pause = lifecycle.pause_next_worker();
            let request = tokio::spawn({
                let app = app.clone();
                async move { send(&app, Method::POST, "/v1/operations", LINK).await }
            });
            pause.wait_started().await;
            request.abort();
            assert!(request.await.unwrap_err().is_cancelled());
            assert_outcomes(&scrape(&app).await, &[("cancelled", 1.0)]);

            pause.panic_on_release();
            wait_idle(&lifecycle).await;
            assert_outcomes(
                &scrape(&app).await,
                &[("cancelled", 1.0), ("worker_panic", 1.0)],
            );
        }

        #[tokio::test]
        async fn timeout_followed_by_worker_panic_counts_two_observations() {
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            let app = router_with_lifecycle(timed(4), lifecycle.clone());
            let mut pause = lifecycle.pause_next_worker();
            let (status, _) = send(&app, Method::POST, "/v1/operations", LINK).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            pause.wait_started().await;
            pause.panic_on_release();
            wait_idle(&lifecycle).await;
            assert_outcomes(
                &scrape(&app).await,
                &[("request_timeout", 1.0), ("worker_panic", 1.0)],
            );
        }

        #[tokio::test]
        async fn read_only_timeout_and_cancellation_are_not_uncertain() {
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            let app = router_with_lifecycle(timed(4), lifecycle.clone());
            let mut pause = lifecycle.pause_next_worker();
            let (status, body) = send(&app, Method::GET, "/v1/stats", "").await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(body.contains("request_timeout"));
            pause.wait_started().await;
            pause.release();
            wait_idle(&lifecycle).await;

            let mut pause = lifecycle.pause_next_worker();
            let request = tokio::spawn({
                let app = app.clone();
                async move { send(&app, Method::POST, "/v1/operations", CONNECTED).await }
            });
            pause.wait_started().await;
            request.abort();
            assert!(request.await.unwrap_err().is_cancelled());
            pause.release();
            wait_idle(&lifecycle).await;

            let samples = scrape(&app).await;
            assert_outcomes(&samples, &[]);
            assert_eq!(
                requests(&samples, "/v1/operations", "POST", "cancelled"),
                1.0
            );
        }

        #[tokio::test]
        async fn worker_panic_is_not_a_rejection_but_later_refusals_are() {
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            let app = router_with_lifecycle(config(4), lifecycle.clone());
            let mut pause = lifecycle.pause_next_worker();
            let failed = tokio::spawn({
                let app = app.clone();
                async move { send(&app, Method::POST, "/v1/operations", LINK).await }
            });
            pause.wait_started().await;
            pause.panic_on_release();
            let (status, body) = failed.await.unwrap();
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(body.contains("\"unavailable\""));
            wait_idle(&lifecycle).await;
            assert_outcomes(&scrape(&app).await, &[("worker_panic", 1.0)]);

            let (status, body) = send(&app, Method::POST, "/v1/operations", LINK).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(body.contains("\"unavailable\""));
            send(&app, Method::GET, "/v1/stats", "").await;
            assert_outcomes(
                &scrape(&app).await,
                &[("worker_panic", 1.0), ("unavailable", 2.0)],
            );
        }

        #[tokio::test]
        async fn read_only_panic_then_feeder_refusal_is_counted_once() {
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            let app = router_with_lifecycle(source_managed(4), lifecycle.clone());
            let instance = instance_id(&app).await;
            let mut pause = lifecycle.pause_next_worker();
            let failed = tokio::spawn({
                let app = app.clone();
                async move { send(&app, Method::GET, "/v1/stats", "").await }
            });
            pause.wait_started().await;
            pause.panic_on_release();
            assert_eq!(failed.await.unwrap().0, StatusCode::SERVICE_UNAVAILABLE);
            wait_idle(&lifecycle).await;
            let samples = scrape(&app).await;
            assert_outcomes(&samples, &[]);
            assert_eq!(
                value(&samples, "knotrel_service_unavailable", &[]),
                Some(1.0)
            );

            let (status, body) =
                send_feeder(&app, &instance, "/v1/feeder/gap", gap_body(&instance)).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(body.contains("\"unavailable\""), "{body}");
            assert_outcomes(&scrape(&app).await, &[("unavailable", 1.0)]);
        }
    }
}

mod graph_counts {
    use super::*;

    const NODES: &str = "knotrel_graph_nodes";
    const EDGES: &str = "knotrel_graph_edges";

    fn counts(samples: &[Sample]) -> (f64, f64) {
        (
            value(samples, NODES, &[]).unwrap_or_else(|| panic!("missing {NODES}")),
            value(samples, EDGES, &[]).unwrap_or_else(|| panic!("missing {EDGES}")),
        )
    }

    async fn op(app: &Router, body: &str) -> StatusCode {
        send(app, Method::POST, "/v1/operations", body).await.0
    }

    pub(super) fn source_managed() -> ServerConfig {
        config(4).with_mode(knotrel_server::ServerMode::SourceManaged)
    }

    pub(super) async fn instance_id(app: &Router) -> String {
        let (_, body) = send(app, Method::GET, "/v1/info", "").await;
        let info: serde_json::Value = serde_json::from_str(&body).unwrap();
        info["instance_id"].as_str().unwrap().to_owned()
    }

    pub(super) async fn feeder(
        app: &Router,
        instance: &str,
        path: &str,
        if_match: Option<&str>,
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        let mut request = Request::post(path)
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-knotrel-instance-id", instance);
        if let Some(etag) = if_match {
            request = request.header(header::IF_MATCH, etag);
        }
        let response = app
            .clone()
            .oneshot(request.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    pub(super) fn import(
        instance: &str,
        mode: &str,
        position: &str,
        nodes: &[&str],
        edges: &[(&str, &str)],
    ) -> serde_json::Value {
        let edges: Vec<_> = edges
            .iter()
            .map(|(s, t)| serde_json::json!({"source": s, "target": t}))
            .collect();
        serde_json::json!({
            "mode": mode,
            "instance_id": instance,
            "graph_id": "default",
            "source_id": "pg-1",
            "source_epoch": "ep-1",
            "source_position": position,
            "feeder_session_id": "s",
            "feeder_epoch": 1,
            "nodes": nodes,
            "edges": edges,
        })
    }

    pub(super) fn events(
        instance: &str,
        generation: u64,
        events: serde_json::Value,
    ) -> serde_json::Value {
        serde_json::json!({
            "instance_id": instance,
            "graph_id": "default",
            "generation": generation,
            "feeder_session_id": "s",
            "feeder_epoch": 1,
            "source_id": "pg-1",
            "source_epoch": "ep-1",
            "events": events,
        })
    }

    pub(super) fn event(seq: u64, fields: serde_json::Value) -> serde_json::Value {
        let mut event = serde_json::json!({
            "event_id": format!("e-{seq}"),
            "delivery_sequence": seq,
            "prev_delivery_sequence": seq - 1,
            "source_position": format!("p-{seq}"),
            "prev_source_position": format!("p-{}", seq - 1),
        });
        event
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        event
    }

    /// Registers the session and publishes a create-only baseline at `p-0`.
    pub(super) async fn bootstrap(app: &Router, nodes: &[&str], edges: &[(&str, &str)]) -> String {
        let instance = instance_id(app).await;
        let session = serde_json::json!({
            "instance_id": instance,
            "feeder_session_id": "s",
            "feeder_epoch": 1,
            "lease_duration_ms": 60_000,
        });
        let (status, body) = feeder(app, &instance, "/v1/feeder/session", None, session).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let body = import(&instance, "create_only", "p-0", nodes, edges);
        let (status, body) = feeder(app, &instance, "/v1/feeder/import", None, body).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        instance
    }

    #[tokio::test]
    async fn fresh_server_reports_an_empty_graph_in_both_modes() {
        for config in [config(4), source_managed()] {
            let app = router_with_config(config);
            let text = send(&app, Method::GET, "/metrics", "").await.1;
            assert!(text.contains(&format!("# TYPE {NODES} gauge")), "{text}");
            assert!(text.contains(&format!("# TYPE {EDGES} gauge")), "{text}");
            assert_eq!(counts(&scrape(&app).await), (0.0, 0.0));
        }
    }

    #[tokio::test]
    async fn effective_operations_change_counts_and_no_ops_do_not() {
        let app = router_with_config(config(4));
        let add = r#"{"op":"add_node","node":"1"}"#;
        let cut = r#"{"op":"cut","source":"1","target":"2"}"#;
        let connected = r#"{"op":"connected","source":"1","target":"2"}"#;
        let steps = [
            (add, (1.0, 0.0)),
            (add, (1.0, 0.0)),
            (LINK, (2.0, 1.0)),
            (LINK, (2.0, 1.0)),
            (connected, (2.0, 1.0)),
            (cut, (2.0, 0.0)),
            (cut, (2.0, 0.0)),
        ];
        for (body, expected) in steps {
            assert_eq!(op(&app, body).await, StatusCode::OK, "{body}");
            assert_eq!(counts(&scrape(&app).await), expected, "after {body}");
        }
        send(&app, Method::GET, "/v1/stats", "").await;
        assert_eq!(counts(&scrape(&app).await), (2.0, 0.0));
    }

    #[tokio::test]
    async fn legacy_batch_keeps_successful_operations_around_a_domain_error() {
        let app = router_with_config(config(4));
        let batch = r#"{"operations":[
            {"op":"link","source":"1","target":"2"},
            {"op":"link","source":"3","target":"3"},
            {"op":"add_node","node":"4"}
        ]}"#;
        let (status, body) = send(&app, Method::POST, "/v1/batch", batch).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("self_loop"), "{body}");
        assert_eq!(counts(&scrape(&app).await), (3.0, 1.0));
    }

    #[tokio::test]
    async fn feeder_events_publish_effective_changes_and_partial_prefixes() {
        let app = router_with_config(source_managed());
        let instance = bootstrap(&app, &["1", "2", "3"], &[("1", "2")]).await;
        assert_eq!(counts(&scrape(&app).await), (3.0, 1.0));

        let first = serde_json::json!([
            event(
                1,
                serde_json::json!({"op": "link", "source": "2", "target": "3"})
            ),
            event(2, serde_json::json!({"op": "progress"})),
        ]);
        let body = events(&instance, 1, first.clone());
        let (status, reply) = feeder(&app, &instance, "/v1/feeder/events", None, body).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        assert_eq!(counts(&scrape(&app).await), (3.0, 2.0));

        let body = events(&instance, 1, first);
        let (status, reply) = feeder(&app, &instance, "/v1/feeder/events", None, body).await;
        assert_eq!(status, StatusCode::OK, "duplicate: {reply}");
        assert_eq!(counts(&scrape(&app).await), (3.0, 2.0));

        let partial = serde_json::json!([
            event(
                3,
                serde_json::json!({"op": "cut", "source": "1", "target": "2"})
            ),
            event(4, serde_json::json!({"op": "add_node", "node": "9"})),
            event(
                5,
                serde_json::json!({"op": "link", "source": "3", "target": "3"})
            ),
        ]);
        let body = events(&instance, 1, partial);
        let (status, reply) = feeder(&app, &instance, "/v1/feeder/events", None, body).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{reply}");
        assert_eq!(reply["result"], "partial_failure");
        assert_eq!(reply["applied_delivery_sequence"], 4);
        assert_eq!(counts(&scrape(&app).await), (4.0, 1.0));
    }

    #[tokio::test]
    async fn only_a_published_replacement_import_changes_counts() {
        let app = router_with_config(source_managed());
        let instance = bootstrap(&app, &["1", "2"], &[("1", "2")]).await;
        assert_eq!(counts(&scrape(&app).await), (2.0, 1.0));

        let candidate = import(
            &instance,
            "replace",
            "p-9",
            &["10", "20", "30", "40"],
            &[("10", "20"), ("20", "30")],
        );
        let (status, reply) = feeder(
            &app,
            &instance,
            "/v1/feeder/import",
            Some("\"1.0.wrong\""),
            candidate.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{reply}");
        assert_eq!(counts(&scrape(&app).await), (2.0, 1.0));

        let (status, reply) = feeder(
            &app,
            &instance,
            "/v1/feeder/import",
            Some("\"1.0.p-0\""),
            candidate,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{reply}");
        assert_eq!(
            (reply["node_count"].clone(), reply["edge_count"].clone()),
            (4.into(), 2.into())
        );
        assert_eq!(counts(&scrape(&app).await), (4.0, 2.0));
    }

    #[tokio::test]
    async fn server_instances_report_their_own_graph() {
        let first = router_with_config(config(4));
        let second = router_with_config(config(4));
        assert_eq!(op(&first, LINK).await, StatusCode::OK);
        assert_eq!(counts(&scrape(&first).await), (2.0, 1.0));
        assert_eq!(counts(&scrape(&second).await), (0.0, 0.0));
    }

    #[cfg(feature = "test-support")]
    mod paused {
        use super::*;
        use std::time::Duration;

        async fn wait_idle(lifecycle: &Lifecycle) {
            tokio::time::timeout(Duration::from_secs(5), async {
                while lifecycle.outstanding_jobs() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }

        #[tokio::test]
        async fn worker_finishing_after_its_caller_timed_out_publishes_counts() {
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            let timed = config(4)
                .with_request_timeout(Duration::from_millis(50))
                .unwrap();
            let app = router_with_lifecycle(timed, lifecycle.clone());
            let mut pause = lifecycle.pause_next_worker();
            let (status, body) = send(&app, Method::POST, "/v1/operations", LINK).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(body.contains("request_timeout"), "{body}");
            pause.wait_started().await;
            assert_eq!(counts(&scrape(&app).await), (0.0, 0.0));

            pause.release();
            wait_idle(&lifecycle).await;
            assert_eq!(counts(&scrape(&app).await), (2.0, 1.0));
        }

        #[tokio::test]
        async fn worker_finishing_after_its_caller_was_cancelled_publishes_counts() {
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            let app = router_with_lifecycle(config(4), lifecycle.clone());
            let mut pause = lifecycle.pause_next_worker();
            let caller = tokio::spawn({
                let app = app.clone();
                async move { op(&app, LINK).await }
            });
            pause.wait_started().await;
            caller.abort();
            assert!(caller.await.unwrap_err().is_cancelled());
            assert_eq!(counts(&scrape(&app).await), (0.0, 0.0));

            pause.release();
            wait_idle(&lifecycle).await;
            assert_eq!(counts(&scrape(&app).await), (2.0, 1.0));
        }
    }
}

mod job_timing {
    use super::graph_counts::{bootstrap, event, events, feeder, import, source_managed};
    use super::*;

    const PHASES: [&str; 3] = [
        "knotrel_graph_job_queue_seconds",
        "knotrel_graph_lock_wait_seconds",
        "knotrel_graph_job_execution_seconds",
    ];
    const STANDALONE_KINDS: [&str; 3] = ["operation", "batch", "stats"];

    /// Observation count of the queue, lock-wait and execution histograms
    /// for `kind`, or `None` where the series does not exist.
    fn phases(samples: &[Sample], kind: &str) -> [Option<f64>; 3] {
        PHASES.map(|phase| value(samples, &format!("{phase}_count"), &[("kind", kind)]))
    }

    fn all(count: f64) -> [Option<f64>; 3] {
        [Some(count); 3]
    }

    #[cfg(feature = "test-support")]
    fn queue_only(count: f64) -> [Option<f64>; 3] {
        [Some(count), Some(0.0), Some(0.0)]
    }

    fn timing_samples(samples: &[Sample]) -> usize {
        samples
            .iter()
            .filter(|s| PHASES.iter().any(|phase| s.name.starts_with(phase)))
            .count()
    }

    #[tokio::test]
    async fn series_exist_only_for_kinds_reachable_in_the_mode() {
        let app = router_with_config(config(4));
        let text = send(&app, Method::GET, "/metrics", "").await.1;
        for phase in PHASES {
            assert!(
                text.contains(&format!("# TYPE {phase} histogram")),
                "{text}"
            );
        }
        let samples = scrape(&app).await;
        for kind in JOB_KINDS {
            let expected = if STANDALONE_KINDS.contains(&kind) {
                all(0.0)
            } else {
                [None; 3]
            };
            assert_eq!(phases(&samples, kind), expected, "{kind}");
        }
        let buckets = samples
            .iter()
            .filter(|s| {
                s.name == "knotrel_graph_lock_wait_seconds_bucket" && s.labels["kind"] == "batch"
            })
            .count();
        assert_eq!(buckets, 15, "14 explicit buckets plus +Inf");
        assert_eq!(timing_samples(&samples), 3 * 3 * 17);

        let app = router_with_config(source_managed());
        let samples = scrape(&app).await;
        for kind in JOB_KINDS {
            assert_eq!(phases(&samples, kind), all(0.0), "{kind}");
        }
        assert_eq!(timing_samples(&samples), 3 * 9 * 17);
    }

    #[tokio::test]
    async fn standalone_jobs_are_observed_once_per_phase_under_their_kind() {
        let app = router_with_config(config(4));
        let connected = r#"{"op":"connected","source":"1","target":"2"}"#;
        assert_eq!(
            send(&app, Method::POST, "/v1/operations", LINK).await.0,
            StatusCode::OK
        );
        assert_eq!(
            send(&app, Method::POST, "/v1/operations", connected)
                .await
                .0,
            StatusCode::OK
        );
        let batch = format!(r#"{{"operations":[{LINK},{connected}]}}"#);
        assert_eq!(
            send(&app, Method::POST, "/v1/batch", &batch).await.0,
            StatusCode::OK
        );
        assert_eq!(
            send(&app, Method::GET, "/v1/stats", "").await.0,
            StatusCode::OK
        );
        let (status, _) = send(&app, Method::POST, "/v1/operations", "{").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let samples = scrape(&app).await;
        assert_eq!(phases(&samples, "operation"), all(2.0));
        assert_eq!(phases(&samples, "batch"), all(1.0));
        assert_eq!(phases(&samples, "stats"), all(1.0));
        for phase in PHASES {
            let sum = value(&samples, &format!("{phase}_sum"), &[("kind", "operation")]);
            assert!(sum.is_some_and(|sum| sum >= 0.0), "{phase}");
        }
    }

    #[tokio::test]
    async fn feeder_jobs_and_import_publication_use_their_own_kinds() {
        let app = router_with_config(source_managed());
        let instance = bootstrap(&app, &["1", "2"], &[]).await;
        let samples = scrape(&app).await;
        assert_eq!(phases(&samples, "feeder_session"), all(1.0));
        assert_eq!(phases(&samples, "import_publish"), all(1.0));

        let heartbeat = serde_json::json!({
            "instance_id": instance,
            "feeder_session_id": "s",
            "feeder_epoch": 1,
        });
        let (status, body) = feeder(&app, &instance, "/v1/feeder/heartbeat", None, heartbeat).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let link = event(
            1,
            serde_json::json!({"op": "link", "source": "1", "target": "2"}),
        );
        let body = events(&instance, 1, serde_json::json!([link]));
        let (status, body) = feeder(&app, &instance, "/v1/feeder/events", None, body).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let barrier = serde_json::json!({
            "instance_id": instance,
            "graph_id": "default",
            "generation": 1,
            "feeder_session_id": "s",
            "feeder_epoch": 1,
            "barrier_delivery_sequence": 1,
            "barrier_source_position": "p-1",
        });
        let (status, body) = feeder(&app, &instance, "/v1/feeder/barrier", None, barrier).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let gap = serde_json::json!({
            "instance_id": instance,
            "graph_id": "default",
            "generation": 1,
            "feeder_session_id": "s",
            "feeder_epoch": 1,
            "failed_delivery_sequence": 2,
        });
        let (status, body) = feeder(&app, &instance, "/v1/feeder/gap", None, gap).await;
        assert!(status.is_success(), "{status} {body}");

        let samples = scrape(&app).await;
        for kind in [
            "feeder_session",
            "feeder_heartbeat",
            "feeder_events",
            "feeder_barrier",
            "feeder_gap",
            "import_publish",
        ] {
            assert_eq!(phases(&samples, kind), all(1.0), "{kind}");
        }
        for kind in STANDALONE_KINDS {
            assert_eq!(phases(&samples, kind), all(0.0), "{kind}");
        }
    }

    #[tokio::test]
    async fn import_records_only_the_phases_it_reached() {
        let app = router_with_config(source_managed());
        let instance = bootstrap(&app, &["1"], &[]).await;
        assert_eq!(phases(&scrape(&app).await, "import_publish"), all(1.0));

        // Rejected while parsing, before the publication lock.
        let (status, body) = send_raw_import(&app, &instance, "{").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(
            phases(&scrape(&app).await, "import_publish"),
            [Some(2.0), Some(1.0), Some(1.0)]
        );

        // Rejected under the publication lock.
        let candidate = import(&instance, "replace", "p-9", &["5"], &[]);
        let (status, body) = feeder(
            &app,
            &instance,
            "/v1/feeder/import",
            Some("\"1.0.wrong\""),
            candidate,
        )
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");
        assert_eq!(
            phases(&scrape(&app).await, "import_publish"),
            [Some(3.0), Some(2.0), Some(2.0)]
        );
    }

    async fn send_raw_import(app: &Router, instance: &str, body: &str) -> (StatusCode, String) {
        let response = app
            .clone()
            .oneshot(
                Request::post("/v1/feeder/import")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("x-knotrel-instance-id", instance)
                    .body(Body::from(body.to_owned()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        (status, String::from_utf8(bytes.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn server_instances_observe_their_own_jobs() {
        let first = router_with_config(config(4));
        let second = router_with_config(config(4));
        assert_eq!(
            send(&first, Method::POST, "/v1/operations", LINK).await.0,
            StatusCode::OK
        );
        assert_eq!(phases(&scrape(&first).await, "operation"), all(1.0));
        assert_eq!(phases(&scrape(&second).await, "operation"), all(0.0));
    }

    #[cfg(feature = "test-support")]
    mod paused {
        use super::*;
        use std::time::Duration;

        async fn wait_idle(lifecycle: &Lifecycle) {
            tokio::time::timeout(Duration::from_secs(5), async {
                while lifecycle.outstanding_jobs() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }

        fn paused_app(config: ServerConfig) -> (Router, Lifecycle) {
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            (router_with_lifecycle(config, lifecycle.clone()), lifecycle)
        }

        #[tokio::test]
        async fn admission_rejections_are_not_observed_as_jobs() {
            let (app, lifecycle) = paused_app(config(1));
            let mut pause = lifecycle.pause_next_worker();
            let held = tokio::spawn({
                let app = app.clone();
                async move { send(&app, Method::POST, "/v1/operations", LINK).await }
            });
            pause.wait_started().await;
            let batch = format!(r#"{{"operations":[{LINK}]}}"#);
            let (status, body) = send(&app, Method::POST, "/v1/batch", &batch).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(body.contains("\"busy\""), "{body}");

            pause.panic_on_release();
            assert_eq!(held.await.unwrap().0, StatusCode::SERVICE_UNAVAILABLE);
            wait_idle(&lifecycle).await;
            let (status, body) = send(&app, Method::GET, "/v1/stats", "").await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(body.contains("\"unavailable\""), "{body}");

            let samples = scrape(&app).await;
            assert_eq!(phases(&samples, "operation"), queue_only(1.0));
            assert_eq!(phases(&samples, "batch"), all(0.0));
            assert_eq!(phases(&samples, "stats"), all(0.0));
        }

        #[tokio::test]
        async fn worker_finishing_after_its_caller_timed_out_is_observed_once() {
            let timed = config(4)
                .with_request_timeout(Duration::from_millis(50))
                .unwrap();
            let (app, lifecycle) = paused_app(timed);
            let mut pause = lifecycle.pause_next_worker();
            let (status, body) = send(&app, Method::POST, "/v1/operations", LINK).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(body.contains("request_timeout"), "{body}");
            pause.wait_started().await;
            assert_eq!(phases(&scrape(&app).await, "operation"), queue_only(1.0));

            pause.release();
            wait_idle(&lifecycle).await;
            assert_eq!(phases(&scrape(&app).await, "operation"), all(1.0));
        }

        #[tokio::test]
        async fn worker_finishing_after_its_caller_was_cancelled_is_observed_once() {
            let (app, lifecycle) = paused_app(config(4));
            let mut pause = lifecycle.pause_next_worker();
            let caller = tokio::spawn({
                let app = app.clone();
                async move { send(&app, Method::POST, "/v1/operations", LINK).await }
            });
            pause.wait_started().await;
            caller.abort();
            assert!(caller.await.unwrap_err().is_cancelled());
            assert_eq!(phases(&scrape(&app).await, "operation"), queue_only(1.0));

            pause.release();
            wait_idle(&lifecycle).await;
            assert_eq!(phases(&scrape(&app).await, "operation"), all(1.0));
        }

        #[tokio::test]
        async fn panic_after_the_lock_records_every_phase_once() {
            let (app, lifecycle) = paused_app(config(4));
            let mut pause = lifecycle.pause_next_worker_after_lock();
            let caller = tokio::spawn({
                let app = app.clone();
                async move { send(&app, Method::GET, "/v1/stats", "").await }
            });
            pause.wait_started().await;
            assert_eq!(phases(&scrape(&app).await, "stats"), all(1.0));

            pause.panic_on_release();
            assert_eq!(caller.await.unwrap().0, StatusCode::SERVICE_UNAVAILABLE);
            wait_idle(&lifecycle).await;
            assert_eq!(phases(&scrape(&app).await, "stats"), all(1.0));
        }
    }
}

mod outcome_counters {
    use super::graph_counts::{bootstrap, event, events, feeder, import, source_managed};
    use super::*;

    const OPERATIONS: &str = "knotrel_graph_operations_total";
    const EVENTS: &str = "knotrel_feeder_events_total";

    /// Every `(op, outcome)` series of the operation counter, sorted by labels.
    fn operation_series(samples: &[Sample]) -> Vec<(String, String, f64)> {
        let mut series: Vec<_> = samples
            .iter()
            .filter(|s| s.name == OPERATIONS)
            .map(|s| (s.labels["op"].clone(), s.labels["outcome"].clone(), s.value))
            .collect();
        series.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        series
    }

    /// Asserts the nonzero operation series; every other existing series is zero.
    fn assert_operations(samples: &[Sample], expected: &[(&str, &str, f64)]) {
        let actual: Vec<_> = operation_series(samples)
            .into_iter()
            .filter(|(_, _, value)| *value != 0.0)
            .collect();
        let mut expected: Vec<_> = expected
            .iter()
            .map(|(op, outcome, value)| ((*op).to_owned(), (*outcome).to_owned(), *value))
            .collect();
        expected.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        assert_eq!(actual, expected);
    }

    /// Asserts the nonzero event series; every other existing series is zero.
    fn assert_events(samples: &[Sample], expected: &[(&str, f64)]) {
        let mut actual: Vec<_> = samples
            .iter()
            .filter(|s| s.name == EVENTS && s.value != 0.0)
            .map(|s| (s.labels["result"].clone(), s.value))
            .collect();
        actual.sort_by(|a, b| a.0.cmp(&b.0));
        let mut expected: Vec<_> = expected
            .iter()
            .map(|(result, value)| ((*result).to_owned(), *value))
            .collect();
        expected.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn series_exist_at_zero_only_for_reachable_combinations() {
        let samples = scrape(&router_with_config(config(4))).await;
        let mut expected = Vec::new();
        for op in ["add_node", "link", "cut"] {
            for outcome in ["changed", "unchanged", "error"] {
                expected.push((op.to_owned(), outcome.to_owned(), 0.0));
            }
        }
        for outcome in ["true", "false", "error"] {
            expected.push(("connected".to_owned(), outcome.to_owned(), 0.0));
        }
        let connected = expected.split_off(9);
        let sorted = |mut series: Vec<(String, String, f64)>| {
            series.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
            series
        };
        let all = sorted([expected, connected.clone()].concat());
        assert_eq!(operation_series(&samples), all);
        assert!(!samples.iter().any(|s| s.name == EVENTS));

        let samples = scrape(&router_with_config(source_managed())).await;
        assert_eq!(operation_series(&samples), sorted(connected));
        let mut results: Vec<_> = samples
            .iter()
            .filter(|s| s.name == EVENTS)
            .map(|s| (s.labels["result"].as_str(), s.value))
            .collect();
        results.sort_by(|a, b| a.0.cmp(b.0));
        let mut zero: Vec<_> = EVENT_RESULTS.iter().map(|r| (*r, 0.0)).collect();
        zero.sort_by(|a, b| a.0.cmp(b.0));
        assert_eq!(results, zero);
    }

    #[tokio::test]
    async fn every_executed_operation_is_counted_once_by_outcome() {
        let app = router_with_config(config(4));
        let singles = [
            (r#"{"op":"add_node","node":"1"}"#, StatusCode::OK),
            (r#"{"op":"add_node","node":"1"}"#, StatusCode::OK),
            (LINK, StatusCode::OK),
            (LINK, StatusCode::OK),
            (r#"{"op":"cut","source":"1","target":"2"}"#, StatusCode::OK),
            (r#"{"op":"cut","source":"1","target":"2"}"#, StatusCode::OK),
            (
                r#"{"op":"connected","source":"1","target":"2"}"#,
                StatusCode::OK,
            ),
            (LINK, StatusCode::OK),
            (
                r#"{"op":"connected","source":"1","target":"2"}"#,
                StatusCode::OK,
            ),
            (
                r#"{"op":"connected","source":"1","target":"99"}"#,
                StatusCode::NOT_FOUND,
            ),
            (
                r#"{"op":"link","source":"3","target":"3"}"#,
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
        ];
        for (body, status) in singles {
            assert_eq!(
                send(&app, Method::POST, "/v1/operations", body).await.0,
                status,
                "{body}"
            );
        }
        // Execution continues after the domain error at index 1.
        let batch = r#"{"operations":[
            {"op":"link","source":"3","target":"4"},
            {"op":"link","source":"5","target":"5"},
            {"op":"connected","source":"3","target":"4"},
            {"op":"add_node","node":"3"}
        ]}"#;
        let (status, body) = send(&app, Method::POST, "/v1/batch", batch).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(body.contains("self_loop"), "{body}");

        assert_operations(
            &scrape(&app).await,
            &[
                ("add_node", "changed", 1.0),
                ("add_node", "unchanged", 2.0),
                ("link", "changed", 3.0),
                ("link", "unchanged", 1.0),
                ("link", "error", 2.0),
                ("cut", "changed", 1.0),
                ("cut", "unchanged", 1.0),
                ("connected", "true", 2.0),
                ("connected", "false", 1.0),
                ("connected", "error", 1.0),
            ],
        );
    }

    #[tokio::test]
    async fn requests_rejected_before_execution_count_no_operations() {
        let app = router_with_config(config(4));
        for (path, body, status) in [
            ("/v1/operations", "{", StatusCode::BAD_REQUEST),
            (
                "/v1/operations",
                r#"{"op":"link","source":"x","target":"2"}"#,
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (
                "/v1/batch",
                r#"{"operations":[]}"#,
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
        ] {
            assert_eq!(
                send(&app, Method::POST, path, body).await.0,
                status,
                "{body}"
            );
        }
        assert_operations(&scrape(&app).await, &[]);

        // Source-managed: direct mutations are refused before admission, and
        // queries are refused per entry by the worker's sync-status gate
        // before any is evaluated.
        let app = router_with_config(source_managed());
        let connected = r#"{"op":"connected","source":"1","target":"2"}"#;
        let (status, body) = send(&app, Method::POST, "/v1/operations", connected).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert!(body.contains("uninitialized"), "{body}");
        let (status, body) = send(&app, Method::POST, "/v1/operations", LINK).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_operations(&scrape(&app).await, &[]);
    }

    #[tokio::test]
    async fn feeder_events_are_counted_per_evaluated_event_without_operations() {
        let app = router_with_config(source_managed());
        let instance = bootstrap(&app, &["1", "2", "3"], &[("1", "2")]).await;
        let samples = scrape(&app).await;
        assert_events(&samples, &[]);
        assert_operations(&samples, &[]);

        let link = |seq, s: &str, t: &str| {
            event(
                seq,
                serde_json::json!({"op": "link", "source": s, "target": t}),
            )
        };
        let cut = |seq, s: &str, t: &str| {
            event(
                seq,
                serde_json::json!({"op": "cut", "source": s, "target": t}),
            )
        };
        let add = |seq, n: &str| event(seq, serde_json::json!({"op": "add_node", "node": n}));
        let post = |body: serde_json::Value| {
            let app = app.clone();
            let instance = instance.clone();
            async move { feeder(&app, &instance, "/v1/feeder/events", None, body).await }
        };

        let first = serde_json::json!([
            link(1, "2", "3"),
            event(2, serde_json::json!({"op": "progress"})),
            link(3, "1", "2"),
            add(4, "1"),
            cut(5, "2", "3"),
        ]);
        let (status, reply) = post(events(&instance, 1, first)).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        assert_events(&scrape(&app).await, &[("changed", 2.0), ("unchanged", 3.0)]);

        // A retry of retained events followed by a new one.
        let retry = serde_json::json!([add(4, "1"), cut(5, "2", "3"), add(6, "7")]);
        let (status, reply) = post(events(&instance, 1, retry)).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        let (status, reply) = post(events(&instance, 1, serde_json::json!([add(6, "7")]))).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        assert_eq!(reply["result"], "duplicate", "{reply}");

        // Applied prefix, failing event, untouched suffix.
        let partial = serde_json::json!([cut(7, "1", "2"), link(8, "3", "3"), add(9, "8")]);
        let (status, reply) = post(events(&instance, 1, partial)).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{reply}");
        assert_eq!(reply["applied_delivery_sequence"], 7, "{reply}");

        // A continuity error found while evaluating the event is counted;
        // the same status from whole-request fencing is not.
        let (status, reply) = post(events(&instance, 1, serde_json::json!([add(9, "8")]))).await;
        assert_eq!(status, StatusCode::CONFLICT, "{reply}");
        assert_eq!(reply["code"], "out_of_order_sequence", "{reply}");
        let (status, reply) = post(events(&instance, 2, serde_json::json!([add(8, "8")]))).await;
        assert_eq!(status, StatusCode::CONFLICT, "{reply}");
        assert_eq!(reply["code"], "stale_generation", "{reply}");
        let mut long_id = add(8, "8");
        long_id["event_id"] = serde_json::json!("x".repeat(65));
        let (status, reply) = post(events(
            &instance,
            1,
            serde_json::json!([add(8, "8"), long_id]),
        ))
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{reply}");
        assert_eq!(reply["code"], "invalid_request", "{reply}");

        let samples = scrape(&app).await;
        assert_events(
            &samples,
            &[
                ("changed", 4.0),
                ("unchanged", 3.0),
                ("duplicate", 3.0),
                ("rejected", 2.0),
            ],
        );
        assert_operations(&samples, &[]);

        let connected = r#"{"op":"connected","source":"1","target":"7"}"#;
        assert_eq!(
            send(&app, Method::POST, "/v1/operations", connected)
                .await
                .0,
            StatusCode::OK
        );
        let samples = scrape(&app).await;
        assert_operations(&samples, &[("connected", "false", 1.0)]);
        assert_eq!(
            samples
                .iter()
                .filter(|s| s.name == EVENTS)
                .map(|s| s.value)
                .sum::<f64>(),
            12.0
        );
    }

    #[tokio::test]
    async fn import_publication_counts_no_operations_or_events() {
        let app = router_with_config(source_managed());
        let instance = bootstrap(&app, &["1", "2"], &[("1", "2")]).await;
        let body = import(&instance, "replace", "p-9", &["5", "6"], &[("5", "6")]);
        let (status, reply) = feeder(
            &app,
            &instance,
            "/v1/feeder/import",
            Some("\"1.0.p-0\""),
            body,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{reply}");
        let samples = scrape(&app).await;
        assert_operations(&samples, &[]);
        assert_events(&samples, &[]);
    }

    #[tokio::test]
    async fn server_instances_count_their_own_outcomes() {
        let first = router_with_config(config(4));
        let second = router_with_config(config(4));
        assert_eq!(
            send(&first, Method::POST, "/v1/operations", LINK).await.0,
            StatusCode::OK
        );
        assert_operations(&scrape(&first).await, &[("link", "changed", 1.0)]);
        assert_operations(&scrape(&second).await, &[]);
    }

    #[cfg(feature = "test-support")]
    mod paused {
        use super::*;
        use std::time::Duration;

        async fn wait_idle(lifecycle: &Lifecycle) {
            tokio::time::timeout(Duration::from_secs(5), async {
                while lifecycle.outstanding_jobs() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }

        fn paused_app(config: ServerConfig) -> (Router, Lifecycle) {
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            (router_with_lifecycle(config, lifecycle.clone()), lifecycle)
        }

        #[tokio::test]
        async fn admission_rejection_counts_no_operations() {
            let (app, lifecycle) = paused_app(config(1));
            let mut pause = lifecycle.pause_next_worker();
            let held = tokio::spawn({
                let app = app.clone();
                async move { send(&app, Method::POST, "/v1/operations", LINK).await }
            });
            pause.wait_started().await;
            let batch = format!(r#"{{"operations":[{LINK},{LINK}]}}"#);
            let (status, body) = send(&app, Method::POST, "/v1/batch", &batch).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(body.contains("\"busy\""), "{body}");
            pause.release();
            assert_eq!(held.await.unwrap().0, StatusCode::OK);
            assert_operations(&scrape(&app).await, &[("link", "changed", 1.0)]);
        }

        #[tokio::test]
        async fn worker_finishing_after_its_caller_timed_out_counts_its_operations() {
            let timed = config(4)
                .with_request_timeout(Duration::from_millis(50))
                .unwrap();
            let (app, lifecycle) = paused_app(timed);
            let mut pause = lifecycle.pause_next_worker();
            let batch = format!(r#"{{"operations":[{LINK},{LINK}]}}"#);
            let (status, body) = send(&app, Method::POST, "/v1/batch", &batch).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(body.contains("request_timeout"), "{body}");
            pause.wait_started().await;
            assert_operations(&scrape(&app).await, &[]);

            pause.release();
            wait_idle(&lifecycle).await;
            assert_operations(
                &scrape(&app).await,
                &[("link", "changed", 1.0), ("link", "unchanged", 1.0)],
            );
        }

        #[tokio::test]
        async fn worker_finishing_after_its_caller_was_cancelled_counts_its_events() {
            let (app, lifecycle) = paused_app(source_managed());
            let instance = bootstrap(&app, &["1", "2"], &[]).await;
            let mut pause = lifecycle.pause_next_worker();
            let caller = tokio::spawn({
                let app = app.clone();
                let instance = instance.clone();
                let body = events(
                    &instance,
                    1,
                    serde_json::json!([event(
                        1,
                        serde_json::json!({"op": "link", "source": "1", "target": "2"})
                    )]),
                );
                async move { feeder(&app, &instance, "/v1/feeder/events", None, body).await }
            });
            pause.wait_started().await;
            caller.abort();
            assert!(caller.await.unwrap_err().is_cancelled());
            assert_events(&scrape(&app).await, &[]);

            pause.release();
            wait_idle(&lifecycle).await;
            assert_events(&scrape(&app).await, &[("changed", 1.0)]);
        }

        /// The batch completes under the lock and the worker then panics in
        /// the post-lock hook: completed outcomes stay counted, nothing more.
        #[tokio::test]
        async fn outcomes_recorded_before_a_worker_panic_are_kept() {
            let (app, lifecycle) = paused_app(config(4));
            let mut pause = lifecycle.pause_next_worker_after_lock();
            let caller = tokio::spawn({
                let app = app.clone();
                let batch = format!(r#"{{"operations":[{LINK},{LINK}]}}"#);
                async move { send(&app, Method::POST, "/v1/batch", &batch).await }
            });
            pause.wait_started().await;
            let expected = [("link", "changed", 1.0), ("link", "unchanged", 1.0)];
            assert_operations(&scrape(&app).await, &expected);

            pause.panic_on_release();
            assert_eq!(caller.await.unwrap().0, StatusCode::SERVICE_UNAVAILABLE);
            wait_idle(&lifecycle).await;
            assert_operations(&scrape(&app).await, &expected);
        }
    }
}

mod feeder_rejections {
    use super::graph_counts::{bootstrap, event, events, feeder, import, instance_id};
    use super::*;

    const REJECTIONS: &str = "knotrel_feeder_rejections_total";
    const DESYNCS: &str = "knotrel_desynchronizations_total";
    const EVENTS: &str = "knotrel_feeder_events_total";

    fn source_managed_with(capacity: usize) -> ServerConfig {
        config(capacity).with_mode(knotrel_server::ServerMode::SourceManaged)
    }

    /// Nonzero series of `family` keyed by `label`, sorted.
    fn nonzero(samples: &[Sample], family: &str, label: &str) -> Vec<(String, f64)> {
        let mut series: Vec<_> = samples
            .iter()
            .filter(|s| s.name == family && s.value != 0.0)
            .map(|s| (s.labels[label].clone(), s.value))
            .collect();
        series.sort_by(|a, b| a.0.cmp(&b.0));
        series
    }

    fn expected(pairs: &[(&str, f64)]) -> Vec<(String, f64)> {
        let mut pairs: Vec<_> = pairs.iter().map(|(k, v)| ((*k).to_owned(), *v)).collect();
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        pairs
    }

    /// Asserts the exact nonzero rejection and desynchronization series.
    async fn assert_counts(app: &Router, rejections: &[(&str, f64)], desyncs: &[(&str, f64)]) {
        let samples = scrape(app).await;
        assert_eq!(
            nonzero(&samples, REJECTIONS, "code"),
            expected(rejections),
            "rejections"
        );
        assert_eq!(
            nonzero(&samples, DESYNCS, "cause"),
            expected(desyncs),
            "desynchronizations"
        );
    }

    fn session(instance: &str, id: &str, epoch: u64, lease_ms: u64) -> serde_json::Value {
        serde_json::json!({
            "instance_id": instance,
            "feeder_session_id": id,
            "feeder_epoch": epoch,
            "lease_duration_ms": lease_ms,
        })
    }

    fn heartbeat(instance: &str, epoch: u64) -> serde_json::Value {
        serde_json::json!({
            "instance_id": instance,
            "feeder_session_id": "s",
            "feeder_epoch": epoch,
        })
    }

    fn gap(instance: &str, generation: u64) -> serde_json::Value {
        serde_json::json!({
            "instance_id": instance,
            "graph_id": "default",
            "generation": generation,
            "feeder_session_id": "s",
            "feeder_epoch": 1,
            "failed_delivery_sequence": 7,
        })
    }

    fn barrier(instance: &str, sequence: u64, position: &str) -> serde_json::Value {
        serde_json::json!({
            "instance_id": instance,
            "graph_id": "default",
            "generation": 1,
            "feeder_session_id": "s",
            "feeder_epoch": 1,
            "barrier_delivery_sequence": sequence,
            "barrier_source_position": position,
        })
    }

    fn link(seq: u64, source: &str, target: &str) -> serde_json::Value {
        event(
            seq,
            serde_json::json!({"op": "link", "source": source, "target": target}),
        )
    }

    /// Posts `body` and checks the status and response `code` are unchanged.
    async fn rejected(
        app: &Router,
        instance: &str,
        path: &str,
        body: serde_json::Value,
        status: StatusCode,
        code: &str,
    ) {
        let (actual, reply) = feeder(app, instance, path, None, body).await;
        assert_eq!(actual, status, "{reply}");
        assert_eq!(reply["code"], code, "{reply}");
    }

    async fn post_events(app: &Router, instance: &str, list: serde_json::Value) -> StatusCode {
        feeder(
            app,
            instance,
            "/v1/feeder/events",
            None,
            events(instance, 1, list),
        )
        .await
        .0
    }

    #[tokio::test]
    async fn series_exist_at_zero_only_in_source_managed_mode() {
        let samples = scrape(&router_with_config(config(4))).await;
        assert!(
            !samples
                .iter()
                .any(|s| s.name == REJECTIONS || s.name == DESYNCS)
        );

        let samples = scrape(&router_with_config(source_managed_with(4))).await;
        let series = |family: &str, label: &str| {
            let mut series: Vec<_> = samples
                .iter()
                .filter(|s| s.name == family)
                .map(|s| (s.labels[label].clone(), s.value))
                .collect();
            series.sort_by(|a, b| a.0.cmp(&b.0));
            series
        };
        let zero =
            |labels: &[&str]| expected(&labels.iter().map(|l| (*l, 0.0)).collect::<Vec<_>>());
        assert_eq!(series(REJECTIONS, "code"), zero(&FEEDER_REJECTION_CODES));
        assert_eq!(series(DESYNCS, "cause"), zero(&DESYNC_CAUSES));
        for sample in samples
            .iter()
            .filter(|s| s.name == REJECTIONS || s.name == DESYNCS)
        {
            assert_eq!(sample.labels.len(), 1, "{sample:?}");
        }
    }

    #[tokio::test]
    async fn session_and_heartbeat_rejections_are_counted_once_by_code() {
        let app = router_with_config(source_managed_with(4));
        let instance = instance_id(&app).await;
        rejected(
            &app,
            &instance,
            "/v1/feeder/heartbeat",
            heartbeat(&instance, 1),
            StatusCode::CONFLICT,
            "session_required",
        )
        .await;
        rejected(
            &app,
            &instance,
            "/v1/feeder/session",
            session(&instance, "s", 1, 10),
            StatusCode::BAD_REQUEST,
            "invalid_lease_duration",
        )
        .await;
        let (status, _) = feeder(
            &app,
            &instance,
            "/v1/feeder/session",
            None,
            session(&instance, "s", 2, 60_000),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        rejected(
            &app,
            &instance,
            "/v1/feeder/session",
            session(&instance, "other", 1, 60_000),
            StatusCode::CONFLICT,
            "fenced_feeder_session",
        )
        .await;
        rejected(
            &app,
            &instance,
            "/v1/feeder/heartbeat",
            heartbeat(&instance, 1),
            StatusCode::CONFLICT,
            "fenced_feeder_session",
        )
        .await;
        assert_counts(
            &app,
            &[
                ("session_required", 1.0),
                ("invalid_lease_duration", 1.0),
                ("fenced_feeder_session", 2.0),
            ],
            &[],
        )
        .await;
    }

    #[tokio::test]
    async fn whole_request_event_and_barrier_rejections_count_no_events() {
        let app = router_with_config(source_managed_with(4));
        let instance = instance_id(&app).await;
        let (status, _) = feeder(
            &app,
            &instance,
            "/v1/feeder/session",
            None,
            session(&instance, "s", 1, 60_000),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        rejected(
            &app,
            &instance,
            "/v1/feeder/events",
            events(&instance, 0, serde_json::json!([link(1, "1", "2")])),
            StatusCode::CONFLICT,
            "graph_uninitialized",
        )
        .await;

        let body = import(&instance, "create_only", "p-0", &["1", "2"], &[]);
        let (status, _) = feeder(&app, &instance, "/v1/feeder/import", None, body).await;
        assert_eq!(status, StatusCode::CREATED);
        rejected(
            &app,
            &instance,
            "/v1/feeder/events",
            events(&instance, 9, serde_json::json!([link(1, "1", "2")])),
            StatusCode::CONFLICT,
            "stale_generation",
        )
        .await;
        let mut other_source = events(&instance, 1, serde_json::json!([link(1, "1", "2")]));
        other_source["source_id"] = "pg-2".into();
        rejected(
            &app,
            &instance,
            "/v1/feeder/events",
            other_source,
            StatusCode::CONFLICT,
            "source_mismatch",
        )
        .await;
        rejected(
            &app,
            &instance,
            "/v1/feeder/events",
            events(&instance, 1, serde_json::json!([])),
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_request",
        )
        .await;
        rejected(
            &app,
            &instance,
            "/v1/feeder/barrier",
            barrier(&instance, 5, "p-5"),
            StatusCode::CONFLICT,
            "barrier_not_reached",
        )
        .await;
        rejected(
            &app,
            &instance,
            "/v1/feeder/barrier",
            barrier(&instance, 0, "p-x"),
            StatusCode::CONFLICT,
            "barrier_position_mismatch",
        )
        .await;
        assert_eq!(
            post_events(&app, &instance, serde_json::json!([link(1, "1", "2")])).await,
            StatusCode::OK
        );
        rejected(
            &app,
            &instance,
            "/v1/feeder/barrier",
            barrier(&instance, 0, "p-0"),
            StatusCode::CONFLICT,
            "superseded_barrier",
        )
        .await;
        assert_counts(
            &app,
            &[
                ("graph_uninitialized", 1.0),
                ("stale_generation", 1.0),
                ("source_mismatch", 1.0),
                ("invalid_request", 1.0),
                ("barrier_not_reached", 1.0),
                ("barrier_position_mismatch", 1.0),
                ("superseded_barrier", 1.0),
            ],
            &[],
        )
        .await;
        let samples = scrape(&app).await;
        assert_eq!(
            nonzero(&samples, EVENTS, "result"),
            expected(&[("changed", 1.0)])
        );
    }

    /// A rejected event is counted per event by the event counter and its
    /// request once here, under the underlying code, never `partial_failure`.
    #[tokio::test]
    async fn event_failures_count_one_request_rejection_by_underlying_code() {
        let app = router_with_config(source_managed_with(4));
        let instance = bootstrap(&app, &["1", "2", "3"], &[]).await;
        let (status, reply) = feeder(
            &app,
            &instance,
            "/v1/feeder/events",
            None,
            events(
                &instance,
                1,
                serde_json::json!([link(1, "1", "2"), link(2, "3", "3"), link(3, "2", "3")]),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{reply}");
        assert_eq!(reply["result"], "partial_failure");
        assert_eq!(reply["code"], "event_failed");
        assert_eq!(reply["error"]["code"], "self_loop");

        rejected(
            &app,
            &instance,
            "/v1/feeder/events",
            events(&instance, 1, serde_json::json!([link(2, "3", "3")])),
            StatusCode::UNPROCESSABLE_ENTITY,
            "self_loop",
        )
        .await;
        let (status, reply) = feeder(
            &app,
            &instance,
            "/v1/feeder/events",
            None,
            events(
                &instance,
                1,
                serde_json::json!([link(2, "2", "3"), link(5, "1", "3")]),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{reply}");
        assert_eq!(reply["code"], "out_of_order_sequence");

        assert_counts(
            &app,
            &[("event_failed", 2.0), ("out_of_order_sequence", 1.0)],
            &[],
        )
        .await;
        let samples = scrape(&app).await;
        assert_eq!(
            nonzero(&samples, EVENTS, "result"),
            expected(&[("changed", 2.0), ("rejected", 3.0)])
        );
    }

    #[tokio::test]
    async fn unverifiable_duplicates_are_rejected_without_desynchronizing() {
        let config = source_managed_with(4).with_dedup_window_size(1).unwrap();
        let app = router_with_config(config);
        let instance = bootstrap(&app, &["1", "2", "3"], &[]).await;
        assert_eq!(
            post_events(
                &app,
                &instance,
                serde_json::json!([link(1, "1", "2"), link(2, "2", "3")])
            )
            .await,
            StatusCode::OK
        );
        rejected(
            &app,
            &instance,
            "/v1/feeder/events",
            events(&instance, 1, serde_json::json!([link(1, "1", "2")])),
            StatusCode::CONFLICT,
            "unverifiable_duplicate",
        )
        .await;
        assert_counts(&app, &[("unverifiable_duplicate", 1.0)], &[]).await;
    }

    #[tokio::test]
    async fn each_desynchronization_cause_is_counted_at_its_transition() {
        let epoch = |instance: &str| {
            let mut body = events(instance, 1, serde_json::json!([link(1, "1", "2")]));
            body["source_epoch"] = "ep-2".into();
            body
        };
        let mut wrong_prev_sequence = link(1, "1", "2");
        wrong_prev_sequence["prev_delivery_sequence"] = 5.into();
        let mut wrong_prev_position = link(1, "1", "2");
        wrong_prev_position["prev_source_position"] = "p-x".into();
        let mut renamed = link(1, "1", "2");
        renamed["event_id"] = "e-other".into();
        let mut altered = link(1, "1", "2");
        altered["source_position"] = "p-other".into();
        let mut reused_id = link(2, "2", "3");
        reused_id["event_id"] = "e-1".into();

        let cases: Vec<(Option<serde_json::Value>, &str, &str)> = vec![
            (None, "source_epoch_mismatch", "source_epoch_mismatch"),
            (
                Some(serde_json::json!([wrong_prev_sequence])),
                "source_predecessor_mismatch",
                "source_predecessor_mismatch",
            ),
            (
                Some(serde_json::json!([wrong_prev_position])),
                "source_predecessor_mismatch",
                "source_predecessor_mismatch",
            ),
            (
                Some(serde_json::json!([link(1, "1", "2"), renamed])),
                "conflicting_duplicate",
                "conflicting_duplicate",
            ),
            (
                Some(serde_json::json!([link(1, "1", "2"), altered])),
                "conflicting_duplicate",
                "conflicting_duplicate",
            ),
            (
                Some(serde_json::json!([link(1, "1", "2"), reused_id])),
                "conflicting_duplicate",
                "conflicting_duplicate",
            ),
        ];
        for (list, code, cause) in cases {
            let app = router_with_config(source_managed_with(4));
            let instance = bootstrap(&app, &["1", "2", "3"], &[]).await;
            let body = match list {
                Some(list) => events(&instance, 1, list),
                None => epoch(&instance),
            };
            let (status, reply) = feeder(&app, &instance, "/v1/feeder/events", None, body).await;
            assert_eq!(status, StatusCode::CONFLICT, "{reply}");
            assert_eq!(reply["code"], code, "{reply}");
            assert_counts(&app, &[(code, 1.0)], &[(cause, 1.0)]).await;
        }

        let app = router_with_config(source_managed_with(4));
        let instance = bootstrap(&app, &["1", "2"], &[]).await;
        let (status, reply) =
            feeder(&app, &instance, "/v1/feeder/gap", None, gap(&instance, 1)).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        assert_counts(&app, &[], &[("gap_declared", 1.0)]).await;
    }

    #[tokio::test]
    async fn requests_while_desynchronized_add_no_transition() {
        let app = router_with_config(source_managed_with(4));
        let instance = bootstrap(&app, &["1", "2"], &[]).await;
        for _ in 0..2 {
            let (status, reply) =
                feeder(&app, &instance, "/v1/feeder/gap", None, gap(&instance, 1)).await;
            assert_eq!(status, StatusCode::OK, "{reply}");
        }
        let mut other_epoch = events(&instance, 1, serde_json::json!([link(1, "1", "2")]));
        other_epoch["source_epoch"] = "ep-2".into();
        rejected(
            &app,
            &instance,
            "/v1/feeder/events",
            other_epoch,
            StatusCode::CONFLICT,
            "graph_desynchronized",
        )
        .await;
        rejected(
            &app,
            &instance,
            "/v1/feeder/barrier",
            barrier(&instance, 0, "p-0"),
            StatusCode::CONFLICT,
            "graph_desynchronized",
        )
        .await;
        assert_counts(
            &app,
            &[("graph_desynchronized", 2.0)],
            &[("gap_declared", 1.0)],
        )
        .await;
    }

    #[tokio::test]
    async fn rebuild_then_new_desynchronization_counts_again_cumulatively() {
        let app = router_with_config(source_managed_with(4));
        let instance = bootstrap(&app, &["1", "2"], &[]).await;
        let (status, _) = feeder(&app, &instance, "/v1/feeder/gap", None, gap(&instance, 1)).await;
        assert_eq!(status, StatusCode::OK);
        rejected(
            &app,
            &instance,
            "/v1/feeder/events",
            events(&instance, 1, serde_json::json!([link(1, "1", "2")])),
            StatusCode::CONFLICT,
            "graph_desynchronized",
        )
        .await;

        let candidate = import(&instance, "replace", "p-0", &["1", "2"], &[]);
        let (status, reply) = feeder(
            &app,
            &instance,
            "/v1/feeder/import",
            Some("\"1.0.p-0\""),
            candidate,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{reply}");
        assert_counts(
            &app,
            &[("graph_desynchronized", 1.0)],
            &[("gap_declared", 1.0)],
        )
        .await;

        let mut other_epoch = events(&instance, 2, serde_json::json!([link(1, "1", "2")]));
        other_epoch["source_epoch"] = "ep-2".into();
        rejected(
            &app,
            &instance,
            "/v1/feeder/events",
            other_epoch,
            StatusCode::CONFLICT,
            "source_epoch_mismatch",
        )
        .await;
        assert_counts(
            &app,
            &[
                ("graph_desynchronized", 1.0),
                ("source_epoch_mismatch", 1.0),
            ],
            &[("gap_declared", 1.0), ("source_epoch_mismatch", 1.0)],
        )
        .await;
    }

    /// Refusals made by the HTTP adapter before the service is called never
    /// reach a typed feeder rejection, and imports are outside this counter.
    #[tokio::test]
    async fn adapter_refusals_and_imports_count_no_feeder_rejection() {
        let app = router_with_config(source_managed_with(4));
        let instance = bootstrap(&app, &["1", "2"], &[]).await;
        let (status, _) = feeder(
            &app,
            "wrong",
            "/v1/feeder/heartbeat",
            None,
            heartbeat(&instance, 1),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        let mut other_graph = gap(&instance, 1);
        other_graph["graph_id"] = "other".into();
        let (status, _) = feeder(&app, &instance, "/v1/feeder/gap", None, other_graph).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let response = app
            .clone()
            .oneshot(
                Request::post("/v1/feeder/events")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("x-knotrel-instance-id", instance.as_str())
                    .body(Body::from("{"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let candidate = import(&instance, "replace", "p-9", &["1"], &[]);
        let (status, _) = feeder(
            &app,
            &instance,
            "/v1/feeder/import",
            Some("\"1.0.wrong\""),
            candidate,
        )
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);
        assert_counts(&app, &[], &[]).await;
    }

    #[tokio::test]
    async fn server_instances_count_their_own_rejections() {
        let first = router_with_config(source_managed_with(4));
        let second = router_with_config(source_managed_with(4));
        let instance = bootstrap(&first, &["1", "2"], &[]).await;
        bootstrap(&second, &["1", "2"], &[]).await;
        let (status, _) =
            feeder(&first, &instance, "/v1/feeder/gap", None, gap(&instance, 1)).await;
        assert_eq!(status, StatusCode::OK);
        rejected(
            &first,
            &instance,
            "/v1/feeder/events",
            events(&instance, 1, serde_json::json!([link(1, "1", "2")])),
            StatusCode::CONFLICT,
            "graph_desynchronized",
        )
        .await;
        assert_counts(
            &first,
            &[("graph_desynchronized", 1.0)],
            &[("gap_declared", 1.0)],
        )
        .await;
        assert_counts(&second, &[], &[]).await;
    }

    #[cfg(feature = "test-support")]
    mod paused {
        use super::*;
        use std::time::Duration;

        async fn wait_idle(lifecycle: &Lifecycle) {
            tokio::time::timeout(Duration::from_secs(5), async {
                while lifecycle.outstanding_jobs() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }

        fn paused_app(config: ServerConfig) -> (Router, Lifecycle) {
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            (router_with_lifecycle(config, lifecycle.clone()), lifecycle)
        }

        #[tokio::test]
        async fn admission_saturation_answers_busy_without_a_feeder_rejection() {
            // One feeder data permit, held by a paused, successful events job.
            let (app, lifecycle) =
                paused_app(source_managed_with(1).with_feeder_reserved_jobs(1).unwrap());
            let instance = bootstrap(&app, &["1", "2"], &[]).await;
            let mut pause = lifecycle.pause_next_worker();
            let held = tokio::spawn({
                let app = app.clone();
                let instance = instance.clone();
                async move {
                    feeder(
                        &app,
                        &instance,
                        "/v1/feeder/events",
                        None,
                        events(&instance, 1, serde_json::json!([link(1, "1", "2")])),
                    )
                    .await
                }
            });
            pause.wait_started().await;
            rejected(
                &app,
                &instance,
                "/v1/feeder/gap",
                gap(&instance, 1),
                StatusCode::SERVICE_UNAVAILABLE,
                "busy",
            )
            .await;
            pause.release();
            assert_eq!(held.await.unwrap().0, StatusCode::OK);
            let samples = scrape(&app).await;
            assert_eq!(
                value(
                    &samples,
                    "knotrel_requests_rejected_total",
                    &[("reason", "busy"), ("lane", "feeder_data")]
                ),
                Some(1.0)
            );
            assert_counts(&app, &[], &[]).await;
        }

        #[tokio::test]
        async fn worker_finishing_after_its_caller_was_cancelled_counts_its_rejection() {
            let (app, lifecycle) = paused_app(source_managed_with(4));
            let instance = bootstrap(&app, &["1", "2"], &[]).await;
            let mut pause = lifecycle.pause_next_worker();
            let caller = tokio::spawn({
                let app = app.clone();
                let instance = instance.clone();
                let mut body = events(&instance, 1, serde_json::json!([link(1, "1", "2")]));
                body["source_epoch"] = "ep-2".into();
                async move { feeder(&app, &instance, "/v1/feeder/events", None, body).await }
            });
            pause.wait_started().await;
            caller.abort();
            assert!(caller.await.unwrap_err().is_cancelled());
            assert_counts(&app, &[], &[]).await;

            pause.release();
            wait_idle(&lifecycle).await;
            assert_counts(
                &app,
                &[("source_epoch_mismatch", 1.0)],
                &[("source_epoch_mismatch", 1.0)],
            )
            .await;
        }

        #[tokio::test]
        async fn worker_finishing_after_its_caller_timed_out_counts_its_transition() {
            let timed = source_managed_with(4)
                .with_request_timeout(Duration::from_millis(50))
                .unwrap();
            let (app, lifecycle) = paused_app(timed);
            let instance = bootstrap(&app, &["1", "2"], &[]).await;
            let mut pause = lifecycle.pause_next_worker();
            let (status, reply) =
                feeder(&app, &instance, "/v1/feeder/gap", None, gap(&instance, 1)).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{reply}");
            assert_eq!(reply["code"], "request_timeout", "{reply}");
            pause.wait_started().await;
            assert_counts(&app, &[], &[]).await;

            pause.release();
            wait_idle(&lifecycle).await;
            assert_counts(&app, &[], &[("gap_declared", 1.0)]).await;
        }
    }
}

mod feeder_activity {
    use super::graph_counts::{bootstrap, feeder, instance_id, source_managed};
    use super::*;

    const LEASE: &str = "knotrel_feeder_lease_remaining_seconds";
    const AGE: &str = "knotrel_feeder_last_applied_age_seconds";

    /// Samples of the two gauges, which never carry labels.
    fn activity(samples: &[Sample]) -> Vec<&str> {
        samples
            .iter()
            .filter(|s| s.name == LEASE || s.name == AGE)
            .inspect(|s| assert!(s.labels.is_empty(), "{s:?}"))
            .map(|s| s.name.as_str())
            .collect()
    }

    #[tokio::test]
    async fn standalone_mode_never_exposes_either_gauge() {
        let app = router_with_config(config(4));
        send(&app, Method::POST, "/v1/operations", LINK).await;
        let text = send(&app, Method::GET, "/metrics", "").await.1;
        assert!(!text.contains("knotrel_feeder_lease"), "{text}");
        assert!(!text.contains("knotrel_feeder_last_applied"), "{text}");
    }

    #[tokio::test]
    async fn series_appear_with_a_session_and_a_first_application() {
        let app = router_with_config(source_managed());
        assert!(activity(&scrape(&app).await).is_empty());

        let instance = instance_id(&app).await;
        let session = serde_json::json!({
            "instance_id": instance,
            "feeder_session_id": "s",
            "feeder_epoch": 1,
            "lease_duration_ms": 60_000,
        });
        let (status, _) = feeder(&app, &instance, "/v1/feeder/session", None, session).await;
        assert_eq!(status, StatusCode::OK);
        let samples = scrape(&app).await;
        assert_eq!(activity(&samples), [LEASE]);
        let lease = value(&samples, LEASE, &[]).unwrap();
        assert!(lease > 0.0 && lease <= 60.0, "{lease}");

        let app = router_with_config(source_managed());
        bootstrap(&app, &["1", "2"], &[]).await;
        let samples = scrape(&app).await;
        assert_eq!(activity(&samples), [LEASE, AGE]);
        let age = value(&samples, AGE, &[]).unwrap();
        assert!((0.0..60.0).contains(&age), "{age}");
    }

    #[tokio::test]
    async fn gauges_are_described_as_lease_time_and_inactivity_not_lag() {
        let app = router_with_config(source_managed());
        bootstrap(&app, &["1"], &[]).await;
        let text = send(&app, Method::GET, "/metrics", "").await.1;
        for name in [LEASE, AGE] {
            assert!(text.contains(&format!("# TYPE {name} gauge\n")), "{text}");
        }
        let help = text
            .lines()
            .find(|line| line.starts_with(&format!("# HELP {AGE} ")))
            .unwrap();
        assert!(help.contains("not source lag"), "{help}");
    }

    #[tokio::test]
    async fn server_instances_report_their_own_feeder_activity() {
        let first = router_with_config(source_managed());
        let second = router_with_config(source_managed());
        bootstrap(&first, &["1"], &[]).await;
        assert_eq!(activity(&scrape(&first).await), [LEASE, AGE]);
        assert!(activity(&scrape(&second).await).is_empty());
    }
}

mod imports {
    use super::graph_counts::{bootstrap, feeder, import, instance_id, source_managed};
    use super::*;

    const IN_PROGRESS: &str = "knotrel_import_in_progress";
    const RESULTS: &str = "knotrel_imports_total";
    const DURATION: &str = "knotrel_import_duration_seconds";

    fn import_series(samples: &[Sample]) -> Vec<&Sample> {
        samples
            .iter()
            .filter(|s| {
                s.name.starts_with("knotrel_import_") || s.name.starts_with("knotrel_imports")
            })
            .collect()
    }

    fn results(samples: &[Sample]) -> [f64; 5] {
        IMPORT_RESULTS.map(|result| {
            value(samples, RESULTS, &[("result", result)])
                .unwrap_or_else(|| panic!("missing {RESULTS}{{result={result}}}"))
        })
    }

    fn phase_counts(samples: &[Sample]) -> [f64; 3] {
        IMPORT_PHASES.map(|phase| {
            value(samples, &format!("{DURATION}_count"), &[("phase", phase)])
                .unwrap_or_else(|| panic!("missing {DURATION}_count{{phase={phase}}}"))
        })
    }

    #[tokio::test]
    async fn series_exist_at_zero_only_in_source_managed_mode() {
        let standalone = router_with_config(config(4));
        let (status, _) = send(&standalone, Method::POST, "/v1/feeder/import", "{}").await;
        assert!(status.is_client_error());
        assert!(import_series(&scrape(&standalone).await).is_empty());

        let samples = scrape(&router_with_config(source_managed())).await;
        let series = import_series(&samples);
        assert_eq!(
            series.len(),
            57,
            "1 gauge, 5 results, 3 phases of 17 series"
        );
        assert!(series.iter().all(|s| s.value == 0.0), "{series:?}");
        assert_eq!(value(&samples, IN_PROGRESS, &[]), Some(0.0));
        assert_eq!(results(&samples), [0.0; 5]);
        for phase in IMPORT_PHASES {
            let buckets = series
                .iter()
                .filter(|s| s.name == format!("{DURATION}_bucket") && s.labels["phase"] == phase)
                .count();
            assert_eq!(buckets, 15, "{phase}: 14 explicit buckets plus +Inf");
        }
    }

    #[tokio::test]
    async fn families_are_typed_and_described_as_permitted_imports() {
        let text = send(
            &router_with_config(source_managed()),
            Method::GET,
            "/metrics",
            "",
        )
        .await
        .1;
        for (name, kind, phrase) in [
            (IN_PROGRESS, "gauge", "import permit"),
            (RESULTS, "counter", "import permit"),
            (DURATION, "histogram", "monotonic clock"),
        ] {
            assert!(text.contains(&format!("# TYPE {name} {kind}\n")), "{text}");
            let help = text
                .lines()
                .find(|line| line.starts_with(&format!("# HELP {name} ")))
                .unwrap_or_else(|| panic!("no HELP for {name}"));
            assert!(help.contains(phrase), "{help}");
        }
    }

    #[tokio::test]
    async fn each_permitted_import_has_one_result_and_refusals_none() {
        let app = router_with_config(source_managed());
        let instance = bootstrap(&app, &["1", "2"], &[]).await;
        let body = import(&instance, "create_only", "p-0", &["1"], &[]);
        let (status, _) = feeder(&app, &instance, "/v1/feeder/import", None, body).await;
        assert_eq!(status, StatusCode::CONFLICT);
        let body = import(&instance, "create_only", "p-0", &["1"], &[("1", "1")]);
        let (status, _) = feeder(&app, &instance, "/v1/feeder/import", None, body).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        let body = import(&instance, "replace", "p-1", &["1"], &[]);
        let (status, _) = feeder(
            &app,
            &instance,
            "/v1/feeder/import",
            Some("\"1.0.p-0\""),
            body,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);

        let samples = scrape(&app).await;
        assert_eq!(value(&samples, IN_PROGRESS, &[]), Some(0.0));
        assert_eq!(results(&samples), [2.0, 1.0, 1.0, 0.0, 0.0]);
        assert_eq!(phase_counts(&samples), [4.0, 4.0, 3.0]);
        assert_eq!(
            value(
                &samples,
                "knotrel_requests_rejected_total",
                &[("reason", "import_capacity"), ("lane", "import")]
            ),
            Some(0.0)
        );
    }

    #[tokio::test]
    async fn server_instances_count_their_own_imports() {
        let first = router_with_config(source_managed());
        let second = router_with_config(source_managed());
        bootstrap(&first, &["1"], &[]).await;
        let _ = instance_id(&second).await;
        assert_eq!(results(&scrape(&first).await), [1.0, 0.0, 0.0, 0.0, 0.0]);
        let samples = scrape(&second).await;
        assert_eq!(results(&samples), [0.0; 5]);
        assert_eq!(phase_counts(&samples), [0.0; 3]);
    }
}

mod catchup {
    use super::graph_counts::{bootstrap, feeder, import, instance_id, source_managed};
    use super::*;

    const CATCHUP: &str = "knotrel_catchup_duration_seconds";

    fn catchup_series(samples: &[Sample]) -> Vec<&Sample> {
        samples
            .iter()
            .filter(|s| s.name.starts_with(CATCHUP))
            .collect()
    }

    fn counts(samples: &[Sample]) -> [f64; 2] {
        CATCHUP_KINDS.map(|kind| {
            value(samples, &format!("{CATCHUP}_count"), &[("kind", kind)])
                .unwrap_or_else(|| panic!("missing {CATCHUP}_count{{kind={kind}}}"))
        })
    }

    fn barrier(instance: &str, generation: u64, seq: u64, pos: &str) -> serde_json::Value {
        serde_json::json!({
            "instance_id": instance,
            "graph_id": "default",
            "generation": generation,
            "feeder_session_id": "s",
            "feeder_epoch": 1,
            "barrier_delivery_sequence": seq,
            "barrier_source_position": pos,
        })
    }

    #[tokio::test]
    async fn series_exist_at_zero_only_in_source_managed_mode() {
        let standalone = router_with_config(config(4));
        assert!(catchup_series(&scrape(&standalone).await).is_empty());

        let samples = scrape(&router_with_config(source_managed())).await;
        let series = catchup_series(&samples);
        assert_eq!(series.len(), 32, "2 kinds of 16 series");
        assert!(series.iter().all(|s| s.value == 0.0), "{series:?}");
        assert_eq!(counts(&samples), [0.0, 0.0]);
        for kind in CATCHUP_KINDS {
            let buckets = series
                .iter()
                .filter(|s| s.name == format!("{CATCHUP}_bucket") && s.labels["kind"] == kind)
                .count();
            assert_eq!(buckets, 14, "{kind}: 13 explicit buckets plus +Inf");
        }
    }

    #[tokio::test]
    async fn family_is_typed_and_described_on_monotonic_clock() {
        let text = send(
            &router_with_config(source_managed()),
            Method::GET,
            "/metrics",
            "",
        )
        .await
        .1;
        assert!(
            text.contains(&format!("# TYPE {CATCHUP} histogram\n")),
            "{text}"
        );
        let help = text
            .lines()
            .find(|line| line.starts_with(&format!("# HELP {CATCHUP} ")))
            .unwrap_or_else(|| panic!("no HELP for {CATCHUP}"));
        assert!(help.contains("monotonic clock"), "{help}");
        assert!(help.contains("not source lag"), "{help}");
    }

    #[tokio::test]
    async fn initial_and_replacement_catchups_count_once_over_http() {
        let app = router_with_config(source_managed());
        let instance = bootstrap(&app, &["1", "2"], &[]).await;
        assert_eq!(counts(&scrape(&app).await), [0.0, 0.0]);

        let (status, _) = feeder(
            &app,
            &instance,
            "/v1/feeder/barrier",
            None,
            barrier(&instance, 1, 0, "p-0"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(counts(&scrape(&app).await), [1.0, 0.0]);

        let replace = import(&instance, "replace", "p-1", &["1"], &[]);
        let (status, _) = feeder(
            &app,
            &instance,
            "/v1/feeder/import",
            Some("\"1.0.p-0\""),
            replace,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(counts(&scrape(&app).await), [1.0, 0.0]);

        let (status, _) = feeder(
            &app,
            &instance,
            "/v1/feeder/barrier",
            None,
            barrier(&instance, 2, 0, "p-1"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(counts(&scrape(&app).await), [1.0, 1.0]);
    }

    #[tokio::test]
    async fn server_instances_count_catchups_independently() {
        let first = router_with_config(source_managed());
        let second = router_with_config(source_managed());
        let first_inst = bootstrap(&first, &["1"], &[]).await;
        let _second_inst = instance_id(&second).await;

        let (status, _) = feeder(
            &first,
            &first_inst,
            "/v1/feeder/barrier",
            None,
            barrier(&first_inst, 1, 0, "p-0"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(counts(&scrape(&first).await), [1.0, 0.0]);
        assert_eq!(counts(&scrape(&second).await), [0.0, 0.0]);
    }
}

/// Every metric name and positive label value used by the shipped alert
/// rules (`examples/observability/prometheus-alerts.yml`, docs/alerting.md)
/// exists in the exposition of a source-managed server with a live session
/// and an imported graph, so renaming a series or label value breaks this
/// test.
#[tokio::test]
async fn alert_rules_reference_only_exported_series() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../examples/observability/prometheus-alerts.yml"
    );
    let rules = std::fs::read_to_string(path).unwrap();
    let app = router_with_config(graph_counts::source_managed());
    graph_counts::bootstrap(&app, &["1", "2"], &[("1", "2")]).await;
    let samples = scrape(&app).await;

    // The PromQL expressions: an `expr:` line and its indented continuation.
    let mut exprs = Vec::new();
    let mut in_block = false;
    for line in rules.lines() {
        let trimmed = line.trim_start();
        if let Some(inline) = trimmed.strip_prefix("expr:") {
            exprs.push(inline.trim().trim_start_matches('|').to_owned());
            in_block = true;
        } else if in_block && line.starts_with("          ") {
            exprs.last_mut().unwrap().push(' ');
            exprs.last_mut().unwrap().push_str(trimmed);
        } else {
            in_block = false;
        }
    }
    assert_eq!(exprs.len(), 10, "{exprs:#?}");

    let is_ident = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let mut metrics = 0;
    let mut values = 0;
    for expr in &exprs {
        for (start, _) in expr.match_indices("knotrel_") {
            if expr[..start].ends_with(is_ident) {
                continue;
            }
            let name: String = expr[start..].chars().take_while(|c| is_ident(*c)).collect();
            assert!(
                samples.iter().any(|s| s.name == name),
                "alert rules reference unexported series {name}"
            );
            metrics += 1;
        }
        let quoted: Vec<(usize, &str)> = expr.match_indices('"').collect();
        for pair in quoted.chunks(2) {
            let [(open, _), (close, _)] = pair else {
                panic!("unbalanced quotes in {expr}");
            };
            let before = expr[..*open].trim_end_matches(['=', '~']);
            let operator = &expr[before.len()..*open];
            if before.ends_with('!') {
                continue; // negative matchers may name any value
            }
            assert!(operator == "=" || operator == "=~", "{expr}");
            let label_start = before.rfind(|c: char| !is_ident(c)).map_or(0, |i| i + 1);
            let label = &before[label_start..];
            // Lazily created series (HTTP counts) are checked against the
            // contract's label domain instead of the exposition.
            let domain: &[&str] = match label {
                "status_class" => &STATUS_CLASSES,
                "route" => &ROUTES,
                "method" => &METHODS,
                _ => &[],
            };
            for value in expr[open + 1..*close].split('|') {
                assert!(
                    domain.contains(&value)
                        || samples
                            .iter()
                            .any(|s| s.labels.get(label).is_some_and(|v| v == value)),
                    "alert rules use {label}={value:?}, which no series exports"
                );
                values += 1;
            }
        }
    }
    assert!(
        metrics >= 12 && values >= 8,
        "{metrics} names, {values} values"
    );
}

/// M6.5 series-count budget: after one warm-up cycle has exercised every
/// path, further churn of node IDs, generations, feeder sessions and epochs,
/// replacement imports, desynchronizations and rejections adds no series.
/// The count also stays within the calculated maximum (contract section 16).
#[tokio::test]
async fn series_count_is_constant_under_sustained_churn() {
    async fn post(
        app: &Router,
        instance: &str,
        path: &str,
        if_match: Option<&str>,
        body: serde_json::Value,
    ) -> (StatusCode, Option<String>) {
        let mut request = Request::post(path)
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-knotrel-instance-id", instance);
        if let Some(etag) = if_match {
            request = request.header(header::IF_MATCH, etag);
        }
        let response = app
            .clone()
            .oneshot(request.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap();
        let etag = response
            .headers()
            .get(header::ETAG)
            .map(|v| v.to_str().unwrap().to_owned());
        (response.status(), etag)
    }

    // Source-managed maximum without lifecycle support or inspection
    // (observability contract section 21): 2187 after the inspection routes,
    // plus 8 per-lane admission series, plus 617 for the per-graph data
    // routes and the `tenant_quota` rejection, plus 528 for the per-graph
    // feeder routes (section 24).
    const CALCULATED_MAX: usize = 3340;
    let app = router_with_config(graph_counts::source_managed());
    let instance = graph_counts::instance_id(&app).await;
    let mut epoch = 0_u64;
    let mut generation = 0_u64;
    let mut etag: Option<String> = None;
    let mut counts = Vec::new();

    for cycle in 0..20_u64 {
        // A new session (takeover) with a higher epoch every cycle.
        epoch += 1;
        let session_id = format!("feeder-{cycle}");
        let common = |generation: u64| {
            serde_json::json!({
                "instance_id": instance, "graph_id": "default", "generation": generation,
                "feeder_session_id": session_id, "feeder_epoch": epoch,
            })
        };
        let merge = |mut base: serde_json::Value, extra: serde_json::Value| {
            base.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            base
        };
        let session = serde_json::json!({
            "instance_id": instance, "feeder_session_id": session_id,
            "feeder_epoch": epoch, "lease_duration_ms": 60_000,
        });
        assert_eq!(
            post(&app, &instance, "/v1/feeder/session", None, session)
                .await
                .0,
            StatusCode::OK
        );
        let heartbeat = serde_json::json!({
            "instance_id": instance, "feeder_session_id": session_id, "feeder_epoch": epoch,
        });
        post(&app, &instance, "/v1/feeder/heartbeat", None, heartbeat).await;

        // Initial or replacement import with fresh node IDs each cycle.
        let base = cycle * 1_000;
        let nodes: Vec<String> = (base..base + 50).map(|n| n.to_string()).collect();
        let edges: Vec<_> = (base..base + 49)
            .map(|n| serde_json::json!({"source": n.to_string(), "target": (n + 1).to_string()}))
            .collect();
        let import = merge(
            serde_json::json!({
                "instance_id": instance, "graph_id": "default",
                "feeder_session_id": session_id, "feeder_epoch": epoch,
            }),
            serde_json::json!({
                "mode": if generation == 0 { "create_only" } else { "replace" },
                "source_id": "pg-1", "source_epoch": format!("ep-{cycle}"),
                "source_position": format!("c{cycle}-0"), "nodes": nodes, "edges": edges,
            }),
        );
        let (status, _) = post(
            &app,
            &instance,
            "/v1/feeder/import",
            etag.as_deref(),
            import,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "cycle {cycle}");
        generation += 1;

        let event = |seq: u64, fields: serde_json::Value| {
            let mut event = serde_json::json!({
                "event_id": format!("c{cycle}-e{seq}"), "delivery_sequence": seq,
                "prev_delivery_sequence": seq - 1, "source_position": format!("c{cycle}-{seq}"),
                "prev_source_position": format!("c{cycle}-{}", seq - 1),
            });
            event
                .as_object_mut()
                .unwrap()
                .extend(fields.as_object().unwrap().clone());
            event
        };
        let events_body = |events: serde_json::Value| {
            merge(
                common(generation),
                serde_json::json!({
                    "source_id": "pg-1", "source_epoch": format!("ep-{cycle}"), "events": events,
                }),
            )
        };
        let batch = serde_json::json!([
            event(
                1,
                serde_json::json!({"op": "link", "source": (base + 900).to_string(), "target": base.to_string()})
            ),
            event(
                2,
                serde_json::json!({"op": "cut", "source": base.to_string(), "target": (base + 1).to_string()})
            ),
            event(3, serde_json::json!({"op": "progress"})),
            event(
                4,
                serde_json::json!({"op": "add_node", "node": (base + 901).to_string()})
            ),
        ]);
        let (status, tag) = post(
            &app,
            &instance,
            "/v1/feeder/events",
            None,
            events_body(batch.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "cycle {cycle}");
        etag = tag;
        // Exact duplicate retry, out-of-order and a failing event.
        post(
            &app,
            &instance,
            "/v1/feeder/events",
            None,
            events_body(batch),
        )
        .await;
        let skip = serde_json::json!([event(9, serde_json::json!({"op": "progress"}))]);
        post(
            &app,
            &instance,
            "/v1/feeder/events",
            None,
            events_body(skip),
        )
        .await;
        let self_loop = serde_json::json!([event(
            5,
            serde_json::json!({"op": "link", "source": "7", "target": "7"})
        )]);
        post(
            &app,
            &instance,
            "/v1/feeder/events",
            None,
            events_body(self_loop),
        )
        .await;

        let barrier = merge(
            common(generation),
            serde_json::json!({
                "barrier_delivery_sequence": 4, "barrier_source_position": format!("c{cycle}-4"),
            }),
        );
        let (_, tag) = post(&app, &instance, "/v1/feeder/barrier", None, barrier).await;
        etag = tag.or(etag);
        // Every third cycle desynchronizes; the next replacement repairs it.
        if cycle % 3 == 2 {
            let gap = merge(
                common(generation),
                serde_json::json!({"failed_delivery_sequence": 5}),
            );
            let (status, tag) = post(&app, &instance, "/v1/feeder/gap", None, gap).await;
            assert!(status.is_success(), "cycle {cycle}");
            etag = tag.or(etag);
        }
        send(
            &app,
            Method::POST,
            "/v1/operations",
            &format!(
                r#"{{"op":"connected","source":"{base}","target":"{}"}}"#,
                base + 49,
            ),
        )
        .await;
        send(&app, Method::GET, "/v1/stats", "").await;
        send(&app, Method::GET, &format!("/v1/nodes/{base}"), "").await;
        counts.push(scrape(&app).await.len());
    }
    // Cycle 0 creates first-use HTTP series and cycle 2 the first gap; after
    // the first full pattern (cycles 0-2) nothing may be added.
    let settled = counts[3];
    assert!(counts[3..].iter().all(|c| *c == settled), "{counts:?}");
    assert!(settled <= CALCULATED_MAX, "{settled} > {CALCULATED_MAX}");
}

/// Per-lane admission metrics (observability contract section 21): every
/// `knotrel_graph_jobs_outstanding` series has exactly one
/// `knotrel_graph_job_capacity` series with the same labels, and the
/// shipped saturation alert divides them lane by lane.
mod lanes {
    use super::*;

    const OUTSTANDING: &str = "knotrel_graph_jobs_outstanding";
    const CAPACITY: &str = "knotrel_graph_job_capacity";

    /// `(held, capacity)` by lane, after checking that numerator and
    /// capacity series pair one-to-one on identical label sets and that no
    /// lane holds more permits than its capacity.
    pub(super) fn occupancy(samples: &[Sample]) -> BTreeMap<String, (f64, f64)> {
        let mut lanes = BTreeMap::new();
        for held in samples.iter().filter(|s| s.name == OUTSTANDING) {
            assert_eq!(held.labels.len(), 1, "{held:?}");
            let lane = held.labels["lane"].clone();
            let capacities: Vec<_> = samples
                .iter()
                .filter(|s| s.name == CAPACITY && s.labels == held.labels)
                .collect();
            assert_eq!(capacities.len(), 1, "capacity series for lane {lane}");
            let capacity = capacities[0].value;
            assert!(capacity >= 1.0, "lane {lane} capacity {capacity}");
            assert!(
                held.value <= capacity,
                "lane {lane}: {} outstanding above capacity {capacity}",
                held.value
            );
            assert!(lanes.insert(lane, (held.value, capacity)).is_none());
        }
        let capacities = samples.iter().filter(|s| s.name == CAPACITY).count();
        assert_eq!(
            capacities,
            lanes.len(),
            "capacity series without a numerator"
        );
        lanes
    }

    #[tokio::test]
    async fn each_mode_exposes_its_lanes_with_their_capacities() {
        let standalone = occupancy(&scrape(&router_with_config(config(4))).await);
        assert_eq!(
            standalone.into_iter().collect::<Vec<_>>(),
            [("shared".to_owned(), (0.0, 4.0))]
        );
        let config = config(4)
            .with_mode(knotrel_server::ServerMode::SourceManaged)
            .with_feeder_reserved_jobs(3)
            .unwrap();
        let source = occupancy(&scrape(&router_with_config(config)).await);
        let expected = [
            ("feeder_control", (0.0, 2.0)),
            ("feeder_data", (0.0, 3.0)),
            ("import", (0.0, 1.0)),
            ("shared", (0.0, 4.0)),
        ];
        let expected: Vec<_> = expected
            .iter()
            .map(|(lane, pair)| ((*lane).to_owned(), *pair))
            .collect();
        assert_eq!(source.into_iter().collect::<Vec<_>>(), expected);
    }

    /// One `selector` of the saturation expression: a metric name with an
    /// optional `{label op "value", ...}` matcher list.
    struct Selector {
        name: String,
        matchers: Vec<(String, String, String)>,
    }

    impl Selector {
        fn parse(text: &str) -> Self {
            let text = text.trim();
            let (name, matchers) = match text.split_once('{') {
                None => (text, ""),
                Some((name, rest)) => (name, rest.strip_suffix('}').expect("closing brace")),
            };
            assert!(
                !name.is_empty()
                    && name
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':'),
                "metric name {name:?}"
            );
            let matchers = matchers
                .split(',')
                .filter(|m| !m.trim().is_empty())
                .map(|m| {
                    let op_at = m.find(['=', '!']).expect("matcher operator");
                    let label = m[..op_at].trim();
                    let rest = &m[op_at..];
                    let op = ["!=", "=~", "!~", "="]
                        .into_iter()
                        .find(|op| rest.starts_with(op))
                        .expect("known matcher operator");
                    let value = rest[op.len()..]
                        .trim()
                        .strip_prefix('"')
                        .and_then(|v| v.strip_suffix('"'))
                        .expect("quoted matcher value");
                    assert!(op == "=" || op == "!=", "only exact matchers are evaluated");
                    (label.to_owned(), op.to_owned(), value.to_owned())
                })
                .collect();
            Self {
                name: name.to_owned(),
                matchers,
            }
        }

        fn select<'a>(&self, samples: &'a [Sample]) -> Vec<&'a Sample> {
            samples
                .iter()
                .filter(|s| s.name == self.name)
                .filter(|s| {
                    self.matchers.iter().all(|(label, op, value)| {
                        let actual = s.labels.get(label).map_or("", String::as_str);
                        (op == "=") == (actual == value)
                    })
                })
                .collect()
        }
    }

    /// The expression of `alert` in the shipped rules file, with block
    /// continuation lines joined.
    fn alert_expr(alert: &str) -> String {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../examples/observability/prometheus-alerts.yml"
        );
        let rules = std::fs::read_to_string(path).unwrap();
        let mut lines = rules
            .lines()
            .skip_while(|line| line.trim() != format!("- alert: {alert}"))
            .skip(1);
        let first = lines.next().expect("alert present").trim();
        let first = first
            .strip_prefix("expr:")
            .expect("expr after alert")
            .trim();
        let mut expr = first.trim_start_matches('|').trim().to_owned();
        for line in lines.take_while(|line| line.starts_with("          ")) {
            expr.push(' ');
            expr.push_str(line.trim());
        }
        expr
    }

    /// Whether `expr` uses one of the PromQL `keywords` as a clause, that is
    /// as a whole word followed (after optional whitespace) by `(`, as in
    /// `on (lane)`, `ignoring(x)` or `by(lane)`.
    fn uses_clause(expr: &str, keywords: &[&str]) -> bool {
        let is_ident = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == ':';
        keywords.iter().any(|keyword| {
            expr.match_indices(keyword).any(|(start, _)| {
                let before = expr[..start].chars().next_back();
                let after = expr[start + keyword.len()..].trim_start();
                !before.is_some_and(is_ident) && after.starts_with('(')
            })
        })
    }

    #[test]
    fn clause_detection_ignores_label_names_and_metric_names() {
        assert!(uses_clause("a / on (lane) b", &["on"]));
        assert!(uses_clause("a / on(lane) b", &["on"]));
        assert!(uses_clause("a /ignoring  (x) b", &["ignoring"]));
        assert!(uses_clause("sum by(lane) (a)", &["by"]));
        assert!(!uses_clause("knotrel_on{lane!=\"import\"} / b", &["on"]));
        assert!(!uses_clause("a{region=\"on\"} / b", &["on"]));
        assert!(!uses_clause("sum without (reason) (a)", &["on", "by"]));
    }

    /// Evaluates `KnotrelQueueSaturated` as Prometheus would: the two
    /// selectors divide with one-to-one vector matching on identical label
    /// sets, so each lane's numerator meets only that lane's capacity.
    fn saturated_lanes(samples: &[Sample]) -> Vec<String> {
        let expr = alert_expr("KnotrelQueueSaturated");
        assert!(
            !uses_clause(&expr, &["on", "ignoring", "by", "without"]),
            "matching must keep every label, lane included: {expr}"
        );
        let (ratio, threshold) = expr.split_once(" > ").expect("comparison");
        let threshold: f64 = threshold.trim().parse().expect("threshold");
        let (numerator, denominator) = ratio.split_once(" / ").expect("division");
        let numerator = Selector::parse(numerator);
        let denominator = Selector::parse(denominator);
        assert_eq!(numerator.name, OUTSTANDING);
        assert_eq!(denominator.name, CAPACITY);
        assert_eq!(
            numerator.matchers, denominator.matchers,
            "both sides must select the same lanes"
        );
        let right = denominator.select(samples);
        let mut firing = Vec::new();
        for left in numerator.select(samples) {
            let matched: Vec<_> = right.iter().filter(|r| r.labels == left.labels).collect();
            assert_eq!(matched.len(), 1, "one-to-one match for {:?}", left.labels);
            if left.value / matched[0].value > threshold {
                firing.push(left.labels["lane"].clone());
            }
        }
        firing
    }

    #[tokio::test]
    async fn alert_expressions_divide_and_count_by_lane() {
        let expr = alert_expr("KnotrelQueueSaturated");
        assert!(
            expr.contains(OUTSTANDING) && expr.contains(CAPACITY),
            "{expr}"
        );
        let busy = alert_expr("KnotrelRequestsRejectedBusy");
        // Drops only `reason`, so `lane` and the scrape target's labels
        // (`instance`, `job`) stay on the alert.
        assert!(busy.starts_with("sum without (reason) ("), "{busy}");
        assert!(!uses_clause(&busy, &["by", "on", "ignoring"]), "{busy}");
        assert!(busy.contains(r#"knotrel_requests_rejected_total{reason="busy"}"#));

        // A healthy source-managed server: every lane is paired and quiet.
        let app = router_with_config(graph_counts::source_managed());
        graph_counts::bootstrap(&app, &["1", "2"], &[("1", "2")]).await;
        let samples = scrape(&app).await;
        assert_eq!(occupancy(&samples).len(), 4);
        assert!(saturated_lanes(&samples).is_empty());
        let mut busy_series: Vec<_> = samples
            .iter()
            .filter(|s| {
                s.name == "knotrel_requests_rejected_total"
                    && s.labels.get("reason").map(String::as_str) == Some("busy")
            })
            .map(|s| s.labels["lane"].as_str())
            .collect();
        busy_series.sort_unstable();
        assert_eq!(busy_series, ["feeder_control", "feeder_data", "shared"]);
    }

    #[cfg(feature = "test-support")]
    mod paused {
        use super::*;
        use knotrel_server::ServerMode;
        use std::time::Duration;

        async fn wait_idle(lifecycle: &Lifecycle) {
            tokio::time::timeout(Duration::from_secs(5), async {
                while lifecycle.outstanding_jobs() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }

        fn events_body(instance: &str, seq: u64) -> serde_json::Value {
            let link = serde_json::json!({"op": "link", "source": "1", "target": "3"});
            graph_counts::events(
                instance,
                1,
                serde_json::json!([graph_counts::event(seq, link)]),
            )
        }

        /// Starts a feeder request whose worker pauses before the graph
        /// lock, holding its lane permit until released.
        async fn hold(
            app: &Router,
            lifecycle: &Lifecycle,
            instance: &str,
            path: &'static str,
            body: serde_json::Value,
        ) -> (
            knotrel_server::WorkerPauseHandle,
            tokio::task::JoinHandle<(StatusCode, serde_json::Value)>,
        ) {
            let mut pause = lifecycle.pause_next_worker();
            let task = tokio::spawn({
                let app = app.clone();
                let instance = instance.to_owned();
                async move { graph_counts::feeder(&app, &instance, path, None, body).await }
            });
            pause.wait_started().await;
            (pause, task)
        }

        /// Ratio per lane; asserts every ratio is at most 1 and that exactly
        /// the lanes in `full` are at 1.
        fn assert_ratios(samples: &[Sample], full: &[&str]) -> BTreeMap<String, (f64, f64)> {
            let lanes = occupancy(samples);
            for (lane, (held, capacity)) in &lanes {
                let ratio = held / capacity;
                assert!(ratio <= 1.0, "lane {lane} ratio {ratio}");
                assert_eq!(
                    ratio == 1.0,
                    full.contains(&lane.as_str()),
                    "lane {lane}: {held}/{capacity}"
                );
            }
            lanes
        }

        fn busy(samples: &[Sample], lane: &str) -> f64 {
            value(
                samples,
                "knotrel_requests_rejected_total",
                &[("reason", "busy"), ("lane", lane)],
            )
            .unwrap()
        }

        /// Source-managed operation with the shared lane full and reserved
        /// feeder permits in use: before per-lane metrics, outstanding (all
        /// lanes) over capacity (shared only) read 2/1 here. Per lane, the
        /// ratio stays at most 1 and reaches 1 only on a lane whose next
        /// admission is refused.
        #[tokio::test]
        async fn saturation_ratio_per_lane_stays_within_one_and_reaches_one_only_when_full() {
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            let config = config(1)
                .with_mode(ServerMode::SourceManaged)
                .with_feeder_reserved_jobs(2)
                .unwrap();
            let app = router_with_lifecycle(config, lifecycle.clone());
            let instance = graph_counts::bootstrap(&app, &["1", "2", "3"], &[]).await;
            wait_idle(&lifecycle).await;
            assert_ratios(&scrape(&app).await, &[]);

            // One reserved feeder permit in use: half of the data lane.
            let (data_a, task_a) = hold(
                &app,
                &lifecycle,
                &instance,
                "/v1/feeder/events",
                events_body(&instance, 1),
            )
            .await;
            let lanes = assert_ratios(&scrape(&app).await, &[]);
            assert_eq!(lanes["feeder_data"], (1.0, 2.0));
            assert!(saturated_lanes(&scrape(&app).await).is_empty());

            // A query fills the shared lane while the feeder job runs.
            let mut pause = lifecycle.pause_next_worker();
            let query = tokio::spawn({
                let app = app.clone();
                async move { send(&app, Method::GET, "/v1/stats", "").await }
            });
            pause.wait_started().await;
            let samples = scrape(&app).await;
            let lanes = assert_ratios(&samples, &["shared"]);
            assert_eq!(lanes["shared"], (1.0, 1.0));
            assert_eq!(lanes["feeder_data"], (1.0, 2.0));
            assert_eq!(lifecycle.outstanding_jobs(), 2, "jobs across lanes");
            assert_eq!(saturated_lanes(&samples), ["shared"]);
            let (status, body) = send(&app, Method::GET, "/v1/stats", "").await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
            let samples = scrape(&app).await;
            assert_eq!(busy(&samples, "shared"), 1.0);
            assert_eq!(busy(&samples, "feeder_data"), 0.0);

            // The control lane still admits a heartbeat, which completes.
            let heartbeat = serde_json::json!({
                "instance_id": instance, "feeder_session_id": "s", "feeder_epoch": 1,
            });
            let (status, body) =
                graph_counts::feeder(&app, &instance, "/v1/feeder/heartbeat", None, heartbeat)
                    .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_ratios(&scrape(&app).await, &["shared"]);

            // The second reserved permit fills the data lane; only then is a
            // feeder request refused for its lane.
            let (data_b, task_b) = hold(
                &app,
                &lifecycle,
                &instance,
                "/v1/feeder/events",
                events_body(&instance, 1),
            )
            .await;
            let samples = scrape(&app).await;
            let lanes = assert_ratios(&samples, &["shared", "feeder_data"]);
            assert_eq!(lanes["feeder_data"], (2.0, 2.0));
            assert_eq!(lanes["feeder_control"], (0.0, 2.0));
            assert_eq!(lanes["import"], (0.0, 1.0));
            assert_eq!(saturated_lanes(&samples), ["shared", "feeder_data"]);
            let (status, _) = graph_counts::feeder(
                &app,
                &instance,
                "/v1/feeder/events",
                None,
                events_body(&instance, 1),
            )
            .await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            let samples = scrape(&app).await;
            assert_eq!(busy(&samples, "feeder_data"), 1.0);
            assert_eq!(busy(&samples, "shared"), 1.0);
            assert_eq!(busy(&samples, "feeder_control"), 0.0);

            pause.release();
            data_a.release();
            data_b.release();
            assert_eq!(query.await.unwrap().0, StatusCode::OK);
            // Both events requests ran to their own outcomes (one applies,
            // the other is out of order); only admission is tested here.
            let _ = task_a.await.unwrap();
            let _ = task_b.await.unwrap();
            wait_idle(&lifecycle).await;
            let lanes = assert_ratios(&scrape(&app).await, &[]);
            assert!(lanes.values().all(|(held, _)| *held == 0.0), "{lanes:?}");
        }

        /// The control lane (2 permits) is full only with two session or
        /// heartbeat jobs in flight; the third is refused as `busy` on that
        /// lane while the other lanes stay admissible.
        #[tokio::test]
        async fn feeder_control_lane_is_full_only_with_both_permits_held() {
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            let app = router_with_lifecycle(graph_counts::source_managed(), lifecycle.clone());
            let instance = graph_counts::bootstrap(&app, &["1"], &[]).await;
            wait_idle(&lifecycle).await;
            let heartbeat = || {
                serde_json::json!({
                    "instance_id": instance, "feeder_session_id": "s", "feeder_epoch": 1,
                })
            };
            let (first, task_first) = hold(
                &app,
                &lifecycle,
                &instance,
                "/v1/feeder/heartbeat",
                heartbeat(),
            )
            .await;
            let lanes = assert_ratios(&scrape(&app).await, &[]);
            assert_eq!(lanes["feeder_control"], (1.0, 2.0));
            let (second, task_second) = hold(
                &app,
                &lifecycle,
                &instance,
                "/v1/feeder/heartbeat",
                heartbeat(),
            )
            .await;
            let samples = scrape(&app).await;
            let lanes = assert_ratios(&samples, &["feeder_control"]);
            assert_eq!(lanes["feeder_control"], (2.0, 2.0));
            assert_eq!(saturated_lanes(&samples), ["feeder_control"]);

            let (status, _) =
                graph_counts::feeder(&app, &instance, "/v1/feeder/heartbeat", None, heartbeat())
                    .await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            let (status, body) = send(&app, Method::GET, "/v1/stats", "").await;
            assert_eq!(status, StatusCode::OK, "{body}");
            let samples = scrape(&app).await;
            assert_eq!(busy(&samples, "feeder_control"), 1.0);
            assert_eq!(busy(&samples, "shared"), 0.0);
            assert_eq!(busy(&samples, "feeder_data"), 0.0);

            first.release();
            second.release();
            assert_eq!(task_first.await.unwrap().0, StatusCode::OK);
            assert_eq!(task_second.await.unwrap().0, StatusCode::OK);
            wait_idle(&lifecycle).await;
            assert_ratios(&scrape(&app).await, &[]);
        }

        /// The import lane is full exactly while an import holds the single
        /// import permit, and its refusal is `import_capacity` on that lane.
        #[tokio::test]
        async fn import_lane_is_full_only_while_an_import_holds_its_permit() {
            let lifecycle = Lifecycle::new();
            lifecycle.mark_ready();
            let app = router_with_lifecycle(graph_counts::source_managed(), lifecycle.clone());
            let instance = graph_counts::bootstrap(&app, &["1"], &[]).await;
            wait_idle(&lifecycle).await;
            let replace = graph_counts::import(&instance, "replace", "p-9", &["1", "2"], &[]);
            let (import, task) =
                hold(&app, &lifecycle, &instance, "/v1/feeder/import", replace).await;
            let samples = scrape(&app).await;
            let lanes = assert_ratios(&samples, &["import"]);
            assert_eq!(lanes["import"], (1.0, 1.0));
            assert_eq!(lanes["shared"], (0.0, 4.0));
            assert!(saturated_lanes(&samples).is_empty(), "import is excluded");
            let again = graph_counts::import(&instance, "replace", "p-9", &["1"], &[]);
            let (status, _) =
                graph_counts::feeder(&app, &instance, "/v1/feeder/import", None, again).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(
                value(
                    &scrape(&app).await,
                    "knotrel_requests_rejected_total",
                    &[("reason", "import_capacity"), ("lane", "import")],
                ),
                Some(1.0)
            );
            import.release();
            let _ = task.await.unwrap();
            wait_idle(&lifecycle).await;
            assert_ratios(&scrape(&app).await, &[]);
        }
    }
}

/// B2 query limiter series (observability contract §22): registered only
/// with `KNOTREL_MAX_CONCURRENT_QUERIES`, one wait observation per limited
/// query request, writers never observed, and no request left waiting.
#[tokio::test]
async fn query_limiter_series_exist_only_when_configured() {
    let limited = router_with_config(config(4).with_max_concurrent_queries(Some(2)).unwrap());
    let (status, _) = send(&limited, Method::POST, "/v1/operations", LINK).await;
    assert_eq!(status, StatusCode::OK);
    let query = r#"{"op":"connected","source":"1","target":"2"}"#;
    let (status, body) = send(&limited, Method::POST, "/v1/operations", query).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = send(
        &limited,
        Method::POST,
        "/v1/batch",
        &format!(r#"{{"operations":[{query},{query}]}}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let samples = scrape(&limited).await;
    assert_eq!(
        value(&samples, "knotrel_query_limiter_wait_seconds_count", &[]),
        Some(2.0),
        "one observation per all-query request, none for the writer"
    );
    assert_eq!(
        value(&samples, "knotrel_query_limiter_waiting", &[]),
        Some(0.0)
    );

    let unlimited = router_with_config(config(4));
    send(&unlimited, Method::POST, "/v1/operations", LINK).await;
    send(&unlimited, Method::POST, "/v1/operations", query).await;
    let samples = scrape(&unlimited).await;
    assert!(
        !samples
            .iter()
            .any(|s| s.name.starts_with("knotrel_query_limiter")),
        "no limiter series without the setting"
    );
}
