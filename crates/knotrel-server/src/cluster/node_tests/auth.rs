//! Per-node etcd authentication on the in-memory control plane
//! ([ADR 0035] decision 1): the deterministic check of the detection bound
//! of an unexpected disable, the fail-closed response, the return through
//! the normal claim path, the rollback record, the startup refusal and the
//! record of a `transition` node.
//!
//! Time is Tokio's paused clock, so the probe and renewal tasks run at
//! their real intervals and the measured delays are exact. The control
//! plane's lease clock moves only when a test moves it.
//!
//! [ADR 0035]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md

use super::*;
use crate::EtcdAuthMode;

/// The bound of ADR 0035: one probe interval plus one request timeout.
const BOUND: Duration = Duration::from_secs(10);

/// A password file of its own for each call: tests run in parallel, and a
/// file rewritten by one test could be read empty by another.
fn password_file() -> std::path::PathBuf {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let path =
        std::env::temp_dir().join(format!("knotrel-etcd-password-{}-{n}", std::process::id()));
    std::fs::write(&path, "secret\n").unwrap();
    path
}

/// A joined `password` node, with its background tasks, on `plane` (whose
/// authentication is on), holding one graph it created.
async fn serving(plane: &MemoryControlPlane, test: &str) -> (Node, String) {
    plane.set_auth_enabled(true);
    let node = Build {
        timing: Some(LeaseTiming::standard()),
        auth: kc::EtcdAuth::password("n1", "/unused"),
        settings: |settings| {
            settings
                .with_etcd_auth(EtcdAuthMode::Password, Some(password_file()))
                .unwrap()
        },
        ..build("n1", test)
    }
    .service(plane);
    assert!(
        eventually(async || node.cluster().has_valid_lease()).await,
        "the node did not join"
    );
    let id = create(&node, json!({})).await;
    (node, id)
}

async fn ready(node: &Node) -> StatusCode {
    send(node, "GET", "/ready", &[], None).await.0
}

/// Whether `node` answers a write to graph `id`.
async fn writes(node: &Node, id: &str) -> bool {
    let path = format!("/v1/graphs/{id}/operations");
    let (status, _, body) = send(node, "POST", &path, &[], Some(link())).await;
    if status == StatusCode::OK {
        return true;
    }
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "graph_owner_unavailable", "{body}");
    false
}

#[tokio::test(start_paused = true)]
async fn an_unexpected_disable_stops_the_node_within_the_bound_at_every_phase() {
    let _logs = quiet_logs();
    // Every phase of the probe interval, in steps of a tenth of it.
    for step in 0..10_u32 {
        let plane = MemoryControlPlane::new();
        let (node, id) = serving(&plane, &format!("auth-bound-{step}")).await;
        assert_eq!(ready(&node).await, StatusCode::OK);
        assert!(writes(&node, &id).await);

        tokio::time::sleep(AUTH_PROBE_INTERVAL / 10 * step).await;
        plane.set_auth_enabled(false);
        let disabled = tokio::time::Instant::now();
        while ready(&node).await == StatusCode::OK {
            assert!(disabled.elapsed() <= BOUND, "not detected within {BOUND:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let detected = disabled.elapsed();
        assert!(
            detected <= AUTH_PROBE_INTERVAL + AUTH_PROBE_TIMEOUT,
            "phase {step}: {detected:?}"
        );
        let (_, _, body) = send(&node, "GET", "/ready", &[], None).await;
        assert_eq!(body["status"], "unavailable");

        // Stopped serving at once, without waiting for the lease deadline.
        assert!(!node.cluster().has_valid_lease());
        assert!(!writes(&node, &id).await);

        // No write after the detection, keep-alives included: the store
        // does not change, and the lease, last renewed at lease-clock time
        // 0 (expiry at 10 s), is not renewed at 5 s while the node keeps
        // trying for 30 s.
        let revision = plane.connect().current_revision().await.unwrap();
        plane.clock().advance(Duration::from_secs(5));
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(
            plane.connect().current_revision().await.unwrap(),
            revision,
            "phase {step}: a write was applied after the detection"
        );
        assert_eq!(plane.advance(Duration::from_secs(6)), 1, "phase {step}");
        assert_eq!(ready(&node).await, StatusCode::SERVICE_UNAVAILABLE);
    }
}

#[tokio::test(start_paused = true)]
async fn the_node_joins_again_through_the_claim_path_once_authentication_is_on() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let (node, id) = serving(&plane, "auth-rejoin").await;
    let first = node.cluster().lease().unwrap().0;
    plane.set_auth_enabled(false);
    assert!(eventually(async || ready(&node).await == StatusCode::SERVICE_UNAVAILABLE).await);

    // On again before the abandoned lease expired: the node revokes it,
    // joins with a new lease and claims its graph again.
    plane.set_auth_enabled(true);
    assert!(eventually(async || ready(&node).await == StatusCode::OK).await);
    assert!(eventually(async || writes(&node, &id).await).await);
    let second = node.cluster().lease().unwrap().0;
    assert_ne!(first, second);
    let claim = node
        .client
        .claim_of(graph(&id))
        .await
        .unwrap()
        .expect("claimed again");
    assert_eq!(claim.value.lease, second);
    assert_eq!(claim.value.epoch, kc::Epoch::new(2));
}

#[tokio::test(start_paused = true)]
async fn a_rollback_record_read_while_on_lets_the_node_continue() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let (node, id) = serving(&plane, "auth-rollback").await;
    // Root writes the record while authentication is on; the node reads it
    // at its next probe.
    plane.set_rollback_record(true);
    tokio::time::sleep(AUTH_PROBE_INTERVAL * 2).await;
    plane.set_auth_enabled(false);
    tokio::time::sleep(BOUND * 2).await;
    assert_eq!(ready(&node).await, StatusCode::OK);
    assert!(node.cluster().has_valid_lease());
    assert!(writes(&node, &id).await);

    // Deleting the record before the disable cancels the rollback.
    let plane = MemoryControlPlane::new();
    let (node, _) = serving(&plane, "auth-rollback-cancelled").await;
    plane.set_rollback_record(true);
    tokio::time::sleep(AUTH_PROBE_INTERVAL * 2).await;
    plane.set_rollback_record(false);
    tokio::time::sleep(AUTH_PROBE_INTERVAL * 2).await;
    plane.set_auth_enabled(false);
    assert!(eventually(async || ready(&node).await == StatusCode::SERVICE_UNAVAILABLE).await);
}

#[tokio::test]
async fn a_password_node_refuses_to_start_with_authentication_off() {
    let plane = MemoryControlPlane::new();
    let password = Build {
        auth: kc::EtcdAuth::password("n1", "/unused"),
        settings: |settings| {
            settings
                .with_etcd_auth(EtcdAuthMode::Password, Some(password_file()))
                .unwrap()
        },
        ..build("n1", "auth-startup")
    }
    .service(&plane);
    let checked = password.config.verify_etcd_cluster().await;
    let error = checked.unwrap_err().to_string();
    assert!(error.contains("KNOTREL_CLUSTER_ETCD_AUTH"), "{error}");
    assert!(error.contains("authentication off"), "{error}");

    // With authentication on, it starts.
    plane.set_auth_enabled(true);
    let password = Build {
        auth: kc::EtcdAuth::password("n2", "/unused"),
        settings: |settings| {
            settings
                .with_etcd_auth(EtcdAuthMode::Password, Some(password_file()))
                .unwrap()
        },
        ..build("n2", "auth-startup")
    }
    .service(&plane);
    password.config.verify_etcd_cluster().await.unwrap();
}

#[tokio::test]
async fn a_transition_node_records_that_it_saw_authentication_on() {
    let plane = MemoryControlPlane::new();
    let transition = |plane: &MemoryControlPlane, seen: bool| {
        Build {
            auth: kc::EtcdAuth::transition("n1", "/unused", seen),
            settings: |settings| {
                settings
                    .with_etcd_auth(EtcdAuthMode::Transition, Some(password_file()))
                    .unwrap()
            },
            ..build("n1", "auth-transition")
        }
        .service(plane)
    };
    // Authentication off: the node starts and works without a token.
    let node = transition(&plane, false);
    node.config.verify_etcd_cluster().await.unwrap();
    assert!(!auth_seen(&node.dir));
    assert_eq!(
        node.cluster().probe_auth().await,
        Some(AuthProbe::Migrating)
    );
    node.cluster().join().await.unwrap();
    assert!(!node.cluster().auth_fenced());

    // The operator turns it on: the node authenticates and records it.
    plane.set_auth_enabled(true);
    assert_eq!(
        node.cluster().probe_auth().await,
        Some(AuthProbe::Enabled { rollback: false })
    );
    assert!(auth_seen(&node.dir));
    // From now on it behaves as `password`: a disable fences it...
    plane.set_auth_enabled(false);
    assert_eq!(node.cluster().probe_auth().await, Some(AuthProbe::Disabled));
    assert!(node.cluster().auth_fenced());
    assert!(!node.cluster().has_valid_lease());
    // ...even after a restart, which reads the record.
    let dir = node.dir.clone();
    drop(node);
    std::fs::create_dir_all(&dir).unwrap();
    record_auth_seen(&dir).unwrap();
    let link = ControlPlaneLink {
        plane: Arc::new(plane.connect_with_auth(&kc::EtcdAuth::transition(
            "n1",
            "/unused",
            auth_seen(&dir),
        ))),
        clock: Arc::new(SystemClock),
        timing: LeaseTiming::standard(),
        background: false,
        etcd_auth: EtcdAuthMode::Transition,
    };
    let error = verify_etcd_auth(&link, &dir).await.unwrap_err();
    assert!(error.contains("authentication off"), "{error}");

    // `none` deletes the record.
    let none = ControlPlaneLink {
        etcd_auth: EtcdAuthMode::None,
        ..link
    };
    verify_etcd_auth(&none, &dir).await.unwrap();
    assert!(!auth_seen(&dir));
    verify_etcd_auth(&none, &dir).await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_node_without_authentication_probes_nothing() {
    let plane = MemoryControlPlane::new();
    let node = node(&plane, "n1", "auth-none").await;
    assert_eq!(node.cluster().probe_auth().await, Some(AuthProbe::NotUsed));
    // An unreachable etcd proves nothing either way.
    let plane = MemoryControlPlane::new();
    plane.set_auth_enabled(true);
    let password = Build {
        auth: kc::EtcdAuth::password("n1", "/unused"),
        ..build("n1", "auth-unreachable")
    }
    .service(&plane);
    password.client.set_reachable(false);
    assert_eq!(password.cluster().probe_auth().await, None);
    assert!(!password.cluster().auth_fenced());
}
