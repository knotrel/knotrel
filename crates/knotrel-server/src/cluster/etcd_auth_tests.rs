//! The detection bound of an unexpected disable of etcd authentication,
//! measured against a real etcd ([ADR 0035] decision 1): a node in
//! `password` mode serves while root runs `etcdctl auth disable` 20 times,
//! each at a random offset in the probe interval. The test measures the
//! time from etcd's answer to the node's `/ready` turning 503 and fails on
//! any value above the bound, 10 seconds, plus 1 second of scheduling
//! slack. After each run root turns authentication on again and the node
//! joins again through the normal claim path.
//!
//! The deterministic check of the same bound, at every phase of the probe
//! interval, is `node_tests::auth` on the in-memory control plane.
//!
//! **Leader changes.** When `KNOTREL_TEST_ETCD_AUTH_HOOK` is set, the test
//! runs it with `sh -c` right after each disable, while it measures, for
//! example a command that moves the etcd leader. `scripts/etcd-stall-check.sh`
//! runs this test against a three-member etcd with a leader move.
//!
//! The test runs only against the authentication etcd of
//! `scripts/start-test-etcd.sh`: `KNOTREL_TEST_ETCD_AUTH_ENDPOINTS`, with
//! `KNOTREL_TEST_ETCD_CA` and a client certificate without a common name in
//! `KNOTREL_TEST_ETCD_AUTH_CERT` and `KNOTREL_TEST_ETCD_AUTH_KEY`. Without
//! them it returns at once; with `KNOTREL_TEST_ETCD_REQUIRED=1` a missing
//! setting fails instead. It resets that etcd (authentication off, no key
//! under `/knotrel/`, no user or role but root), so it must not run
//! together with `knotrel-cluster`'s `tests/etcd_auth.rs`.
//!
//! [ADR 0035]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md

use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::http::StatusCode;
use knotrel_cluster::{ControlPlane, EtcdAuth, EtcdConfig, EtcdControlPlane, MemoryControlPlane};
use serde_json::{Value, json};

use crate::EtcdAuthMode;
use crate::migration::test_support::{Build, Node, node_built, send};

const PREFIX: &str = "/knotrel/";
const ROOT_PASSWORD: &str = "root-test-password";
const PASSWORD: &str = "n1-secret";
/// The bound of ADR 0035 plus 1 second of scheduling slack.
const LIMIT: Duration = Duration::from_secs(11);
const RUNS: usize = 20;

fn setting(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

#[derive(Clone)]
struct Settings {
    endpoints: Vec<String>,
    ca: String,
    cert: String,
    key: String,
}

impl Settings {
    fn read() -> Option<Self> {
        let settings = [
            "KNOTREL_TEST_ETCD_AUTH_ENDPOINTS",
            "KNOTREL_TEST_ETCD_CA",
            "KNOTREL_TEST_ETCD_AUTH_CERT",
            "KNOTREL_TEST_ETCD_AUTH_KEY",
        ]
        .map(setting);
        let configured = settings.iter().all(Option::is_some);
        assert!(
            configured || setting("KNOTREL_TEST_ETCD_REQUIRED").is_none(),
            "KNOTREL_TEST_ETCD_REQUIRED is set but the etcd authentication settings are missing"
        );
        let [endpoints, ca, cert, key] = settings;
        Some(Self {
            endpoints: endpoints?.split(',').map(str::to_owned).collect(),
            ca: ca?,
            cert: cert?,
            key: key?,
        })
    }
}

fn b64(text: &str) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in text.as_bytes().chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0_u32, |n, (i, &byte)| n | u32::from(byte) << (16 - 8 * i));
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(char::from(ALPHABET[(n >> (18 - 6 * i) & 63) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// The end of the range of keys starting with `prefix`.
fn prefix_end(prefix: &str) -> String {
    let mut bytes = prefix.as_bytes().to_vec();
    *bytes.last_mut().unwrap() += 1;
    String::from_utf8(bytes).unwrap()
}

/// Root, administering etcd through its JSON gateway as `etcdctl` would.
struct Root {
    settings: Settings,
    token: Option<String>,
}

impl Root {
    fn curl(&self, path: &str, body: &Value, token: Option<&str>) -> Value {
        let url = format!("{}{path}", self.settings.endpoints[0]);
        let mut command = Command::new("curl");
        command
            .args(["-s", "--max-time", "10", "--cacert", &self.settings.ca])
            .args(["--cert", &self.settings.cert, "--key", &self.settings.key])
            .args(["-X", "POST", &url, "-d", &body.to_string()]);
        if let Some(token) = token {
            command.args(["-H", &format!("Authorization: {token}")]);
        }
        let output = command.output().expect("curl runs");
        assert!(output.status.success(), "curl {path}: {output:?}");
        serde_json::from_slice(&output.stdout).unwrap()
    }

    fn call(&self, path: &str, body: &Value) -> Value {
        let answer = self.curl(path, body, self.token.as_deref());
        if let Some(code) = answer.get("code").and_then(Value::as_u64) {
            assert_eq!(code, 0, "{path} {body}: {answer}");
        }
        answer
    }

    fn names(&self, path: &str, field: &str) -> Vec<String> {
        let answer = self.call(path, &json!({}));
        answer[field]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|name| name.as_str().map(str::to_owned))
            .collect()
    }

    fn authenticate(&mut self) {
        let answer = self.curl(
            "/v3/auth/authenticate",
            &json!({"name": "root", "password": ROOT_PASSWORD}),
            None,
        );
        self.token = Some(answer["token"].as_str().expect("root authenticates").into());
    }

    /// Root on a reset store with user `n1` and the roles of decision 3.
    fn reset(settings: Settings) -> Self {
        let mut root = Self {
            settings,
            token: None,
        };
        let probe = root.curl(
            "/v3/kv/range",
            &json!({"key": b64("/"), "count_only": true}),
            None,
        );
        if probe["message"]
            .as_str()
            .is_some_and(|message| message.contains("user name is empty"))
        {
            root.authenticate();
            root.disable();
        }
        for user in root.names("/v3/auth/user/list", "users") {
            root.call("/v3/auth/user/delete", &json!({"name": user}));
        }
        for role in root.names("/v3/auth/role/list", "roles") {
            root.call("/v3/auth/role/delete", &json!({"role": role}));
        }
        let leases = root.call("/v3/lease/leases", &json!({}));
        for lease in leases["leases"].as_array().into_iter().flatten() {
            root.call("/v3/lease/revoke", &json!({"ID": lease["ID"]}));
        }
        root.call(
            "/v3/kv/deleterange",
            &json!({"key": b64(PREFIX), "range_end": b64(&prefix_end(PREFIX))}),
        );
        for (user, password, roles) in [
            ("root", ROOT_PASSWORD, &["root"][..]),
            (
                "n1",
                PASSWORD,
                &["knotrel-read", "knotrel-write", "knotrel-node-n1"],
            ),
        ] {
            root.call(
                "/v3/auth/user/add",
                &json!({"name": user, "password": password}),
            );
            for role in roles {
                let _ = root.curl("/v3/auth/role/add", &json!({"name": role}), None);
                root.call("/v3/auth/user/grant", &json!({"user": user, "role": role}));
            }
        }
        let admin = format!("{PREFIX}admin/");
        let nodes = format!("{PREFIX}nodes/");
        let end = prefix_end(PREFIX);
        let grants = [
            ("knotrel-read", "READ", PREFIX.to_owned(), Some(end.clone())),
            (
                "knotrel-write",
                "WRITE",
                PREFIX.to_owned(),
                Some(admin.clone()),
            ),
            (
                "knotrel-write",
                "WRITE",
                prefix_end(&admin),
                Some(nodes.clone()),
            ),
            ("knotrel-write", "WRITE", prefix_end(&nodes), Some(end)),
            ("knotrel-node-n1", "WRITE", format!("{nodes}n1"), None),
        ];
        for (role, perm, key, range_end) in grants {
            let mut perm = json!({"permType": perm, "key": b64(&key)});
            if let Some(range_end) = range_end {
                perm["range_end"] = json!(b64(&range_end));
            }
            root.call("/v3/auth/role/grant", &json!({"name": role, "perm": perm}));
        }
        root
    }

    /// `etcdctl auth enable`.
    fn enable(&mut self) {
        self.call("/v3/auth/enable", &json!({}));
        self.authenticate();
    }

    /// `etcdctl auth disable`.
    fn disable(&mut self) {
        self.call("/v3/auth/disable", &json!({}));
        self.token = None;
    }
}

async fn ready(node: &Node) -> StatusCode {
    send(node, "GET", "/ready", None, None).await.status
}

/// A pseudo-random number generator for the offsets (xorshift64), seeded
/// from the clock; the offsets are printed with the measurements.
struct Offsets(u64);

impl Offsets {
    fn next(&mut self, below: Duration) -> Duration {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        let millis = u64::try_from(below.as_millis()).unwrap();
        Duration::from_millis(self.0 % millis)
    }
}

// Ignored by default, so it runs only in a process of its own (the
// cluster-etcd workflow and scripts/coverage.sh name it with `--ignored`).
// It spawns `curl` and a hook. On Linux a spawned child holds copies of every
// file descriptor of this process until it execs, and an advisory lock
// (`flock`) belongs to the open file description, so the data directories and
// logs that other tests of this binary have just released would stay locked
// for that moment, and their servers could be refused at random.
#[ignore = "spawns processes; run alone with --ignored (cluster-etcd workflow, coverage)"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn on_etcd_an_unexpected_disable_turns_ready_to_503_within_the_bound() {
    let Some(settings) = Settings::read() else {
        return;
    };
    let mut root = Root::reset(settings.clone());
    root.enable();
    let file = std::env::temp_dir().join(format!("knotrel-etcd-auth-bound-{}", std::process::id()));
    std::fs::write(&file, format!("{PASSWORD}\n")).unwrap();
    let mut config = EtcdConfig::new(
        settings.endpoints.clone(),
        settings.ca.clone(),
        settings.cert.clone(),
        settings.key.clone(),
    );
    config.prefix = PREFIX.to_owned();
    let plane = EtcdControlPlane::connect_with_auth(config, EtcdAuth::password("n1", &file))
        .expect("valid etcd settings");
    let password_file = file.clone();
    let build = Build {
        plane: Some(Arc::new(plane) as Arc<dyn ControlPlane>),
        background: true,
        settings: Some(Box::new(move |settings| {
            settings
                .with_etcd_auth(EtcdAuthMode::Password, Some(password_file))
                .unwrap()
        })),
        ..Build::default()
    };
    // The in-memory control plane only gives the node a client it does not
    // use.
    let node = node_built(&MemoryControlPlane::new(), "n1", build).await;

    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let mut offsets = Offsets(u64::try_from(seed % u128::from(u64::MAX)).unwrap() | 1);
    let mut measured = Vec::new();
    for run in 0..RUNS {
        // Serving, with a lease, before each disable.
        let joined = Instant::now();
        while ready(&node).await != StatusCode::OK {
            assert!(
                joined.elapsed() < Duration::from_secs(30),
                "run {run}: the node did not join again"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let offset = offsets.next(crate::cluster::AUTH_PROBE_INTERVAL);
        tokio::time::sleep(offset).await;
        root.disable();
        let answered = Instant::now();
        let hook = setting("KNOTREL_TEST_ETCD_AUTH_HOOK").map(|hook| {
            std::thread::spawn(move || {
                let status = Command::new("sh").args(["-c", &hook]).status();
                assert!(status.is_ok_and(|status| status.success()), "{hook}");
            })
        });
        while ready(&node).await == StatusCode::OK {
            assert!(
                answered.elapsed() <= LIMIT,
                "run {run}: not detected within {LIMIT:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let detected = answered.elapsed();
        if let Some(hook) = hook {
            hook.join().expect("the hook ran");
        }
        assert!(!node.cluster().has_valid_lease(), "run {run}");
        measured.push((offset, detected));
        root.enable();
    }
    eprintln!("offset before the disable -> time to /ready 503:");
    for (run, (offset, detected)) in measured.iter().enumerate() {
        eprintln!("  run {run:2}: {offset:>6.3?} -> {detected:.3?}");
    }
    let worst = measured
        .iter()
        .map(|(_, detected)| *detected)
        .max()
        .unwrap();
    eprintln!("worst: {worst:.3?} (limit {LIMIT:?})");
    assert!(worst <= LIMIT);
    root.disable();
    let _ = std::fs::remove_file(file);
}
