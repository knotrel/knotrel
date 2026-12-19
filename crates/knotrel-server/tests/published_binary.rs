//! The published binary of v1.5, started with a data directory and no
//! cluster setting, serves the single-node configuration with no etcd
//! (ADR 0032 decision 3, test plan on issue #161).
//!
//! It is a test binary of its own, apart from `single_node_contract.rs`. On
//! Linux, a spawned child briefly inherits the parent's open files until it
//! starts the new program, so a lock file another test had just released
//! could still look held. Functional checks only; no performance claim.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

#[path = "common/listening.rs"]
mod listening;

use listening::{ANY_LOOPBACK_PORT, ServerLog};

/// The `X-Knotrel-*` response headers of v1.4. A response of this file that
/// carries any other one fails, so a cluster header cannot appear unnoticed.
const RESPONSE_HEADERS_1_4: [&str; 6] = [
    "x-knotrel-generation",
    "x-knotrel-graph-id",
    "x-knotrel-instance-id",
    "x-knotrel-source-position",
    "x-knotrel-state-version",
    "x-knotrel-sync-status",
];

/// A fresh, empty directory removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "knotrel-single-node-contract-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// `true` for `g_` followed by a lowercase, hyphenated UUID v4.
fn is_graph_id(id: &str) -> bool {
    let Some(uuid) = id.strip_prefix("g_") else {
        return false;
    };
    let groups: Vec<&str> = uuid.split('-').collect();
    let lengths = groups.iter().map(|group| group.len()).collect::<Vec<_>>();
    let lower_hex = |group: &&str| {
        group
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    };
    lengths == [8, 4, 4, 4, 12]
        && groups.iter().all(lower_hex)
        && groups[2].starts_with('4')
        && groups[3].starts_with(['8', '9', 'a', 'b'])
}

/// One HTTP/1.1 request with `Connection: close`; returns the status and
/// the body, or `None` while the server does not accept connections.
fn http(address: SocketAddr, method: &str, path: &str, body: &str) -> Option<(u16, Value)> {
    let mut stream = TcpStream::connect(address).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .ok()?;
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    let status = response.get(9..12)?.parse().ok()?;
    let (head, body) = response.split_once("\r\n\r\n")?;
    let head = head.to_ascii_lowercase();
    for line in head.lines().skip(1) {
        let name = line.split(':').next().unwrap_or("");
        if name.starts_with("x-knotrel-") {
            assert!(RESPONSE_HEADERS_1_4.contains(&name), "header {name}");
        }
    }
    Some((status, serde_json::from_str(body).unwrap_or(Value::Null)))
}

/// The published binary, started with a data directory and no cluster
/// setting, kills itself when dropped.
struct Binary {
    child: Child,
    address: SocketAddr,
    log: ServerLog,
}

impl Binary {
    fn start(dir: &TempDir) -> Self {
        let log = ServerLog::new("published-binary");
        let mut command = Command::new(env!("CARGO_BIN_EXE_knotrel-server"));
        command
            .env_clear()
            .env("KNOTREL_ADDR", ANY_LOOPBACK_PORT)
            .env("KNOTREL_DATA_DIR", dir.path())
            .env("LOG_FORMAT", "json")
            .stdout(log.stdio())
            .stderr(Stdio::null());
        for name in ["LLVM_PROFILE_FILE", "SYSTEMROOT", "TEMP", "TMP"] {
            if let Ok(value) = std::env::var(name) {
                command.env(name, value);
            }
        }
        let mut binary = Self {
            child: command.spawn().unwrap(),
            address: SocketAddr::from(([127, 0, 0, 1], 0)),
            log,
        };
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(status) = binary.child.try_wait().unwrap() {
                panic!(
                    "the server exited before becoming ready: {status}\nserver stdout:\n{}",
                    binary.log.text()
                );
            }
            if binary.address.port() == 0
                && let Some(bound) = binary.log.address()
            {
                binary.address = bound;
            }
            if binary.address.port() != 0
                && let Some((200, _)) = http(binary.address, "GET", "/ready", "")
            {
                return binary;
            }
            assert!(Instant::now() < deadline, "the server never became ready");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn call(&self, method: &str, path: &str, body: &str) -> (u16, Value) {
        http(self.address, method, path, body).expect("the server answers")
    }
}

impl Drop for Binary {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// ADR 0032 decision 3: the published binary starts and serves the
/// single-node configuration with no etcd anywhere. Its `/v1/info` is the
/// 1.4 body, and a durable graph keeps an acknowledged write and its key
/// across a kill.
#[test]
fn the_published_binary_serves_without_etcd() {
    let dir = TempDir::new("binary");
    let binary = Binary::start(&dir);
    let (status, info) = binary.call("GET", "/v1/info", "");
    assert_eq!(status, 200);
    let mut keys: Vec<&str> = info
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "engine",
            "experimental",
            "max_batch_operations",
            "max_body_bytes",
            "max_edges",
            "max_nodes",
            "max_pending_jobs"
        ],
        "{info}"
    );
    let (status, created) = binary.call("POST", "/v1/graphs", r#"{"mode":"durable"}"#);
    assert_eq!(status, 201, "{created}");
    let id = created["id"].as_str().unwrap().to_owned();
    assert!(is_graph_id(&id), "{id}");
    let operations = format!("/v1/graphs/{id}/operations");
    let (status, linked) = binary.call(
        "POST",
        &operations,
        r#"{"op":"link","source":"1","target":"2"}"#,
    );
    assert_eq!(status, 200, "{linked}");
    drop(binary);

    let binary = Binary::start(&dir);
    let (status, connected) = binary.call(
        "POST",
        &operations,
        r#"{"op":"connected","source":"1","target":"2"}"#,
    );
    assert_eq!(status, 200, "{connected}");
    assert_eq!(connected["connected"], true);
    let (status, stats) = binary.call("GET", &format!("/v1/graphs/{id}/stats"), "");
    assert_eq!(status, 200);
    assert_eq!(stats["state_version"], "1", "{stats}");
}
