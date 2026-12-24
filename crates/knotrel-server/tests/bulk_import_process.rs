//! The bulk import (ADR 0048, #455) against the real binary: a body that
//! arrives slowly or stops, one import at a time, and a server killed while
//! it receives, stages or publishes an import. Whatever the moment of the
//! kill, the restarted graph is empty or complete, and complete once the
//! import was answered.
#![cfg(unix)]

use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};

#[path = "common/listening.rs"]
mod listening;

use listening::{ANY_LOOPBACK_PORT, ServerLog};

const STEP: Duration = Duration::from_secs(20);

/// A data directory, removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "knotrel-server-bulk-process-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A server whose default graph is durable, killed when dropped.
struct Server {
    child: Child,
    address: SocketAddr,
}

impl Server {
    fn start(data: &Path, extra: &[(&str, &str)]) -> Self {
        let log = ServerLog::new("bulk");
        let mut command = Command::new(env!("CARGO_BIN_EXE_knotrel-server"));
        command
            .env_clear()
            .env("KNOTREL_ADDR", ANY_LOOPBACK_PORT)
            .env("KNOTREL_MODE", "durable")
            .env("KNOTREL_DATA_DIR", data)
            .env("LOG_FORMAT", "json")
            .envs(extra.iter().copied())
            .stdout(log.stdio())
            .stderr(Stdio::null());
        if let Ok(profile) = std::env::var("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile);
        }
        let mut child = command.spawn().unwrap();
        let deadline = Instant::now() + STEP;
        let address = loop {
            if let Some(address) = log.address() {
                break address;
            }
            assert!(child.try_wait().unwrap().is_none(), "{}", log.text());
            assert!(Instant::now() < deadline, "{}", log.text());
            sleep(Duration::from_millis(10));
        };
        let server = Self { child, address };
        while server.get("/ready").0 != 200 {
            assert!(Instant::now() < deadline, "the server never became ready");
            sleep(Duration::from_millis(10));
        }
        server
    }

    fn connect(&self) -> TcpStream {
        let stream = TcpStream::connect(self.address).unwrap();
        stream.set_read_timeout(Some(STEP)).unwrap();
        stream.set_write_timeout(Some(STEP)).unwrap();
        stream
    }

    fn get(&self, path: &str) -> (u16, String) {
        let mut stream = self.connect();
        write!(
            stream,
            "GET {path} HTTP/1.1\r\nhost: knotrel\r\nconnection: close\r\n\r\n"
        )
        .unwrap();
        answer(stream).unwrap()
    }

    /// Sends the head of an import whose body is `length` bytes long.
    fn open_import(&self, length: usize) -> TcpStream {
        let mut stream = self.connect();
        write!(
            stream,
            "POST /v1/import HTTP/1.1\r\nhost: knotrel\r\nconnection: close\r\n\
             content-type: application/x-ndjson\r\ncontent-length: {length}\r\n\r\n"
        )
        .unwrap();
        stream
    }

    fn state_version(&self) -> u64 {
        let (status, body) = self.get("/v1/stats");
        assert_eq!(status, 200, "{body}");
        let stats: serde_json::Value = serde_json::from_str(&body).unwrap();
        stats["state_version"].as_str().unwrap().parse().unwrap()
    }

    /// SIGKILL: nothing is flushed.
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The status and body of the answer on `stream`, read to its end; `None`
/// if the server went away without one.
fn answer(mut stream: TcpStream) -> Option<(u16, String)> {
    let mut bytes = Vec::new();
    // A reset after the answer (its request body unread) ends it too.
    let _ = stream.read_to_end(&mut bytes);
    let text = String::from_utf8(bytes).unwrap();
    let (head, body) = text.split_once("\r\n\r\n")?;
    let status = head.split(' ').nth(1)?.parse().ok()?;
    Some((status, body.to_owned()))
}

/// A path of `nodes` nodes, and the position it reaches.
fn path_graph(nodes: u64) -> (String, u64) {
    let mut body: String = (0..nodes).map(|node| format!("[\"{node}\"]\n")).collect();
    for node in 1..nodes {
        body += &format!("[\"{}\",\"{node}\"]\n", node - 1);
    }
    (body, 2 * nodes - 1)
}

#[test]
fn a_slow_body_outlives_the_request_time_limit_and_holds_the_only_permit() {
    let dir = TempDir::new("slow");
    let limits = [
        ("KNOTREL_REQUEST_TIMEOUT_MS", "300"),
        ("KNOTREL_IMPORT_STALL_TIMEOUT_MS", "10000"),
    ];
    let server = Server::start(&dir.0, &limits);
    let body = "[\"1\"]\n[\"2\"]\n[\"1\",\"2\"]\n";
    let mut slow = server.open_import(body.len());
    for part in body.as_bytes().chunks(5) {
        slow.write_all(part).unwrap();
        sleep(Duration::from_millis(150));
        if part.starts_with(b"[\"1\"") {
            let (status, refused) = answer(server.open_import(100)).unwrap();
            assert_eq!(status, 503, "{refused}");
            assert!(refused.contains("import_in_progress"), "{refused}");
        }
    }
    let (status, imported) = answer(slow).unwrap();
    assert_eq!(status, 201, "{imported}");
    assert_eq!(server.state_version(), 3);
}

#[test]
fn a_body_that_stops_is_refused_and_gives_the_permit_back() {
    let dir = TempDir::new("stall");
    let limits = [("KNOTREL_IMPORT_STALL_TIMEOUT_MS", "300")];
    let server = Server::start(&dir.0, &limits);
    let mut stalled = server.open_import(1000);
    stalled.write_all(b"[\"1\"]\n").unwrap();
    let (status, refused) = answer(stalled).unwrap();
    assert_eq!(status, 408, "{refused}");
    assert!(refused.contains("request_timeout"), "{refused}");

    // A client that goes away before the end changes nothing either.
    let mut gone = server.open_import(1000);
    gone.write_all(b"[\"1\"]\n").unwrap();
    drop(gone);
    let deadline = Instant::now() + STEP;
    let (body, position) = path_graph(3);
    loop {
        assert_eq!(server.state_version(), 0);
        let mut stream = server.open_import(body.len());
        stream.write_all(body.as_bytes()).unwrap();
        let (status, answered) = answer(stream).unwrap();
        if status == 201 {
            break;
        }
        // Until the server has noticed.
        assert!(answered.contains("import_in_progress"), "{answered}");
        assert!(Instant::now() < deadline);
        sleep(Duration::from_millis(20));
    }
    assert_eq!(server.state_version(), position);
}

/// Restarts on `data` and checks that the graph is empty or complete, and
/// complete if the import was `answered`. Returns whether it is complete.
fn recovered(data: &Path, position: u64, answered: bool) -> bool {
    let server = Server::start(data, &[]);
    let found = server.state_version();
    assert!(found == 0 || found == position, "position {found}");
    assert!(!answered || found == position, "an answered import is lost");
    for leftover in ["default.replace", "default.replaced"] {
        assert!(!data.join("graphs").join(leftover).exists());
    }
    // The client that got no answer reads the state version, and sends an
    // import that did not happen again.
    let body = "[\"1\"]\n";
    let mut stream = server.open_import(body.len());
    stream.write_all(body.as_bytes()).unwrap();
    let (status, _) = answer(stream).unwrap();
    assert_eq!(status, if found == 0 { 201 } else { 409 });
    found != 0
}

#[test]
fn a_kill_during_the_upload_leaves_the_graph_empty() {
    let dir = TempDir::new("upload");
    let server = Server::start(&dir.0, &[]);
    let (body, position) = path_graph(20_000);
    let mut stream = server.open_import(body.len());
    stream
        .write_all(&body.as_bytes()[..body.len() / 2])
        .unwrap();
    server.kill();
    assert!(!recovered(&dir.0, position, false));
}

#[test]
fn a_kill_while_staging_or_publishing_leaves_the_graph_empty_or_complete() {
    let (body, position) = path_graph(20_000);
    let graphs = |dir: &TempDir| dir.0.join("graphs");
    // Killed as soon as the staging directory appears, some time after it,
    // or as soon as the previous files are renamed away.
    let after = [0, 5, 20, 40, 60, 80, 120].map(|ms| ("default.replace", ms));
    for (index, (appears, wait)) in after
        .into_iter()
        .chain([("default.replaced", 0), ("default.replaced", 1)])
        .enumerate()
    {
        let dir = TempDir::new(&format!("publish-{index}"));
        let server = Server::start(&dir.0, &[]);
        let mut stream = server.open_import(body.len());
        stream.write_all(body.as_bytes()).unwrap();
        let sent = Instant::now();
        let awaited = graphs(&dir).join(appears);
        // The renames may pass between two looks: then the answer ends it.
        stream
            .set_read_timeout(Some(Duration::from_micros(100)))
            .unwrap();
        let mut first = [0; 1];
        while !awaited.exists() && !matches!(stream.peek(&mut first), Ok(1)) {
            assert!(sent.elapsed() < STEP, "nothing was staged");
        }
        sleep(Duration::from_millis(wait));
        server.kill();
        stream.set_read_timeout(Some(STEP)).unwrap();
        let answered = answer(stream).is_some_and(|(status, _)| status == 201);
        recovered(&dir.0, position, answered);
    }
}

#[test]
fn a_kill_after_the_answer_keeps_the_import() {
    let dir = TempDir::new("answered");
    let server = Server::start(&dir.0, &[]);
    let (body, position) = path_graph(2_000);
    let mut stream = server.open_import(body.len());
    stream.write_all(body.as_bytes()).unwrap();
    let (status, answered) = answer(stream).unwrap();
    server.kill();
    assert_eq!(status, 201, "{answered}");
    assert!(recovered(&dir.0, position, true));
}
