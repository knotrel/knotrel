//! Process-level lifecycle smoke tests: start, probe, mutate, signal, restart.
//!
//! These spawn the real binary and bind loopback sockets, so they need an
//! environment that permits local networking.
//!
//! # Ports
//!
//! [`Server::start`] lets the server bind port 0 and reads the address it got
//! from the JSON startup log (see `common/listening.rs`). Picking a free port
//! in the test and handing it to the server let a parallel test take the port
//! in between.
#![cfg(unix)]

use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    process::{Child, Command, ExitStatus, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};

#[path = "common/listening.rs"]
mod listening;

use listening::{ANY_LOOPBACK_PORT, ServerLog};

const STEP: Duration = Duration::from_secs(10);

struct Server {
    child: Child,
    /// Unknown (port 0) until the server logs the address it bound.
    address: SocketAddr,
    log: ServerLog,
}

impl Server {
    fn command(address: &str, extra: &[(&str, &str)]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_knotrel-server"));
        command
            .env_clear()
            .env("KNOTREL_ADDR", address)
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if let Ok(profile) = std::env::var("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile);
        }
        for (key, value) in extra {
            command.env(key, value);
        }
        command
    }

    /// Starts a server on a port of its own and waits until it is ready.
    fn start(extra: &[(&str, &str)]) -> Self {
        let log = ServerLog::new("process");
        let mut command = Self::command(ANY_LOOPBACK_PORT, extra);
        command.env("LOG_FORMAT", "json").stdout(log.stdio());
        let mut server = Self {
            child: command.spawn().unwrap(),
            address: SocketAddr::from(([127, 0, 0, 1], 0)),
            log,
        };
        server.wait_ready();
        server
    }

    fn wait_ready(&mut self) {
        let deadline = Instant::now() + STEP;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!("server exited before becoming ready: {status}");
            }
            if self.address.port() == 0 {
                match self.log.address() {
                    Some(bound) => self.address = bound,
                    None => {
                        assert!(
                            Instant::now() < deadline,
                            "server never logged its address\nserver stdout:\n{}",
                            self.log.text()
                        );
                        sleep(Duration::from_millis(20));
                        continue;
                    }
                }
            }
            match TcpStream::connect(self.address) {
                Ok(mut stream) => match try_request(&mut stream, "GET", "/ready", "") {
                    Ok((200, _)) => return,
                    Ok((503, _)) => {
                        // Server is still starting up (Phase::Starting); retry.
                    }
                    Ok((status, body)) => {
                        panic!("unexpected HTTP status {status} during wait_ready: {body}");
                    }
                    Err(err) => match err.kind() {
                        std::io::ErrorKind::InvalidData => {
                            panic!("malformed HTTP response during wait_ready: {err}");
                        }
                        std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::UnexpectedEof
                        | std::io::ErrorKind::ConnectionAborted => {
                            // Admitted transient socket closure during startup handoff; retry.
                        }
                        _ => panic!("unexpected IO error during wait_ready: {err}"),
                    },
                },
                Err(err) => match err.kind() {
                    std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::ConnectionReset => {
                        // Server is not yet listening or TCP handshake reset during socket initialization; retry.
                    }
                    _ => panic!("unexpected connect error during wait_ready: {err}"),
                },
            }
            assert!(Instant::now() < deadline, "server never became ready");
            sleep(Duration::from_millis(20));
        }
    }

    fn signal(&self, name: &str) {
        let status = Command::new("kill")
            .arg(format!("-{name}"))
            .arg(self.child.id().to_string())
            .status()
            .unwrap();
        assert!(status.success());
    }

    fn wait_exit(&mut self, within: Duration) -> ExitStatus {
        let deadline = Instant::now() + within;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "server did not exit in time");
            sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Sends one request on `stream` and returns the status and body.
///
/// Panics on any IO error. Use this for requests that must succeed; use
/// [`try_request`] in retry loops where transient IO errors are expected.
fn request(stream: &mut TcpStream, method: &str, path: &str, body: &str) -> (u16, String) {
    let message = format!(
        "{method} {path} HTTP/1.1\r\nhost: knotrel\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(message.as_bytes()).unwrap();
    read_response(stream)
}

/// Like [`request`] but returns `Err` on any IO error instead of panicking.
///
/// Used in startup retry loops where transient connection errors (ECONNREFUSED,
/// ECONNRESET, EOF before a full response) mean "server not yet ready."
fn try_request(
    stream: &mut TcpStream,
    method: &str,
    path: &str,
    body: &str,
) -> std::io::Result<(u16, String)> {
    let message = format!(
        "{method} {path} HTTP/1.1\r\nhost: knotrel\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(message.as_bytes())?;
    try_read_response(stream)
}

/// Reads one interim response head (for example `100 Continue`) and returns
/// its status line. Nothing beyond the head's terminating blank line is read.
fn read_interim_continue(stream: &mut TcpStream) -> String {
    stream.set_read_timeout(Some(STEP)).unwrap();
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        let read = stream
            .read(&mut byte)
            .expect("IO error reading interim response");
        assert_ne!(read, 0, "connection closed before an interim response");
        head.push(byte[0]);
    }
    let head = String::from_utf8(head).expect("interim response head is UTF-8");
    head.lines().next().unwrap_or_default().to_owned()
}

fn read_response(stream: &mut TcpStream) -> (u16, String) {
    try_read_response(stream).expect("IO error reading HTTP response")
}

/// Reads one HTTP/1.1 response from `stream`, returning an error for any IO
/// failure. This lets retry callers distinguish a transient connection reset
/// from a successfully-received non-200 status.
fn try_read_response(stream: &mut TcpStream) -> std::io::Result<(u16, String)> {
    stream.set_read_timeout(Some(STEP))?;
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 1024];
    let head_end = loop {
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break position + 4;
        }
        let read = stream.read(&mut chunk)?;
        if read == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "connection closed before a full response",
            ));
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    let head = String::from_utf8(buffer[..head_end].to_vec())
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let length = head
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().unwrap())
        })
        .unwrap_or(0);
    while buffer.len() < head_end + length {
        let read = stream.read(&mut chunk)?;
        if read == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "connection closed inside a response body",
            ));
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "missing HTTP status")
        })?;
    Ok((
        status,
        String::from_utf8(buffer[head_end..head_end + length].to_vec())
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?,
    ))
}

fn call(server: &Server, method: &str, path: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(server.address).unwrap();
    request(&mut stream, method, path, body)
}

#[test]
fn startup_probe_mutation_query_and_sigterm_shutdown() {
    let mut server = Server::start(&[]);
    assert_eq!(
        call(&server, "GET", "/health", ""),
        (200, r#"{"status":"ok"}"#.into())
    );
    assert_eq!(
        call(&server, "GET", "/ready", ""),
        (200, r#"{"status":"ready"}"#.into())
    );
    let link = r#"{"op":"link","source":"1","target":"2"}"#;
    assert_eq!(
        call(&server, "POST", "/v1/operations", link),
        (200, r#"{"result":"changed","changed":true}"#.into())
    );
    let query = r#"{"op":"connected","source":"1","target":"2"}"#;
    assert_eq!(
        call(&server, "POST", "/v1/operations", query),
        (200, r#"{"result":"connected","connected":true}"#.into())
    );
    server.signal("TERM");
    let status = server.wait_exit(STEP);
    assert_eq!(status.code(), Some(0), "{status}");
}

#[test]
fn topology_lifecycle_environment_variable_enables_lifecycle_operations() {
    let mut server = Server::start(&[("KNOTREL_TOPOLOGY_LIFECYCLE", "true")]);
    let (status, info) = call(&server, "GET", "/v1/info", "");
    assert_eq!(status, 200);
    assert!(info.contains(r#""topology_lifecycle":true"#), "{info}");
    call(
        &server,
        "POST",
        "/v1/operations",
        r#"{"op":"link","source":"1","target":"2"}"#,
    );
    assert_eq!(
        call(
            &server,
            "POST",
            "/v1/operations",
            r#"{"op":"set_node_active","node":"2","active":false}"#
        ),
        (200, r#"{"result":"changed","changed":true}"#.into())
    );
    assert_eq!(
        call(
            &server,
            "POST",
            "/v1/operations",
            r#"{"op":"connected","source":"1","target":"2"}"#
        ),
        (200, r#"{"result":"connected","connected":false}"#.into())
    );
    server.signal("TERM");
    assert_eq!(server.wait_exit(STEP).code(), Some(0));

    let mut plain = Server::start(&[]);
    let (status, body) = call(
        &plain,
        "POST",
        "/v1/operations",
        r#"{"op":"remove_node","node":"1"}"#,
    );
    assert_eq!(status, 409);
    assert!(body.contains("topology_lifecycle_disabled"), "{body}");
    plain.signal("TERM");
    assert_eq!(plain.wait_exit(STEP).code(), Some(0));
}

#[test]
fn sigint_is_a_graceful_shutdown() {
    let mut server = Server::start(&[]);
    server.signal("INT");
    assert_eq!(server.wait_exit(STEP).code(), Some(0));
}

#[test]
fn restart_starts_with_an_empty_graph() {
    let mut first = Server::start(&[]);
    let link = r#"{"op":"link","source":"1","target":"2"}"#;
    assert_eq!(call(&first, "POST", "/v1/operations", link).0, 200);
    first.signal("TERM");
    assert_eq!(first.wait_exit(STEP).code(), Some(0));

    let second = Server::start(&[]);
    let (status, stats) = call(&second, "GET", "/v1/stats", "");
    assert_eq!(status, 200);
    assert!(stats.contains(r#""node_count":0"#), "{stats}");
    assert!(stats.contains(r#""edge_count":0"#), "{stats}");
}

#[test]
fn sigterm_drains_an_admitted_request_before_exiting() {
    // `server` is declared before every connection, so on an assertion failure
    // the connections are closed first and `Server::drop` then kills and
    // reaps the child process.
    let mut server = Server::start(&[]);
    let body = r#"{"op":"link","source":"1","target":"2"}"#;
    let mut in_flight = TcpStream::connect(server.address).unwrap();
    let head = format!(
        "POST /v1/operations HTTP/1.1\r\nhost: knotrel\r\ncontent-type: application/json\r\ncontent-length: {}\r\nexpect: 100-continue\r\n\r\n",
        body.len()
    );
    in_flight.write_all(head.as_bytes()).unwrap();
    // Externally observable admission: the server sends the interim
    // `100 Continue` only when the handler first reads the request body, which
    // happens after the request has passed `shutdown_gate` (the gate is layered
    // outside the request timeout and the route handlers). Receiving it before
    // the signal proves that the request was admitted before draining began.
    // The exact gate boundary is also verified in-process with explicit
    // admission acknowledgements in `lifecycle.rs`.
    assert_eq!(
        read_interim_continue(&mut in_flight),
        "HTTP/1.1 100 Continue"
    );
    in_flight
        .write_all(&body.as_bytes()[..body.len() - 1])
        .unwrap();
    assert_eq!(call(&server, "GET", "/ready", "").0, 200);

    server.signal("TERM");
    let deadline = Instant::now() + STEP;
    loop {
        assert!(
            server.child.try_wait().unwrap().is_none(),
            "server exited early"
        );
        match TcpStream::connect(server.address) {
            Ok(mut probe) => match try_request(&mut probe, "GET", "/ready", "") {
                Ok((503, body)) => {
                    assert_eq!(body, r#"{"status":"draining"}"#);
                    break;
                }
                Ok((200, _)) => {
                    // Still in Phase::Ready; signal is not yet processed.
                }
                Ok((status, body)) => {
                    panic!("unexpected status {status} during drain probe: {body}");
                }
                Err(err) => match err.kind() {
                    std::io::ErrorKind::InvalidData => {
                        panic!("malformed HTTP response during drain probe: {err}");
                    }
                    std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::BrokenPipe => {
                        // An idle socket closure or connection reset at the drain transition
                        // boundary is admitted by graceful shutdown semantics.
                    }
                    _ => panic!("unexpected IO error during drain probe: {err}"),
                },
            },
            Err(err) => {
                if err.kind() != std::io::ErrorKind::ConnectionRefused {
                    panic!("unexpected connect error during drain probe: {err}");
                }
            }
        }
        assert!(Instant::now() < deadline, "server never reported draining");
        sleep(Duration::from_millis(10));
    }
    assert!(server.child.try_wait().unwrap().is_none(), "exited early");

    // Regression for the admission signal: a request started after draining
    // was observed reaches the gate while draining, so it is refused with
    // 503 `shutting_down` and never receives `100 Continue` (the first
    // response head on its connection is the 503).
    let mut late = TcpStream::connect(server.address).unwrap();
    late.write_all(head.as_bytes()).unwrap();
    let (status, response) = read_response(&mut late);
    assert_eq!(
        (status, response.as_str()),
        (
            503,
            r#"{"result":"error","code":"shutting_down","message":"server is shutting down; retry against another instance"}"#
        )
    );
    drop(late);
    assert!(server.child.try_wait().unwrap().is_none(), "exited early");

    in_flight
        .write_all(&body.as_bytes()[body.len() - 1..])
        .unwrap();
    let (status, response) = read_response(&mut in_flight);
    assert_eq!(
        (status, response.as_str()),
        (200, r#"{"result":"changed","changed":true}"#)
    );
    assert_eq!(server.wait_exit(STEP).code(), Some(0));
}

#[test]
fn drain_deadline_exit_status_is_distinct() {
    let mut server = Server::start(&[("KNOTREL_SHUTDOWN_TIMEOUT_MS", "300")]);
    let mut stuck = TcpStream::connect(server.address).unwrap();
    stuck
        .write_all(b"POST /v1/operations HTTP/1.1\r\nhost: knotrel\r\ncontent-type: application/json\r\ncontent-length: 40\r\nexpect: 100-continue\r\n\r\n")
        .unwrap();
    // `100 Continue` is sent only after the request has passed the shutdown
    // gate, so the request is admitted (and will stay stuck on its body)
    // before the signal. Without this wait, a slow server could still be
    // parsing the head when draining begins, close the connection as idle and
    // exit 0.
    assert_eq!(read_interim_continue(&mut stuck), "HTTP/1.1 100 Continue");
    stuck.write_all(b"{").unwrap();
    assert_eq!(call(&server, "GET", "/ready", "").0, 200);
    let started = Instant::now();
    server.signal("TERM");
    let status = server.wait_exit(STEP);
    assert_eq!(status.code(), Some(2), "{status}");
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[test]
fn failed_bind_exits_with_an_error() {
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = occupied.local_addr().unwrap();
    let mut child = Server::command(&address.to_string(), &[]).spawn().unwrap();
    let deadline = Instant::now() + STEP;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("server kept running although the address was taken");
        }
        sleep(Duration::from_millis(20));
    };
    assert_eq!(status.code(), Some(1), "{status}");
}

#[test]
fn second_signal_during_drain_forces_immediate_exit() {
    let mut server = Server::start(&[("KNOTREL_SHUTDOWN_TIMEOUT_MS", "5000")]);
    let mut stuck = TcpStream::connect(server.address).unwrap();
    stuck
        .write_all(b"POST /v1/operations HTTP/1.1\r\nhost: knotrel\r\ncontent-type: application/json\r\ncontent-length: 40\r\nexpect: 100-continue\r\n\r\n")
        .unwrap();
    // Wait for `100 Continue` before the signal (see the note in
    // sigterm_drains_an_admitted_request_before_exiting): it proves the request
    // passed the shutdown gate and will keep the drain busy. Without it, a slow
    // server can still be parsing the head when draining begins, close the
    // connection as idle and exit 0 before the second signal.
    assert_eq!(read_interim_continue(&mut stuck), "HTTP/1.1 100 Continue");
    stuck.write_all(b"{").unwrap();
    assert_eq!(call(&server, "GET", "/ready", "").0, 200);

    server.signal("TERM");
    let deadline = Instant::now() + STEP;
    loop {
        assert!(
            server.child.try_wait().unwrap().is_none(),
            "server exited prematurely"
        );
        match TcpStream::connect(server.address) {
            Ok(mut probe) => match try_request(&mut probe, "GET", "/ready", "") {
                Ok((503, body)) => {
                    assert_eq!(body, r#"{"status":"draining"}"#);
                    break;
                }
                Ok((200, _)) => {
                    // Still in Phase::Ready; signal is not yet processed.
                }
                Ok((status, body)) => {
                    panic!("unexpected status {status} during drain probe: {body}");
                }
                Err(err) => match err.kind() {
                    std::io::ErrorKind::InvalidData => {
                        panic!("malformed HTTP response during drain probe: {err}");
                    }
                    std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::BrokenPipe => {
                        // An idle socket closure or connection reset at the drain transition
                        // boundary is admitted by graceful shutdown semantics.
                    }
                    _ => panic!("unexpected IO error during drain probe: {err}"),
                },
            },
            Err(err) => {
                if err.kind() != std::io::ErrorKind::ConnectionRefused {
                    panic!("unexpected connect error during drain probe: {err}");
                }
            }
        }
        assert!(Instant::now() < deadline, "server never reported draining");
        sleep(Duration::from_millis(10));
    }
    assert!(
        server.child.try_wait().unwrap().is_none(),
        "server exited prematurely before second signal"
    );

    server.signal("INT");
    let status = server.wait_exit(STEP);
    assert_eq!(status.code(), Some(130), "{status}");
}

#[test]
fn json_logging_startup() {
    // `Server::start` already sets `LOG_FORMAT=json` and finds the address in
    // that log.
    let mut server = Server::start(&[]);
    assert_eq!(server.log.address(), Some(server.address));
    assert_eq!(
        call(&server, "GET", "/health", ""),
        (200, r#"{"status":"ok"}"#.into())
    );
    server.signal("TERM");
    assert_eq!(server.wait_exit(STEP).code(), Some(0));
}

/// `KNOTREL_TOPOLOGY_LIFECYCLE=true` with a deferred engine is a startup error:
/// the process exits with status 1 and an explicit message before it binds or
/// serves anything, and it never switches to another engine. With lifecycle
/// disabled the same engines start normally.
#[test]
fn lifecycle_with_a_deferred_engine_fails_before_serving() {
    for engine in ["ett", "hdt"] {
        // The address stays occupied while the child runs: had it tried to
        // bind before validating, it would fail with "address in use"
        // instead of the configuration error asserted below.
        let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = occupied.local_addr().unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_knotrel-server"))
            .env_clear()
            .env("KNOTREL_ADDR", address.to_string())
            .env("KNOTREL_ENGINE", engine)
            .env("KNOTREL_TOPOLOGY_LIFECYCLE", "true")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + STEP;
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() > deadline {
                let _ = child.kill();
                panic!("server with lifecycle and {engine} kept running");
            }
            sleep(Duration::from_millis(20));
        };
        let output = child.wait_with_output().unwrap();
        drop(occupied);
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert_eq!(status.code(), Some(1), "{status} {stderr}");
        let expected = format!(
            "KNOTREL_TOPOLOGY_LIFECYCLE requires KNOTREL_ENGINE=compact-bfs or cluster-forest; \
             node and edge lifecycle support for {engine} is not available in this release"
        );
        assert!(stderr.contains(&expected), "stderr: {stderr}");
        assert!(!stderr.contains("AddrInUse"), "stderr: {stderr}");
        assert!(!stdout.contains("Knotrel listening"), "stdout: {stdout}");
    }
    for engine in ["ett", "hdt"] {
        let server = Server::start(&[
            ("KNOTREL_ENGINE", engine),
            ("KNOTREL_TOPOLOGY_LIFECYCLE", "false"),
        ]);
        let (status, info) = call(&server, "GET", "/v1/info", "");
        assert_eq!(status, 200);
        assert!(info.contains(&format!(r#""engine":"{engine}""#)), "{info}");
    }
}

/// `cluster-forest` (new in 1.1) starts with lifecycle enabled, reports itself
/// as an experimental engine and answers lifecycle operations.
#[test]
fn cluster_forest_serves_with_lifecycle() {
    let server = Server::start(&[
        ("KNOTREL_ENGINE", "cluster-forest"),
        ("KNOTREL_TOPOLOGY_LIFECYCLE", "true"),
    ]);
    let (status, info) = call(&server, "GET", "/v1/info", "");
    assert_eq!(status, 200);
    assert!(info.contains(r#""engine":"cluster-forest""#), "{info}");
    assert!(info.contains(r#""experimental":true"#), "{info}");
    for body in [
        r#"{"op":"link","source":"1","target":"2"}"#,
        r#"{"op":"link","source":"2","target":"3"}"#,
        r#"{"op":"set_node_active","node":"2","active":false}"#,
    ] {
        let (status, response) = call(&server, "POST", "/v1/operations", body);
        assert_eq!(status, 200, "{body}: {response}");
    }
    let (status, response) = call(
        &server,
        "POST",
        "/v1/operations",
        r#"{"op":"connected","source":"1","target":"3"}"#,
    );
    assert_eq!(status, 200);
    assert!(response.contains(r#""connected":false"#), "{response}");
}

/// A keyed batch of three links from `from` on the durable default graph:
/// the status, `X-Knotrel-State-Version` and `ETag` of the answer.
fn keyed_batch(server: &Server, key: &str, from: u64) -> (u16, String, String) {
    let operations: Vec<String> = (from..from + 3)
        .map(|n| format!(r#"{{"op":"link","source":"{n}","target":"{}"}}"#, n + 1))
        .collect();
    let body = format!(r#"{{"operations":[{}]}}"#, operations.join(","));
    let mut stream = TcpStream::connect(server.address).unwrap();
    write!(
        stream,
        "POST /v1/batch HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Idempotency-Key: {key}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    stream.set_read_timeout(Some(STEP)).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    let status = answer.split_whitespace().nth(1).unwrap().parse().unwrap();
    let header = |name: &str| {
        answer
            .lines()
            .find_map(|line| {
                let (field, value) = line.split_once(':')?;
                field
                    .eq_ignore_ascii_case(name)
                    .then(|| value.trim().to_owned())
            })
            .unwrap_or_default()
    };
    (status, header("x-knotrel-state-version"), header("etag"))
}

#[test]
fn a_replay_after_sigkill_answers_the_version_its_batch_committed_at() {
    let data = std::env::temp_dir().join(format!("knotrel-process-replay-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data);
    let env = [
        ("KNOTREL_MODE", "durable"),
        ("KNOTREL_DATA_DIR", data.to_str().unwrap()),
    ];
    let server = Server::start(&env);
    let original = keyed_batch(&server, "lost", 1);
    assert_eq!((original.0, original.1.as_str()), (200, "3"));
    assert_eq!(keyed_batch(&server, "next", 10).1, "6");
    server.signal("KILL");
    drop(server);
    let server = Server::start(&env);
    assert_eq!(keyed_batch(&server, "after", 20).1, "9");
    // The same answer as the first time, not the graph's version now (9).
    for _ in 0..2 {
        assert_eq!(keyed_batch(&server, "lost", 1), original);
    }
    drop(server);
    let _ = std::fs::remove_dir_all(&data);
}
