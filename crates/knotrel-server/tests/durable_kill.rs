//! Kills a durable server at random times under load, restarts it on the same
//! data directory and checks what it recovers, with every engine (ADR 0019,
//! ADR 0049).
//!
//! Six writers each extend their own path, one keyed `link` per request; two
//! readers ask whether paths are connected. After each kill every
//! acknowledged link must be there, every link a reader saw must be there, no
//! path may have more than one unacknowledged link, and the retry of every
//! writer's last key must answer `changed: true` whether or not it was
//! committed. `SIGKILL` keeps the page cache: writes lost with unsynced pages
//! are covered by the in-memory tests (`plan_tests.rs`).
//!
//! `TEST_DURABLE_KILLS` sets the kills per engine (default 3).

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

type Error = Box<dyn std::error::Error + Send + Sync>;
const WRITERS: usize = 6;
const STRIDE: u64 = 10_000_000;

fn random(state: &mut u64, bound: u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    (z ^ (z >> 31)) % bound
}

struct Client(BufReader<TcpStream>);

impl Client {
    fn connect(address: SocketAddr) -> Result<Self, Error> {
        let stream = TcpStream::connect(address)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(Duration::from_secs(30)))?;
        Ok(Self(BufReader::new(stream)))
    }

    fn send(
        &mut self,
        method: &str,
        path: &str,
        key: &str,
        body: &str,
    ) -> Result<(u16, serde_json::Value), Error> {
        let key = if key.is_empty() {
            String::new()
        } else {
            format!("idempotency-key: {key}\r\n")
        };
        let request = format!(
            "{method} {path} HTTP/1.1\r\nhost: knotrel\r\n{key}content-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        );
        self.0.get_mut().write_all(request.as_bytes())?;
        let mut line = String::new();
        self.0.read_line(&mut line)?;
        let status = line.split(' ').nth(1).ok_or("no status line")?.parse()?;
        let mut length = 0;
        loop {
            line.clear();
            if self.0.read_line(&mut line)? == 0 {
                return Err("closed".into());
            }
            let header = line.trim_end().to_ascii_lowercase();
            if header.is_empty() {
                break;
            }
            if let Some(value) = header.strip_prefix("content-length:") {
                length = value.trim().parse()?;
            }
        }
        let mut answer = vec![0; length];
        self.0.read_exact(&mut answer)?;
        Ok((status, serde_json::from_slice(&answer).unwrap_or_default()))
    }

    fn connected(&mut self, source: u64, target: u64) -> Result<bool, Error> {
        let body = format!(r#"{{"op":"connected","source":"{source}","target":"{target}"}}"#);
        let (_, answer) = self.send("POST", "/v1/operations", "", &body)?;
        Ok(answer["connected"].as_bool() == Some(true))
    }

    /// Links step `step` of `writer`'s path; whether it was acknowledged.
    fn extend(&mut self, writer: usize, step: u64) -> Result<bool, Error> {
        let base = writer as u64 * STRIDE + step;
        let body = format!(
            r#"{{"op":"link","source":"{base}","target":"{}"}}"#,
            base + 1
        );
        let key = format!("{writer}-{step}");
        let (status, answer) = self.send("POST", "/v1/operations", &key, &body)?;
        if status == 200 && answer["changed"].as_bool() != Some(true) {
            return Err(format!("step {step} of {writer} answered {answer}").into());
        }
        Ok(status == 200)
    }
}

/// A server, killed when dropped, also by an error.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn start(binary: &str, engine: &str, data: &Path) -> Result<(Server, SocketAddr), Error> {
    let address = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let mut command = Command::new(binary);
    // The server refuses unknown `KNOTREL_*` variables, such as those that
    // point the etcd tests at their etcd.
    command
        .env_clear()
        .env("KNOTREL_ADDR", address.to_string())
        .env("KNOTREL_ENGINE", engine)
        .env("KNOTREL_MODE", "durable")
        .env("KNOTREL_DATA_DIR", data)
        .env("RUST_LOG", "warn")
        .stdout(Stdio::null());
    for name in ["LLVM_PROFILE_FILE", "SYSTEMROOT", "TEMP", "TMP"] {
        if let Ok(value) = std::env::var(name) {
            command.env(name, value);
        }
    }
    let mut child = Server(command.spawn()?);
    let started = Instant::now();
    loop {
        if let Some(status) = child.0.try_wait()? {
            return Err(format!("the server exited: {status}").into());
        }
        if let Ok(mut client) = Client::connect(address)
            && matches!(client.send("GET", "/ready", "", ""), Ok((200, _)))
        {
            return Ok((child, address));
        }
        if started.elapsed() > Duration::from_secs(60) {
            return Err("not ready in 60 s".into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Kills the server `rounds` times; returns the links committed and the
/// queries answered.
fn kill_rounds(engine: &str, rounds: u64, seed: u64) -> Result<(u64, u64), Error> {
    let binary = env!("CARGO_BIN_EXE_knotrel-server");
    let mut state = seed;
    let data = std::env::temp_dir().join(format!("knotrel-kill-{engine}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data);
    // Links known to be committed, per writer.
    let mut committed = [0u64; WRITERS];
    let mut reads = 0;
    for round in 0..rounds {
        let (mut child, address) = start(binary, engine, &data)?;
        // Every writer's path is exactly as long as known.
        let mut client = Client::connect(address)?;
        for (writer, &steps) in committed.iter().enumerate() {
            let base = writer as u64 * STRIDE;
            if steps > 0 && !client.connected(base, base + steps)? {
                return Err(format!("round {round}: writer {writer} lost a link").into());
            }
        }
        let acknowledged: [AtomicU64; WRITERS] =
            std::array::from_fn(|writer| AtomicU64::new(committed[writer]));
        let seen: [AtomicU64; WRITERS] = std::array::from_fn(|_| AtomicU64::new(0));
        let asked = AtomicU64::new(0);
        let stop = AtomicBool::new(false);
        let limit = Duration::from_millis(20 + random(&mut state, 600));
        std::thread::scope(|scope| -> Result<(), Error> {
            for writer in 0..WRITERS {
                let acknowledged = &acknowledged[writer];
                scope.spawn(move || {
                    let Ok(mut client) = Client::connect(address) else {
                        return;
                    };
                    let mut step = acknowledged.load(Ordering::SeqCst);
                    while matches!(client.extend(writer, step), Ok(true)) {
                        step += 1;
                        acknowledged.store(step, Ordering::SeqCst);
                    }
                });
            }
            for reader in 0..2usize {
                let (acknowledged, seen, asked, stop) = (&acknowledged, &seen, &asked, &stop);
                scope.spawn(move || {
                    let Ok(mut client) = Client::connect(address) else {
                        return;
                    };
                    let mut writer = reader;
                    while !stop.load(Ordering::Relaxed) {
                        writer = (writer + 1) % WRITERS;
                        let base = writer as u64 * STRIDE;
                        // The link in flight: visible only once durable.
                        let next = acknowledged[writer].load(Ordering::SeqCst) + 1;
                        match client.connected(base, base + next) {
                            Ok(true) => {
                                seen[writer].fetch_max(next, Ordering::SeqCst);
                            }
                            Ok(false) => {}
                            Err(_) => return,
                        }
                        asked.fetch_add(1, Ordering::Relaxed);
                    }
                });
            }
            std::thread::sleep(limit);
            child.0.kill()?;
            stop.store(true, Ordering::Relaxed);
            Ok(())
        })?;
        child.0.wait()?;
        reads += asked.load(Ordering::Relaxed);
        let (mut child, address) = start(binary, engine, &data)?;
        let mut client = Client::connect(address)?;
        for writer in 0..WRITERS {
            let base = writer as u64 * STRIDE;
            let steps = acknowledged[writer].load(Ordering::SeqCst);
            let must = steps.max(seen[writer].load(Ordering::SeqCst));
            if must > 0 && !client.connected(base, base + must)? {
                return Err(format!(
                    "round {round}: writer {writer} acknowledged {steps}, needs {must}: lost"
                )
                .into());
            }
            if client.connected(base, base + steps + 2)? {
                return Err(format!("round {round}: writer {writer} has an unsent link").into());
            }
            // The retry of an acknowledged and of the unanswered request.
            if steps > 0 && !client.extend(writer, steps - 1)? {
                return Err("an acknowledged key was not replayed".into());
            }
            if !client.extend(writer, steps)? {
                return Err("the retry was refused".into());
            }
            committed[writer] = steps + 1;
        }
        let (_, stats) = client.send("GET", "/v1/stats", "", "")?;
        if stats["edge_count"].as_u64() != Some(committed.iter().sum()) {
            return Err(format!("round {round}: {committed:?} but {stats}").into());
        }
        child.0.kill()?;
        child.0.wait()?;
    }
    std::fs::remove_dir_all(&data)?;
    Ok((committed.iter().sum(), reads))
}

fn check(engine: &str, seed: u64) {
    let rounds = std::env::var("TEST_DURABLE_KILLS").map_or(3, |kills| kills.parse().unwrap());
    let (links, reads) = kill_rounds(engine, rounds, seed).unwrap();
    println!("{engine}: seed {seed}, {rounds} kills, {links} links, {reads} reads");
    assert!(links > 0 && reads > 0);
}

#[test]
fn compact_bfs_recovers_every_answered_write() {
    check("compact-bfs", 491);
}

#[test]
fn cluster_forest_recovers_every_answered_write() {
    check("cluster-forest", 492);
}

#[test]
fn ett_recovers_every_answered_write() {
    check("ett", 493);
}

#[test]
fn hdt_recovers_every_answered_write() {
    check("hdt", 494);
}
