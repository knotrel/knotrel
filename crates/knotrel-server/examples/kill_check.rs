//! Kills a durable server at random times under load, restarts it and checks
//! the recovered graph (ADR 0049 research prototype).
//!
//! ```bash
//! cargo run --release -p knotrel-server --example kill_check -- \
//!   target/release/knotrel-server cluster-forest 40 49 sigkill
//! ```
//!
//! Arguments: server binary, engine, rounds, seed, and `sigkill` (at a random
//! time) or `abort` (the prototype stops itself between the sync and the
//! apply of a random planned group; needs `RESEARCH_PLAN_SYNC_APPLY=1`).
//!
//! Six writers each extend their own path, one keyed `link` per request; two
//! readers ask whether paths are connected. After each kill the server is
//! restarted on the same directory: every acknowledged link must be there,
//! every link a reader saw must be there, no path may have more than one
//! unacknowledged link, and the retry of every writer's last key must answer
//! `changed: true` whether or not it was committed. A final restart counts
//! every edge. `SIGKILL` keeps the page cache: writes lost with unsynced
//! pages are covered by the in-memory tests.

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

fn start(
    binary: &str,
    engine: &str,
    data: &Path,
    abort_after: u64,
) -> Result<(Server, SocketAddr), Error> {
    let address = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let mut child = Server(
        Command::new(binary)
            .env("KNOTREL_ADDR", address.to_string())
            .env("KNOTREL_ENGINE", engine)
            .env("KNOTREL_MODE", "durable")
            .env("KNOTREL_DATA_DIR", data)
            .env("RUST_LOG", "warn")
            .env("RESEARCH_ABORT_AFTER_SYNC", abort_after.to_string())
            .stdout(Stdio::null())
            .spawn()?,
    );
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

fn main() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (binary, engine) = (&args[0], &args[1]);
    let (rounds, seed): (u64, u64) = (args[2].parse()?, args[3].parse()?);
    let abort = args[4] == "abort";
    let mut state = seed;
    let data = std::env::temp_dir().join(format!("knotrel-kill-check-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data);
    // Links known to be committed, per writer.
    let mut committed = [0u64; WRITERS];
    let (mut unanswered, mut found, mut reads) = (0u64, 0u64, 0u64);
    for round in 0..rounds {
        let groups = if abort {
            1 + random(&mut state, 150)
        } else {
            0
        };
        let (mut child, address) = start(binary, engine, &data, groups)?;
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
            if abort {
                let started = Instant::now();
                while child.0.try_wait()?.is_none() {
                    if started.elapsed() > Duration::from_secs(30) {
                        let _ = child.0.kill();
                        stop.store(true, Ordering::Relaxed);
                        return Err("the server did not abort: is the switch on?".into());
                    }
                    std::thread::sleep(Duration::from_millis(2));
                }
            } else {
                std::thread::sleep(limit);
                child.0.kill()?;
            }
            stop.store(true, Ordering::Relaxed);
            Ok(())
        })?;
        child.0.wait()?;
        reads += asked.load(Ordering::Relaxed);
        let (mut child, address) = start(binary, engine, &data, 0)?;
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
            unanswered += 1;
            found += u64::from(client.connected(base, base + steps + 1)?);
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
    std::fs::remove_dir_all(&data).ok();
    println!(
        "{{\"engine\":\"{engine}\",\"mode\":\"{}\",\"seed\":{seed},\"kills\":{rounds},\"links\":{},\"reads\":{reads},\"unanswered\":{unanswered},\"unanswered_found\":{found},\"violations\":0}}",
        args[4],
        committed.iter().sum::<u64>()
    );
    Ok(())
}
