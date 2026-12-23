//! Reproducible initial-load benchmark for durable and standalone graphs
//! (knotrel/knotrel#455).
//!
//! Generates a seeded random simple graph, starts a real `knotrel-server` on
//! an empty data directory, loads the graph through `POST /v1/batch` and
//! reports the load time, the server's peak sampled RSS and CPU time. It then
//! kills the server (`SIGKILL`), restarts it on the same directory and
//! reports the time until `/ready`. After the load and after the restart of a
//! durable graph it checks the node and edge counts and 256 seeded
//! connectivity queries against a union-find oracle.
//!
//! Request bodies are built before the clock starts, so the measured time is
//! transport plus server. Nodes are loaded before edges, with a barrier
//! between the two phases; within a phase, `--clients` connections take the
//! next batch in order.
//!
//! ```bash
//! cargo build --release -p knotrel-server --bin knotrel-server --example bulk_load
//! target/release/examples/bulk_load --server-bin target/release/knotrel-server \
//!   --mode durable --nodes 100000 --edges 200000 --seed 455 --clients 1 --runs 3
//! ```
//!
//! One JSON object per run is written to standard output. The dataset is
//! identified by `dataset_sha256`: SHA-256 of the lines `n,<id>` for every
//! node and `e,<source>,<target>` for every edge, in load order.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

type Error = Box<dyn std::error::Error + Send + Sync>;

/// The SplitMix64 generator (Steele, Lea and Flood, 2014).
struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A value below `bound` by multiply-shift; the bias is below 2^-40 for
    /// the sizes used here and identical on every run.
    fn below(&mut self, bound: u64) -> u64 {
        ((u128::from(self.next()) * u128::from(bound)) >> 64) as u64
    }
}

struct Options {
    server_bin: PathBuf,
    durable: bool,
    engine: String,
    nodes: u64,
    edges: usize,
    seed: u64,
    clients: usize,
    ops: usize,
    runs: usize,
    work_dir: PathBuf,
    env: Vec<(String, String)>,
    graceful: bool,
    bulk: bool,
    kills: usize,
}

/// The routes of the loaded graph: the default graph, or a created one.
struct Routes {
    batch: String,
    stats: String,
}

fn options() -> Result<Options, Error> {
    let mut options = Options {
        server_bin: "target/release/knotrel-server".into(),
        durable: true,
        engine: "cluster-forest".into(),
        nodes: 100_000,
        edges: 200_000,
        seed: 455,
        clients: 1,
        ops: 1024,
        runs: 1,
        work_dir: std::env::temp_dir(),
        env: Vec::new(),
        graceful: false,
        bulk: false,
        kills: 0,
    };
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let mut value = || args.next().ok_or_else(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--server-bin" => options.server_bin = value()?.into(),
            "--mode" => {
                options.durable = match value()?.as_str() {
                    "durable" => true,
                    "standalone" => false,
                    other => return Err(format!("unknown mode {other}").into()),
                }
            }
            "--engine" => options.engine = value()?,
            "--nodes" => options.nodes = value()?.parse()?,
            "--edges" => options.edges = value()?.parse()?,
            "--seed" => options.seed = value()?.parse()?,
            "--clients" => options.clients = value()?.parse()?,
            "--ops" => options.ops = value()?.parse()?,
            "--runs" => options.runs = value()?.parse()?,
            "--work-dir" => options.work_dir = value()?.into(),
            "--server-env" => {
                let pair = value()?;
                let (name, value) = pair.split_once('=').ok_or("--server-env NAME=VALUE")?;
                options.env.push((name.into(), value.into()));
            }
            "--graceful" => options.graceful = true,
            "--bulk" => options.bulk = true,
            "--kills" => options.kills = value()?.parse()?,
            other => return Err(format!("unknown argument {other}").into()),
        }
    }
    if options.nodes < 2 || options.clients == 0 || options.ops == 0 {
        return Err("need at least 2 nodes, 1 client and 1 operation per batch".into());
    }
    if options.edges as u128 > u128::from(options.nodes) * u128::from(options.nodes - 1) / 4 {
        return Err("at most half of all possible edges".into());
    }
    Ok(options)
}

/// The graph to load, with its oracle.
struct Dataset {
    nodes: u64,
    edges: Vec<(u64, u64)>,
    sha256: String,
    /// `(source, target, connected)`.
    queries: Vec<(u64, u64, bool)>,
}

/// `edges` distinct uniform edges without self-loops, in generation order.
fn generate(nodes: u64, edges: usize, seed: u64) -> Dataset {
    let mut random = SplitMix64(seed);
    let mut seen = HashSet::with_capacity(edges);
    let mut list = Vec::with_capacity(edges);
    while list.len() < edges {
        let (a, b) = (random.below(nodes), random.below(nodes));
        if a != b && seen.insert((a.min(b), a.max(b))) {
            list.push((a, b));
        }
    }
    let mut text = String::new();
    for node in 0..nodes {
        let _ = writeln!(text, "n,{node}");
    }
    for (a, b) in &list {
        let _ = writeln!(text, "e,{a},{b}");
    }
    let sha256 =
        knotrel_storage::sha256(text.as_bytes())
            .iter()
            .fold(String::new(), |mut hex, byte| {
                let _ = write!(hex, "{byte:02x}");
                hex
            });
    let mut parent: Vec<u64> = (0..nodes).collect();
    fn root(parent: &mut [u64], mut node: u64) -> u64 {
        while parent[node as usize] != node {
            parent[node as usize] = parent[parent[node as usize] as usize];
            node = parent[node as usize];
        }
        node
    }
    for &(a, b) in &list {
        let (a, b) = (root(&mut parent, a), root(&mut parent, b));
        parent[a as usize] = b;
    }
    let queries = (0..256)
        .map(|_| {
            let (a, b) = (random.below(nodes), random.below(nodes));
            (a, b, root(&mut parent, a) == root(&mut parent, b))
        })
        .collect();
    Dataset {
        nodes,
        edges: list,
        sha256,
        queries,
    }
}

/// One keep-alive HTTP/1.1 connection.
struct Client(BufReader<TcpStream>);

impl Client {
    fn connect(address: SocketAddr) -> Result<Self, Error> {
        let stream = TcpStream::connect(address)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(Duration::from_secs(120)))?;
        Ok(Self(BufReader::new(stream)))
    }

    /// Sends one request and returns the status and the body.
    fn send(&mut self, method: &str, path: &str, body: &[u8]) -> Result<(u16, Vec<u8>), Error> {
        let head = format!(
            "{method} {path} HTTP/1.1\r\nhost: knotrel\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
            body.len()
        );
        let mut request = Vec::with_capacity(head.len() + body.len());
        request.extend_from_slice(head.as_bytes());
        request.extend_from_slice(body);
        self.0.get_mut().write_all(&request)?;
        let mut line = String::new();
        self.0.read_line(&mut line)?;
        let status = line.split(' ').nth(1).ok_or("no status line")?.parse()?;
        let mut length = 0;
        loop {
            line.clear();
            self.0.read_line(&mut line)?;
            let header = line.trim_end();
            if header.is_empty() {
                break;
            }
            if let Some((name, value)) = header.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = value.trim().parse()?;
            }
        }
        let mut answer = vec![0; length];
        self.0.read_exact(&mut answer)?;
        Ok((status, answer))
    }
}

/// The `/v1/batch` bodies of the node phase and of the edge phase.
fn batches(dataset: &Dataset, ops: usize) -> [Vec<Vec<u8>>; 2] {
    let wrap = |operations: Vec<String>| {
        format!("{{\"operations\":[{}]}}", operations.join(",")).into_bytes()
    };
    let ids: Vec<u64> = (0..dataset.nodes).collect();
    [
        ids.chunks(ops)
            .map(|chunk| {
                wrap(
                    chunk
                        .iter()
                        .map(|id| format!("{{\"op\":\"add_node\",\"node\":\"{id}\"}}"))
                        .collect(),
                )
            })
            .collect(),
        dataset
            .edges
            .chunks(ops)
            .map(|chunk| {
                wrap(
                    chunk
                        .iter()
                        .map(|(a, b)| {
                            format!("{{\"op\":\"link\",\"source\":\"{a}\",\"target\":\"{b}\"}}")
                        })
                        .collect(),
                )
            })
            .collect(),
    ]
}

/// Sends every body of one phase over `clients` connections.
fn load(address: SocketAddr, bodies: &[Vec<u8>], clients: usize) -> Result<(), Error> {
    let next = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..clients)
            .map(|_| {
                scope.spawn(|| -> Result<(), Error> {
                    let mut client = Client::connect(address)?;
                    while let Some(body) = bodies.get(next.fetch_add(1, Ordering::Relaxed)) {
                        let (status, answer) = client.send("POST", "/v1/batch", body)?;
                        if status != 200 {
                            let answer = String::from_utf8_lossy(&answer).into_owned();
                            return Err(format!("batch answered {status}: {answer}").into());
                        }
                    }
                    Ok(())
                })
            })
            .collect();
        workers
            .into_iter()
            .try_for_each(|worker| worker.join().map_err(|_| "a client panicked")?)
    })
}

/// A running server; killed when dropped.
struct Server {
    child: Child,
    address: SocketAddr,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Server {
    /// Starts the server on `data` and waits until `/ready` answers 200.
    fn start(options: &Options, data: &Path) -> Result<(Self, Duration), Error> {
        let address = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
        let started = Instant::now();
        let mut command = Command::new(&options.server_bin);
        command
            .env("KNOTREL_ADDR", address.to_string())
            .env("KNOTREL_ENGINE", &options.engine)
            .env("KNOTREL_REQUEST_TIMEOUT_MS", "60000")
            .env("KNOTREL_MAX_NODES", options.nodes.to_string())
            .env("KNOTREL_MAX_EDGES", options.edges.to_string())
            .env("RUST_LOG", "warn")
            .stdout(Stdio::null());
        if options.durable {
            command
                .env("KNOTREL_MODE", "durable")
                .env("KNOTREL_DATA_DIR", data);
        }
        command.envs(options.env.iter().cloned());
        let mut server = Self {
            child: command.spawn()?,
            address,
        };
        loop {
            if let Some(status) = server.child.try_wait()? {
                return Err(format!("the server exited: {status}").into());
            }
            if let Ok(mut client) = Client::connect(address)
                && matches!(client.send("GET", "/ready", b""), Ok((200, _)))
            {
                return Ok((server, started.elapsed()));
            }
            if started.elapsed() > Duration::from_secs(120) {
                return Err("the server was not ready in 120 s".into());
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Resident KiB and CPU seconds from `ps`.
    fn usage(pid: u32) -> Option<(u64, f64)> {
        let output = Command::new("ps")
            .args(["-o", "rss=,time=", "-p", &pid.to_string()])
            .output()
            .ok()?;
        let text = String::from_utf8(output.stdout).ok()?;
        let mut fields = text.split_whitespace();
        let rss = fields.next()?.parse().ok()?;
        let cpu = fields.next()?.split(':').try_fold(0.0, |total, part| {
            Some(total * 60.0 + part.parse::<f64>().ok()?)
        })?;
        Some((rss, cpu))
    }
}

/// Checks the counts and the seeded queries.
fn verify(address: SocketAddr, routes: &Routes, dataset: &Dataset) -> Result<(), Error> {
    let mut client = Client::connect(address)?;
    let (_, stats) = client.send("GET", &routes.stats, b"")?;
    let stats: serde_json::Value = serde_json::from_slice(&stats)?;
    if stats["node_count"].as_u64() != Some(dataset.nodes)
        || stats["edge_count"].as_u64() != Some(dataset.edges.len() as u64)
    {
        return Err(format!("wrong counts: {stats}").into());
    }
    let operations: Vec<String> = dataset
        .queries
        .iter()
        .map(|(a, b, _)| format!("{{\"op\":\"connected\",\"source\":\"{a}\",\"target\":\"{b}\"}}"))
        .collect();
    let body = format!("{{\"operations\":[{}]}}", operations.join(","));
    let (_, answer) = client.send("POST", &routes.batch, body.as_bytes())?;
    let answer: serde_json::Value = serde_json::from_slice(&answer)?;
    for (index, (a, b, connected)) in dataset.queries.iter().enumerate() {
        if answer["results"][index]["connected"].as_bool() != Some(*connected) {
            return Err(format!("wrong answer for {a}-{b}").into());
        }
    }
    Ok(())
}

/// Bytes of every file under `dir`.
fn disk_bytes(dir: &Path) -> u64 {
    std::fs::read_dir(dir).map_or(0, |entries| {
        entries
            .flatten()
            .map(|entry| match entry.metadata() {
                Ok(meta) if meta.is_dir() => disk_bytes(&entry.path()),
                Ok(meta) => meta.len(),
                Err(_) => 0,
            })
            .sum()
    })
}

/// The import body of the bulk prototype: one JSON array per line, a node
/// `["1"]` or an edge `["1","2"]`.
fn import_body(dataset: &Dataset) -> Vec<u8> {
    let mut text = String::new();
    for node in 0..dataset.nodes {
        let _ = writeln!(text, "[\"{node}\"]");
    }
    for (a, b) in &dataset.edges {
        let _ = writeln!(text, "[\"{a}\",\"{b}\"]");
    }
    text.into_bytes()
}

/// Creates a durable graph and returns its identifier.
fn create_graph(address: SocketAddr) -> Result<String, Error> {
    let (status, answer) =
        Client::connect(address)?.send("POST", "/v1/graphs", b"{\"mode\":\"durable\"}")?;
    let answer: serde_json::Value = serde_json::from_slice(&answer)?;
    match answer["graph_id"].as_str() {
        Some(id) if status == 201 => Ok(id.to_owned()),
        _ => Err(format!("creation answered {status}: {answer}").into()),
    }
}

/// Kills the server at `kills` evenly spaced times of an import, from its
/// start to a quarter past its uninterrupted duration, restarts it and checks
/// that the graph is empty or complete, and complete if the import had been
/// acknowledged. Returns `(empty, complete, acknowledged)`.
fn kill_sweep(options: &Options, dataset: &Dataset) -> Result<(usize, usize, usize), Error> {
    let body = import_body(dataset);
    let data = options
        .work_dir
        .join(format!("knotrel-bulk-kill-{}", std::process::id()));
    let mut whole = Duration::ZERO;
    let (mut empty, mut complete, mut acknowledged) = (0, 0, 0);
    for kill in 0..=options.kills {
        let _ = std::fs::remove_dir_all(&data);
        let (mut server, _) = Server::start(options, &data)?;
        let address = server.address;
        let id = create_graph(address)?;
        let path = format!("/v1/graphs/{id}/import");
        let started = Instant::now();
        let answered = std::thread::scope(|scope| {
            let request = scope.spawn(|| {
                Client::connect(address)
                    .and_then(|mut client| client.send("POST", &path, &body))
                    .is_ok_and(|(status, _)| status == 201)
            });
            if kill > 0 {
                let at = whole.mul_f64(1.25 * kill as f64 / options.kills as f64);
                std::thread::sleep(at.saturating_sub(started.elapsed()));
                let _ = server.child.kill();
            }
            request.join().unwrap_or(false)
        });
        if kill == 0 {
            if !answered {
                return Err("the uninterrupted import failed".into());
            }
            whole = started.elapsed();
            continue;
        }
        let _ = server.child.wait();
        let (server, _) = Server::start(options, &data)?;
        let routes = Routes {
            batch: format!("/v1/graphs/{id}/batch"),
            stats: format!("/v1/graphs/{id}/stats"),
        };
        let (_, stats) = Client::connect(server.address)?.send("GET", &routes.stats, b"")?;
        let stats: serde_json::Value = serde_json::from_slice(&stats)?;
        acknowledged += usize::from(answered);
        if stats["node_count"].as_u64() == Some(0) && stats["edge_count"].as_u64() == Some(0) {
            if answered {
                return Err("an acknowledged import was lost".into());
            }
            empty += 1;
        } else {
            verify(server.address, &routes, dataset)?;
            complete += 1;
        }
    }
    std::fs::remove_dir_all(&data).ok();
    Ok((empty, complete, acknowledged))
}

fn run(options: &Options, dataset: &Dataset, phases: &[Vec<Vec<u8>>]) -> Result<String, Error> {
    let data = options
        .work_dir
        .join(format!("knotrel-bulk-load-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data);
    let (server, _) = Server::start(options, &data)?;
    let pid = server.child.id();
    let mut routes = Routes {
        batch: "/v1/batch".into(),
        stats: "/v1/stats".into(),
    };
    let mut import = String::new();
    if options.bulk {
        let id = create_graph(server.address)?;
        routes.batch = format!("/v1/graphs/{id}/batch");
        routes.stats = format!("/v1/graphs/{id}/stats");
        import = format!("/v1/graphs/{id}/import");
    }
    let (stop, peak) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicU64::new(0)),
    );
    let sampler = std::thread::spawn({
        let (stop, peak) = (Arc::clone(&stop), Arc::clone(&peak));
        move || {
            while !stop.load(Ordering::Relaxed) {
                if let Some((rss, _)) = Server::usage(pid) {
                    peak.fetch_max(rss, Ordering::Relaxed);
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    });
    let started = Instant::now();
    let mut stages = "null".to_owned();
    let loaded = if options.bulk {
        Client::connect(server.address)?
            .send("POST", &import, &phases[0][0])
            .and_then(|(status, answer)| {
                stages = String::from_utf8_lossy(&answer).into_owned();
                match status {
                    201 => Ok(()),
                    _ => Err(format!("import answered {status}: {stages}").into()),
                }
            })
    } else {
        phases
            .iter()
            .try_for_each(|bodies| load(server.address, bodies, options.clients))
    };
    let load_seconds = started.elapsed().as_secs_f64();
    stop.store(true, Ordering::Relaxed);
    let _ = sampler.join();
    loaded?;
    let cpu = Server::usage(pid).map_or(0.0, |(_, cpu)| cpu);
    verify(server.address, &routes, dataset)?;
    let disk = disk_bytes(&data);
    if options.graceful {
        let mut server = server;
        Command::new("kill").arg(pid.to_string()).status()?;
        server.child.wait()?;
    } else {
        drop(server);
    }
    let restart = if options.durable {
        let (server, ready) = Server::start(options, &data)?;
        verify(server.address, &routes, dataset)?;
        format!("{:.3}", ready.as_secs_f64())
    } else {
        "null".into()
    };
    std::fs::remove_dir_all(&data).ok();
    Ok(format!(
        "{{\"mode\":\"{}\",\"engine\":\"{}\",\"nodes\":{},\"edges\":{},\"seed\":{},\"dataset_sha256\":\"{}\",\
         \"clients\":{},\"ops_per_batch\":{},\"batches\":{},\"load_s\":{load_seconds:.3},\
         \"server_cpu_s\":{cpu:.2},\"peak_rss_mib\":{},\"disk_mib\":{},\"restart_ready_s\":{restart},\"import\":{stages}}}",
        if options.durable {
            "durable"
        } else {
            "standalone"
        },
        options.engine,
        dataset.nodes,
        dataset.edges.len(),
        options.seed,
        dataset.sha256,
        options.clients,
        options.ops,
        phases.iter().map(Vec::len).sum::<usize>(),
        peak.load(Ordering::Relaxed) / 1024,
        disk / (1024 * 1024),
    ))
}

fn main() -> Result<(), Error> {
    let options = options()?;
    let dataset = generate(options.nodes, options.edges, options.seed);
    if options.kills > 0 {
        let (empty, complete, acknowledged) = kill_sweep(&options, &dataset)?;
        println!(
            "{{\"dataset_sha256\":\"{}\",\"kills\":{},\"empty\":{empty},\"complete\":{complete},\
             \"acknowledged\":{acknowledged}}}",
            dataset.sha256, options.kills
        );
        return Ok(());
    }
    let phases = if options.bulk {
        vec![vec![import_body(&dataset)]]
    } else {
        Vec::from(batches(&dataset, options.ops))
    };
    for _ in 0..options.runs {
        println!("{}", run(&options, &dataset, &phases)?);
    }
    Ok(())
}
