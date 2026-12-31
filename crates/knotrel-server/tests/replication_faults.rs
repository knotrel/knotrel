//! Replicated graphs under faults, with real processes: three nodes, their
//! three-member etcd, and a proxy on every link between them (ADR 0038,
//! Verification).
//!
//! Clients write and read one graph all the time, each write under an
//! idempotency key that is retried until it is answered. Meanwhile a schedule
//! kills, pauses or cuts off nodes, and does what an operator would: it
//! promotes a replica or moves the graph. At the end every process runs again
//! and the graph takes writes. Then the history of what the clients saw must be
//! linearizable (`src/replication/checker.rs`): no acknowledged write lost, no
//! write seen and then lost, none applied twice, no two owners.
//!
//! Ignored by default: `scripts/etcd-layout2-check.sh` starts the etcd and runs
//! it. `TEST_REPLICATION_ROUNDS` repeats each schedule (default 1).

#![cfg(all(unix, feature = "test-support"))]

#[path = "../src/replication/checker.rs"]
mod checker;

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use checker::{Call, Operation, linearizable};
use serde_json::{Value, json};

/// The writes of one history: the checker takes at most 128 operations.
const WRITES: u32 = 40;
/// The reads of one history.
const READS: u32 = 40;
const WRITERS: u32 = 3;
/// How long a node, a promotion or the graph may take to come back: more than
/// a lease and the pauses between attempts.
const PATIENCE: Duration = Duration::from_secs(90);

// ----- Links ------------------------------------------------------------------

/// A TCP proxy. While it is cut, bytes and new connections wait, as on a
/// network that drops packets; once it is whole again they arrive late.
///
/// Its threads end when it is dropped: a test process runs hundreds of rounds,
/// each with links of its own.
struct Link {
    address: SocketAddr,
    state: Arc<LinkState>,
    listener: Option<JoinHandle<()>>,
}

#[derive(Default)]
struct LinkState {
    cut: AtomicBool,
    /// Set when the link is dropped.
    closed: AtomicBool,
}

/// How often a connection without traffic looks whether its link is closed.
const LINK_POLL: Duration = Duration::from_millis(100);

impl LinkState {
    fn closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Waits until the link is whole; `false` if it is closed instead.
    fn wait_whole(&self) -> bool {
        while self.cut.load(Ordering::SeqCst) && !self.closed() {
            std::thread::sleep(Duration::from_millis(5));
        }
        !self.closed()
    }

    /// Passes on what `from` sends, until either end or the link closes.
    fn copy(&self, mut from: TcpStream, mut to: TcpStream) {
        let _ = from.set_read_timeout(Some(LINK_POLL));
        let mut buffer = [0; 1 << 16];
        while !self.closed() {
            match from.read(&mut buffer) {
                Ok(0) => break,
                Ok(read) => {
                    if !self.wait_whole() || to.write_all(&buffer[..read]).is_err() {
                        break;
                    }
                }
                Err(error) => match error.kind() {
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted => {}
                    _ => break,
                },
            }
        }
        let _ = from.shutdown(std::net::Shutdown::Both);
        let _ = to.shutdown(std::net::Shutdown::Both);
    }

    fn connect(&self, client: TcpStream, target: SocketAddr) {
        if !self.wait_whole() {
            return;
        }
        let Ok(server) = TcpStream::connect(target) else {
            return;
        };
        let (Ok(from), Ok(to)) = (client.try_clone(), server.try_clone()) else {
            return;
        };
        std::thread::scope(|scope| {
            scope.spawn(|| self.copy(server, client));
            self.copy(from, to);
        });
    }
}

impl Link {
    fn to(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let state = Arc::new(LinkState::default());
        let shared = Arc::clone(&state);
        let listener = std::thread::spawn(move || {
            let state = &*shared;
            // Leaving the scope waits for the connections.
            std::thread::scope(|scope| {
                for client in listener.incoming().filter_map(Result::ok) {
                    if state.closed() {
                        break;
                    }
                    scope.spawn(move || state.connect(client, target));
                }
            });
        });
        Self {
            address,
            state,
            listener: Some(listener),
        }
    }

    fn cut(&self, cut: bool) {
        self.state.cut.store(cut, Ordering::SeqCst);
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.state.closed.store(true, Ordering::SeqCst);
        // The listener looks at `closed` when a connection comes.
        let woken = TcpStream::connect(self.address);
        if let Some(listener) = self.listener.take().filter(|_| woken.is_ok()) {
            let _ = listener.join();
        }
    }
}

/// Every round has twelve links: threads that outlive them add up to the
/// system's limit for one process.
#[test]
fn a_dropped_link_leaves_no_thread_behind() {
    let target = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = target.local_addr().unwrap();
    // Unused, whole with an open connection, cut with bytes that wait, and cut
    // with a connection that waits.
    for (connected, cut_before, cut_after) in [
        (false, false, false),
        (true, false, false),
        (true, false, true),
        (true, true, true),
    ] {
        let link = Link::to(address);
        let state = Arc::clone(&link.state);
        link.cut(cut_before);
        let mut client = connected.then(|| TcpStream::connect(link.address).unwrap());
        let mut server = None;
        if let Some(client) = client.as_mut().filter(|_| !cut_before) {
            client.write_all(b"through").unwrap();
            let (mut accepted, _) = target.accept().unwrap();
            let mut read = [0; 7];
            accepted.read_exact(&mut read).unwrap();
            assert_eq!(&read, b"through");
            server = Some(accepted);
        }
        link.cut(cut_after);
        if let Some(client) = &mut client {
            client.write_all(b"late").unwrap();
        }
        // Both ends are still open.
        drop(link);
        assert_eq!(Arc::strong_count(&state), 1, "no thread has the state");
        drop((client, server));
    }
}

// ----- Processes ----------------------------------------------------------------

/// The settings that the script exports.
struct Etcd {
    endpoints: Vec<SocketAddr>,
    ca: String,
    cert: String,
    key: String,
    /// The internal certificates of the nodes.
    internal: PathBuf,
}

impl Etcd {
    fn read() -> Option<Self> {
        let var = |name: &str| std::env::var(format!("KNOTREL_TEST_L2_{name}")).ok();
        let Some(endpoints) = var("ENDPOINTS") else {
            assert!(var("REQUIRED").is_none(), "the etcd settings are missing");
            return None;
        };
        let address = |url: &str| url.trim_start_matches("https://").parse().unwrap();
        Some(Self {
            endpoints: endpoints.split(',').map(address).collect(),
            ca: var("CA")?,
            cert: var("CERT")?,
            key: var("KEY")?,
            internal: PathBuf::from(var("HOOKS")?).join("internal"),
        })
    }
}

fn server() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_knotrel-server"));
    // The server refuses `KNOTREL_*` variables that it does not know.
    command.env_clear();
    if let Ok(value) = std::env::var("LLVM_PROFILE_FILE") {
        command.env("LLVM_PROFILE_FILE", value);
    }
    command
}

/// The ports of the nodes: below those that Linux and macOS give to outgoing
/// connections and to listeners on port 0. A port from there may be taken
/// again before its node listens on it; a node goes on without its internal
/// listener, so that only its replicas notice, once it leads.
const PORTS: Range<u16> = 10_240..20_000;

/// An address for a node, free now and not given before by this process, until
/// all of [`PORTS`] are used.
fn own_address() -> SocketAddr {
    static GIVEN: AtomicU32 = AtomicU32::new(0);
    let count = u32::from(PORTS.end - PORTS.start);
    // Test processes that run at the same time start at different ports.
    let first = std::process::id().wrapping_mul(997) % count;
    for _ in 0..count {
        let next = GIVEN.fetch_add(1, Ordering::SeqCst) % count;
        let offset = u16::try_from((first + next) % count).unwrap();
        let address = SocketAddr::from(([127, 0, 0, 1], PORTS.start + offset));
        if TcpListener::bind(address).is_ok() {
            return address;
        }
    }
    panic!("no free port in {PORTS:?}");
}

#[test]
fn the_nodes_have_ports_of_their_own() {
    let given: BTreeSet<_> = (0..600).map(|_| own_address().port()).collect();
    assert_eq!(given.len(), 600);
    assert!(given.iter().all(|port| PORTS.contains(port)));
}

struct Node {
    name: String,
    http: SocketAddr,
    /// To each etcd member.
    etcd: Vec<Link>,
    /// From the other nodes to this one: replicas fetch from the owner.
    peers: Link,
    settings: Vec<(&'static str, String)>,
    data: PathBuf,
    log: PathBuf,
    process: Option<Child>,
}

impl Drop for Node {
    fn drop(&mut self) {
        self.kill();
    }
}

impl Node {
    /// Starts it as on a disk with room for `more` bytes at the end of its
    /// newest log file: a write beyond them fails, and so does any file larger
    /// than that.
    fn start_with_room_for(&mut self, more: u64) {
        assert!(self.process.is_none());
        let newest = files(&self.data)
            .into_iter()
            .filter(|path| path.extension().is_some_and(|kind| kind == "knrw"))
            .max()
            .unwrap();
        let blocks = (newest.metadata().unwrap().len() + more).div_ceil(512);
        // Ignored, the signal of a write beyond the limit leaves an error.
        // The log goes nowhere: the limit is for every file.
        let run = "trap '' XFSZ; ulimit -f \"$1\"; exec \"$2\"";
        let mut command = Command::new("/bin/sh");
        command.env_clear();
        command.envs(self.settings.iter().map(|(name, value)| (name, value)));
        let binary = env!("CARGO_BIN_EXE_knotrel-server");
        command.args(["-c", run, "sh", &blocks.to_string(), binary]);
        self.process = Some(command.stdout(Stdio::null()).spawn().unwrap());
    }

    fn start(&mut self) {
        assert!(self.process.is_none());
        let log = std::fs::File::options()
            .create(true)
            .append(true)
            .open(&self.log);
        let mut command = server();
        command.envs(self.settings.iter().map(|(name, value)| (name, value)));
        let command = command.stdout(log.unwrap()).stderr(Stdio::inherit());
        self.process = Some(command.spawn().unwrap());
    }

    fn runs(&mut self) -> bool {
        let process = self.process.as_mut().unwrap();
        process.try_wait().unwrap().is_none()
    }

    fn signal(&self, signal: &str) {
        let id = self.process.as_ref().unwrap().id().to_string();
        let sent = Command::new("kill").args([signal, &id]).status().unwrap();
        assert!(sent.success());
    }

    /// `SIGKILL`, also if it is paused.
    fn kill(&mut self) {
        if let Some(mut process) = self.process.take() {
            let _ = process.kill();
            let _ = process.wait();
        }
    }

    fn cut_etcd(&self, cut: bool) {
        self.etcd.iter().for_each(|link| link.cut(cut));
    }

    fn ask(&self, method: &str, path: &str, body: &Value) -> Option<(u16, Value)> {
        let body = if body.is_null() {
            String::new()
        } else {
            body.to_string()
        };
        let answer = request(self.http, method, path, "", &body)?;
        Some((answer.status, answer.body))
    }
}

struct Answer {
    status: u16,
    /// The graph's version after the request.
    version: Option<u64>,
    body: Value,
    text: String,
}

/// One request on a connection of its own; `None` without an answer.
fn request(address: SocketAddr, method: &str, path: &str, key: &str, body: &str) -> Option<Answer> {
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_secs(1)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(4))).ok()?;
    let key = match key {
        "" => String::new(),
        key => format!("idempotency-key: {key}\r\n"),
    };
    let head = format!(
        "{method} {path} HTTP/1.1\r\nhost: knotrel\r\nconnection: close\r\n{key}\
         content-type: application/json\r\ncontent-length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).ok()?;
    stream.write_all(body.as_bytes()).ok()?;
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).ok()?;
    let status = line.split(' ').nth(1)?.parse().ok()?;
    let (mut length, mut version) = (0, None);
    loop {
        line.clear();
        if reader.read_line(&mut line).ok()? == 0 {
            return None;
        }
        let header = line.trim_end().to_ascii_lowercase();
        if header.is_empty() {
            break;
        }
        if let Some(value) = header.strip_prefix("content-length:") {
            length = value.trim().parse().ok()?;
        } else if let Some(value) = header.strip_prefix("x-knotrel-state-version:") {
            version = value.trim().parse().ok();
        }
    }
    let mut answer = vec![0; length];
    reader.read_exact(&mut answer).ok()?;
    Some(Answer {
        status,
        version,
        body: serde_json::from_slice(&answer).unwrap_or_default(),
        text: String::from_utf8_lossy(&answer).into_owned(),
    })
}

/// Every file under `dir`.
fn files(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.append(&mut files(&path));
        } else {
            found.push(path);
        }
    }
    found
}

/// Waits for `attempt` to give something.
#[track_caller]
fn until<T>(what: &str, mut attempt: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + PATIENCE;
    loop {
        if let Some(value) = attempt() {
            return value;
        }
        assert!(Instant::now() < deadline, "not within {PATIENCE:?}: {what}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

// ----- The cluster ----------------------------------------------------------------

struct Cluster {
    etcd: Etcd,
    dir: PathBuf,
    nodes: Vec<Node>,
    graph: String,
}

impl Cluster {
    /// Three nodes, and a graph on the first with `replicas` replicas at level
    /// `ack` and a vertex for each end of each write.
    fn start(name: &str, replicas: u32, ack: &str) -> Option<Self> {
        let etcd = Etcd::read()?;
        let dir =
            std::env::temp_dir().join(format!("knotrel-faults-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let root = dir.join("root");
        std::fs::write(&root, "root-test-password").unwrap();
        let mut config = knotrel_cluster::EtcdConfig::new(
            etcd.endpoints
                .iter()
                .map(|address| format!("https://{address}"))
                .collect(),
            &etcd.ca,
            &etcd.cert,
            &etcd.key,
        );
        config.request_timeout = Duration::from_secs(5);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let reset = knotrel_cluster::Layout2Operator::reset(config, &root, 128, 9);
        drop(runtime.block_on(reset).expect("resets etcd"));

        let mut cluster = Self {
            etcd,
            dir,
            nodes: Vec::new(),
            graph: String::new(),
        };
        for name in ["n1", "n2", "n3"] {
            let node = cluster.provision(name);
            cluster.nodes.push(node);
        }
        for node in &mut cluster.nodes {
            node.start();
        }
        for node in &mut cluster.nodes {
            until("a node is ready", || {
                assert!(node.runs(), "a node exited");
                node.ask("GET", "/ready", &Value::Null)
                    .filter(|(status, _)| *status == 200)
            });
            until("the other nodes can reach a node", || {
                let log = std::fs::read_to_string(&node.log).ok()?;
                log.contains("internal listener for migrations")
                    .then_some(())
            });
        }
        let first = &cluster.nodes[0];
        cluster.graph = until("the graph is created", || {
            let (status, body) = first.ask("POST", "/v1/graphs", &json!({"mode": "durable"}))?;
            (status == 201).then(|| body["id"].as_str().unwrap().to_owned())
        });
        let vertices: Vec<_> = (0..2 * (WRITES + 1))
            .map(|node| json!({"op": "add_node", "node": node.to_string()}))
            .collect();
        let (status, body) = first
            .ask(
                "POST",
                &cluster.path("/batch"),
                &json!({"operations": vertices}),
            )
            .unwrap();
        assert_eq!(status, 200, "{body}");
        let setting = json!({"replication": {"replicas": replicas, "ack": ack}});
        until("replication is on", || {
            let (status, _) = first.ask("PATCH", &cluster.path(""), &setting)?;
            (status == 200).then_some(())
        });
        let members = usize::try_from(replicas).unwrap() + 1;
        until("the replicas are in sync", || {
            (cluster.in_sync(0)?.len() == members).then_some(())
        });
        Some(cluster)
    }

    fn path(&self, rest: &str) -> String {
        format!("/v1/graphs/{}{rest}", self.graph)
    }

    fn admin(&self, rest: &str) -> String {
        format!("/v1/cluster/graphs/{}{rest}", self.graph)
    }

    /// Runs `knotrel-server cluster …` as the operator.
    fn operator(&self, args: &[&str]) -> Result<String, String> {
        let endpoints = self.etcd.endpoints.iter();
        let endpoints = endpoints.map(|address| format!("https://{address}"));
        let output = server()
            .arg("cluster")
            .args(args)
            .env(
                "KNOTREL_CLUSTER_ETCD_ENDPOINTS",
                endpoints.collect::<Vec<_>>().join(","),
            )
            .env("KNOTREL_CLUSTER_ETCD_CA_FILE", &self.etcd.ca)
            .env("KNOTREL_OPERATOR_ETCD_CERT_FILE", &self.etcd.cert)
            .env("KNOTREL_OPERATOR_ETCD_KEY_FILE", &self.etcd.key)
            .env("KNOTREL_OPERATOR_ETCD_PASSWORD_FILE", self.dir.join("root"))
            .output()
            .unwrap();
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        if output.status.success() {
            Ok(text(&output.stdout))
        } else {
            Err(text(&output.stderr))
        }
    }

    fn provision(&self, name: &str) -> Node {
        let key = self.dir.join(format!("{name}.key"));
        let password = self.dir.join(format!("{name}.password"));
        std::fs::write(&password, format!("{name}-password")).unwrap();
        let shown = |path: &Path| path.to_str().unwrap().to_owned();
        let generated = self.operator(&["generate-key", &shown(&key)]).unwrap();
        let public = generated
            .lines()
            .find_map(|line| line.strip_prefix("public_key: "))
            .unwrap();
        let file = shown(&password);
        let args = ["provision", name, "--password-file", &file, "--public-key"];
        self.operator(&[&args[..], &[public]].concat()).unwrap();

        let (http, internal) = (own_address(), own_address());
        let peers = Link::to(internal);
        let etcd: Vec<_> = self.etcd.endpoints.iter().map(|to| Link::to(*to)).collect();
        let endpoints: Vec<_> = etcd
            .iter()
            .map(|link| format!("https://{}", link.address))
            .collect();
        let certificate = |file: &str| shown(&self.etcd.internal.join(file));
        let settings = vec![
            ("KNOTREL_ADDR", http.to_string()),
            ("KNOTREL_DATA_DIR", shown(&self.dir.join(name))),
            ("KNOTREL_REQUEST_TIMEOUT_MS", "2000".into()),
            ("KNOTREL_CLUSTER", "true".into()),
            ("KNOTREL_STORAGE_FORMAT_UPGRADE", "true".into()),
            ("KNOTREL_CLUSTER_NODE_ID", name.into()),
            ("KNOTREL_CLUSTER_ADVERTISE_URL", format!("http://{http}")),
            ("KNOTREL_CLUSTER_INTERNAL_LISTEN", internal.to_string()),
            (
                "KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL",
                format!("https://{name}.localhost:{}", peers.address.port()),
            ),
            ("KNOTREL_CLUSTER_INTERNAL_TLS", "mutual".into()),
            ("KNOTREL_CLUSTER_INTERNAL_CA_FILE", certificate("ca.pem")),
            (
                "KNOTREL_CLUSTER_INTERNAL_CERT_FILE",
                certificate(&format!("{name}.pem")),
            ),
            (
                "KNOTREL_CLUSTER_INTERNAL_KEY_FILE",
                certificate(&format!("{name}-key.pem")),
            ),
            ("KNOTREL_CLUSTER_ETCD_ENDPOINTS", endpoints.join(",")),
            ("KNOTREL_CLUSTER_ETCD_CA_FILE", self.etcd.ca.clone()),
            ("KNOTREL_CLUSTER_ETCD_CERT_FILE", self.etcd.cert.clone()),
            ("KNOTREL_CLUSTER_ETCD_KEY_FILE", self.etcd.key.clone()),
            ("KNOTREL_CLUSTER_ETCD_AUTH", "password".into()),
            ("KNOTREL_CLUSTER_ETCD_PASSWORD_FILE", file),
            ("KNOTREL_CLUSTER_SIGNING_KEY_FILE", shown(&key)),
            ("KNOTREL_METRICS_ENABLED", "true".into()),
            ("RUST_LOG", "info".into()),
            ("NO_COLOR", "1".into()),
        ];
        Node {
            name: name.into(),
            http,
            etcd,
            peers,
            settings,
            data: self.dir.join(name),
            log: self.dir.join(format!("{name}.log")),
            process: None,
        }
    }

    /// What node `on` knows of the graph.
    fn seen(&self, on: usize) -> Option<Value> {
        let (status, body) = self.nodes[on].ask("GET", &self.admin(""), &Value::Null)?;
        (status == 200).then_some(body)
    }

    fn in_sync(&self, on: usize) -> Option<Vec<String>> {
        let seen = self.seen(on)?;
        let members = seen["replication"]["in_sync"].as_array()?.iter();
        Some(members.map(|name| name.as_str().unwrap().into()).collect())
    }

    /// Makes node `to` the owner, as an operator does once the owner is lost.
    fn promote(&self, to: usize) {
        self.promote_with(to, &["--yes"], false);
    }

    fn promote_with(&self, to: usize, consent: &[&str], accept_data_loss: bool) {
        let name = self.nodes[to].name.clone();
        let mut refusals = BTreeSet::new();
        let mut asked = None;
        until("a promotion", || {
            // A request without an answer may have done it.
            if let Some(epoch) = asked
                && is_promoted(&self.seen(to)?, &name, epoch)
            {
                eprintln!("promote {name}: done by a request without an answer");
                return Some(());
            }
            let assigned = [&["assign-promotion", &self.graph, &name], consent].concat();
            let assigned = self.operator(&assigned);
            if let Err(reason) = assigned {
                // The owner's lease has not ended yet, or `to` is not in sync.
                refusals.insert(reason);
                return None;
            }
            let epoch = self.seen(to)?["epoch"].clone();
            asked = epoch.as_str()?.parse().ok();
            let body = json!({
                "node": name,
                "expected_epoch": epoch,
                "accept_data_loss": accept_data_loss,
            });
            let (status, body) = self.nodes[to].ask("POST", &self.admin("/promote"), &body)?;
            eprintln!("promote {name}: {status} {body}");
            (status == 200).then(|| assert_eq!(body["data_loss_possible"], accept_data_loss))
        });
        eprintln!("refused before: {refusals:?}");
    }

    /// Asks for a switchover from node `from` to node `to`.
    fn hand_over(&self, from: usize, to: usize) {
        let body = json!({"destination": self.nodes[to].name});
        until("a move request", || {
            let (status, body) = self.nodes[from].ask("POST", &self.admin("/move"), &body)?;
            eprintln!("move: {status} {body}");
            (status < 300).then_some(())
        });
    }

    fn owned_by(&self, on: usize, name: &str) {
        until("the new owner", || {
            (self.seen(on)?["owner"] == name).then_some(())
        });
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.nodes.iter_mut().for_each(Node::kill);
        if std::thread::panicking() {
            for node in &self.nodes {
                let log = std::fs::read_to_string(&node.log).unwrap_or_default();
                // Thousands of requests that are tried again would hide the rest.
                let (requests, others): (Vec<_>, Vec<_>) = log
                    .lines()
                    .partition(|line| line.contains("handled request"));
                eprintln!("## the end of the log of {}", node.name);
                for (lines, last) in [(others, 200), (requests, 10)] {
                    for line in &lines[lines.len().saturating_sub(last)..] {
                        eprintln!("{line}");
                    }
                }
            }
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

// ----- Clients ----------------------------------------------------------------------

/// The answers that say that nothing was applied (docs/http-api.md).
const NO_EFFECT: [&str; 7] = [
    "graph_not_owned",
    "graph_owner_unavailable",
    "graph_moving",
    "graph_loading",
    "replication_unavailable",
    "replication_lagging",
    "busy",
];

struct Clients {
    addresses: Vec<SocketAddr>,
    path: String,
    /// The version before the first write.
    base: u64,
    began: Instant,
    history: Mutex<Vec<Operation>>,
    next: AtomicU32,
    /// Set when the schedule is over: the clients go on without pauses.
    over: AtomicBool,
}

impl Clients {
    fn new(cluster: &Cluster) -> Self {
        let (_, stats) = cluster.nodes[0]
            .ask("GET", &cluster.path("/stats"), &Value::Null)
            .unwrap();
        Self {
            addresses: cluster.nodes.iter().map(|node| node.http).collect(),
            path: cluster.path(""),
            base: stats["state_version"].as_str().unwrap().parse().unwrap(),
            began: Instant::now(),
            history: Mutex::default(),
            next: AtomicU32::new(0),
            over: AtomicBool::new(false),
        }
    }

    fn now(&self) -> u64 {
        u64::try_from(self.began.elapsed().as_micros()).unwrap()
    }

    /// How many writes there were after the request.
    fn position(&self, answer: &Answer) -> usize {
        usize::try_from(answer.version.unwrap() - self.base).unwrap()
    }

    fn pause(&self, during: Duration) {
        if !self.over.load(Ordering::SeqCst) {
            std::thread::sleep(during);
        }
    }

    /// Each write is a new edge, retried under its key until it is answered.
    fn write(&self) {
        loop {
            let key = self.next.fetch_add(1, Ordering::SeqCst);
            if key >= WRITES {
                return;
            }
            let (source, target) = ((2 * key).to_string(), (2 * key + 1).to_string());
            let body = json!({"op": "link", "source": source, "target": target}).to_string();
            let path = format!("{}/operations", self.path);
            let deadline = Instant::now() + 2 * PATIENCE;
            // The first attempt whose outcome is unknown: the later ones are the
            // same write.
            let mut unknown = None;
            let mut nodes = self.addresses.iter().cycle();
            loop {
                let began = self.now();
                let answer = request(
                    *nodes.next().unwrap(),
                    "POST",
                    &path,
                    &format!("write-{key}"),
                    &body,
                );
                let ended = self.now();
                if let Some(answer) = answer.as_ref().filter(|answer| answer.status == 200) {
                    assert_eq!(answer.body["changed"], true, "{}", answer.body);
                    let answer = Some(self.position(answer));
                    let mut history = self.history.lock().unwrap();
                    if let Some(began) = unknown {
                        history.push(Operation {
                            call: Call::Write { key, answer: None },
                            began,
                            ended: None,
                        });
                    }
                    history.push(Operation {
                        call: Call::Write { key, answer },
                        began,
                        ended: Some(ended),
                    });
                    break;
                }
                let refused = answer
                    .as_ref()
                    .and_then(|answer| answer.body["code"].as_str());
                if !refused.is_some_and(|code| NO_EFFECT.contains(&code)) {
                    unknown.get_or_insert(began);
                }
                assert!(Instant::now() < deadline, "write {key}: {refused:?}");
                std::thread::sleep(Duration::from_millis(20));
            }
            self.pause(Duration::from_millis(250));
        }
    }

    /// Each read asks for every edge at once.
    fn read(&self) {
        let queries: Vec<_> = (0..WRITES)
            .map(|key| {
                let (source, target) = ((2 * key).to_string(), (2 * key + 1).to_string());
                json!({"op": "connected", "source": source, "target": target})
            })
            .collect();
        let body = json!({ "operations": queries }).to_string();
        let path = format!("{}/batch", self.path);
        let mut nodes = self.addresses.iter().cycle();
        let deadline = Instant::now() + 2 * PATIENCE;
        let mut done = 0;
        while done < READS {
            let began = self.now();
            let answer = request(*nodes.next().unwrap(), "POST", &path, "", &body);
            let ended = self.now();
            let Some(answer) = answer.filter(|answer| answer.status == 200) else {
                assert!(Instant::now() < deadline, "the reads get no answer");
                std::thread::sleep(Duration::from_millis(20));
                continue;
            };
            let results = answer.body["results"].as_array().unwrap();
            let edges: BTreeSet<u32> = (0..WRITES)
                .zip(results)
                .filter(|(_, result)| result["connected"] == true)
                .map(|(key, _)| key)
                .collect();
            assert_eq!(edges.len(), self.position(&answer), "{}", answer.body);
            self.history.lock().unwrap().push(Operation {
                call: Call::ReadSet { answer: edges },
                began,
                ended: Some(ended),
            });
            done += 1;
            self.pause(Duration::from_millis(500));
        }
    }
}

/// The rounds that `TEST_REPLICATION_ROUNDS` asks for, by default one.
fn rounds(setting: Option<&str>) -> u64 {
    let rounds = setting.map_or(1, |rounds| rounds.parse().expect("a number of rounds"));
    assert!(rounds > 0, "at least one round");
    rounds
}

/// Runs `round` on a new cluster in each round, and says when it has passed.
/// Every schedule goes through here, so that none ignores the number of rounds.
fn each_round(name: &str, replicas: u32, ack: &str, round: impl Fn(Cluster, u64)) {
    let setting = std::env::var("TEST_REPLICATION_ROUNDS").ok();
    let rounds = rounds(setting.as_deref());
    for number in 0..rounds {
        let Some(cluster) = Cluster::start(name, replicas, ack) else {
            return;
        };
        round(cluster, number);
        println!("{name}: round {} of {rounds} passed", number + 1);
    }
}

#[test]
fn the_number_of_rounds_is_read() {
    assert_eq!(rounds(None), 1);
    assert_eq!(rounds(Some("50")), 50);
    for wrong in ["", "0", "-1", "many"] {
        assert!(std::panic::catch_unwind(|| rounds(Some(wrong))).is_err());
    }
}

/// A schedule that starts its cluster itself would run once, whatever
/// `TEST_REPLICATION_ROUNDS` says.
#[test]
fn every_schedule_runs_in_rounds() {
    let source = include_str!("replication_faults.rs");
    let marker = concat!("#[ignore = ", "\"needs the three-member etcd");
    let schedules: Vec<_> = source.split(marker).skip(1).collect();
    assert_eq!(schedules.len(), 11);
    for schedule in schedules {
        let body = schedule.split("\n}\n").next().unwrap();
        let name = body.lines().nth(1).unwrap();
        let rounds = body.matches("    check(").count() + body.matches("    each_round(").count();
        assert_eq!(rounds, 1, "{name}");
        assert!(!body.contains("Cluster::start("), "{name}");
    }
}

/// Runs `schedule` on a new cluster with a load, then checks the history.
fn check(name: &str, replicas: u32, schedule: impl Fn(&mut Cluster, u64)) {
    each_round(name, replicas, "in_sync", |mut cluster, round| {
        let clients = Clients::new(&cluster);
        std::thread::scope(|scope| {
            for _ in 0..WRITERS {
                scope.spawn(|| clients.write());
            }
            scope.spawn(|| clients.read());
            std::thread::sleep(Duration::from_secs(1));
            schedule(&mut cluster, round);
            clients.over.store(true, Ordering::SeqCst);
        });
        let history = clients.history.into_inner().unwrap();
        let unknown = history.iter().filter(|op| op.ended.is_none()).count();
        println!(
            "{name}, round {round}: {} operations, {unknown} unknown",
            history.len()
        );
        assert!(linearizable(&history), "{name}: {history:#?}");
        // Every replica is back, and the graph has every write.
        let members = usize::try_from(replicas).unwrap() + 1;
        until("every copy is in sync", || {
            (0..3)
                .find_map(|on| self::whole(&cluster, on, members))
                .filter(|whole| *whole)
        });
    });
}

/// Whether the graph, `seen` now, went to node `name` after `epoch`, when it
/// had another owner.
fn is_promoted(seen: &Value, name: &str, epoch: u64) -> bool {
    let now = seen["epoch"].as_str().and_then(|now| now.parse().ok());
    seen["owner"] == name && now.is_some_and(|now: u64| now > epoch)
}

#[test]
fn a_promotion_without_an_answer_is_read_from_the_graph() {
    let seen = |owner: &str, epoch: &str| json!({"owner": owner, "epoch": epoch});
    assert!(is_promoted(&seen("n2", "2"), "n2", 1));
    assert!(!is_promoted(&seen("n1", "1"), "n2", 1), "not yet");
    assert!(!is_promoted(&seen("n3", "2"), "n2", 1), "another node");
    assert!(
        is_promoted(&seen("n2", "3"), "n2", 1),
        "claimed again since"
    );
}

/// Whether node `on` owns the graph with `members` copies in sync; `None` if
/// it does not own it.
fn whole(cluster: &Cluster, on: usize, members: usize) -> Option<bool> {
    let seen = cluster.seen(on)?;
    (seen["owner"] == cluster.nodes[on].name.as_str())
        .then(|| cluster.in_sync(on).is_some_and(|set| set.len() == members))
}

// ----- Schedules -----------------------------------------------------------------------

/// The owner is killed, a replica takes its place, and the old owner returns.
#[test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
fn a_killed_owner_is_replaced_and_returns() {
    check("killed", 2, |cluster, _| {
        cluster.nodes[0].kill();
        cluster.promote(1);
        std::thread::sleep(Duration::from_secs(1));
        cluster.nodes[0].start();
        std::thread::sleep(Duration::from_secs(3));
    });
}

/// The node is killed while it creates graphs with replicas, a little later
/// each time. The same request again always ends with one graph, which has its
/// replicas and takes writes.
#[test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
fn a_creation_with_replicas_is_all_or_nothing() {
    each_round("creations", 1, "in_sync", |cluster, _| {
        create_under_kills(cluster);
    });
}

fn create_under_kills(mut cluster: Cluster) {
    const KILLS: u32 = 6;
    let body = json!({"mode": "durable", "replication": {"replicas": 1}}).to_string();
    let address = cluster.nodes[0].http;
    let mut created = BTreeSet::from([cluster.graph.clone()]);
    let (mut answered, mut halfway) = (0, 0);
    for round in 0..KILLS {
        let key = format!("creation-{round}");
        let create = || request(address, "POST", "/v1/graphs", &key, &body);
        let first = std::thread::scope(|scope| {
            let first = scope.spawn(create);
            std::thread::sleep(Duration::from_millis(u64::from(20 * round)));
            cluster.nodes[0].kill();
            first.join().unwrap()
        });
        // No entry without its replicas, whatever was written.
        let list = until("another node answers", || {
            let (status, list) = cluster.nodes[1].ask("GET", "/v1/graphs", &Value::Null)?;
            (status == 200).then_some(list)
        });
        let listed = list["graphs"].as_array().unwrap();
        for graph in listed {
            assert_eq!(graph["replication"]["replicas"], json!(1), "{graph}");
        }
        halfway += usize::from(first.is_none() && listed.len() > created.len());
        cluster.nodes[0].start();
        let graph = until("the graph is created", || {
            create().filter(|answer| answer.status == 201)
        });
        assert_eq!(graph.body["replication"]["replicas"], json!(1));
        let id = graph.body["id"].as_str().unwrap().to_owned();
        if let Some(first) = first.filter(|answer| answer.status == 201) {
            assert_eq!(first.body["id"], json!(id));
            answered += 1;
        }
        let path = format!("/v1/graphs/{id}/operations");
        let write = json!({"op": "link", "source": "1", "target": "2"});
        until("the graph takes writes", || {
            let (status, _) = cluster.nodes[0].ask("POST", &path, &write)?;
            (status == 200).then_some(())
        });
        assert!(created.insert(id), "one graph for each key");
    }
    println!("creations: of {KILLS}, {answered} answered and {halfway} halfway at the kill");
    let (_, list) = cluster.nodes[0]
        .ask("GET", "/v1/graphs", &Value::Null)
        .unwrap();
    let listed = list["graphs"].as_array().unwrap().iter();
    let listed: BTreeSet<_> = listed
        .map(|graph| graph["id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(listed, created);
}

/// The owner is paused for longer than its lease, and goes on after another
/// node has taken its place: it answers nothing as the owner.
#[test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
fn a_paused_owner_does_not_go_on_as_the_owner() {
    check("paused", 1, |cluster, _| {
        let to = usize::from(cluster.in_sync(0).unwrap().contains(&"n3".to_owned())) + 1;
        cluster.nodes[0].signal("-STOP");
        cluster.promote(to);
        cluster.nodes[0].signal("-CONT");
        std::thread::sleep(Duration::from_secs(3));
    });
}

/// The owner loses etcd but not its replicas and its clients.
#[test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
fn an_owner_without_etcd_is_replaced() {
    check("no-etcd", 2, |cluster, _| {
        cluster.nodes[0].cut_etcd(true);
        cluster.promote(1);
        std::thread::sleep(Duration::from_secs(1));
        cluster.nodes[0].cut_etcd(false);
        std::thread::sleep(Duration::from_secs(3));
    });
}

/// The owner loses its replicas but not etcd: writes stop, and go on after.
/// The late answers of the cut connections arrive too.
#[test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
fn an_owner_without_its_replicas_stops_writing() {
    check("no-replicas", 2, |cluster, _| {
        for _ in 0..2 {
            cluster.nodes[0].peers.cut(true);
            std::thread::sleep(Duration::from_secs(6));
            cluster.nodes[0].peers.cut(false);
            std::thread::sleep(Duration::from_secs(3));
        }
    });
}

/// The replicas are killed in turn while the graph is written.
#[test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
fn replicas_that_crash_come_back() {
    check("replicas", 2, |cluster, _| {
        for replica in [1, 2] {
            cluster.nodes[replica].kill();
            std::thread::sleep(Duration::from_millis(1500));
            cluster.nodes[replica].start();
            std::thread::sleep(Duration::from_millis(1500));
        }
    });
}

/// The graph is moved to a replica and back.
#[test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
fn a_planned_switchover_loses_nothing() {
    check("switchover", 1, |cluster, _| {
        let to = usize::from(cluster.in_sync(0).unwrap().contains(&"n3".to_owned())) + 1;
        let name = cluster.nodes[to].name.clone();
        cluster.hand_over(0, to);
        cluster.owned_by(to, &name);
        until("both copies are in sync", || {
            (cluster.in_sync(to)?.len() == 2).then_some(())
        });
        cluster.hand_over(to, 0);
        cluster.owned_by(0, "n1");
    });
}

/// The owner is killed at some moment of a switchover. It returns: whoever
/// owns the graph then, serves it.
#[test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
fn a_crash_during_a_switchover_loses_nothing() {
    check("switchover-crash", 2, |cluster, round| {
        cluster.hand_over(0, 1);
        std::thread::sleep(Duration::from_millis(20 + 97 * round % 1000));
        cluster.nodes[0].kill();
        std::thread::sleep(Duration::from_secs(1));
        cluster.nodes[0].start();
        std::thread::sleep(Duration::from_secs(5));
    });
}

/// A replica's disk is full: it cannot confirm, so it leaves the set and the
/// graph goes on. With room again it catches up.
#[test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
fn a_replica_with_a_full_disk_does_not_stop_the_graph() {
    check("full-replica", 2, |cluster, _| {
        cluster.nodes[1].kill();
        cluster.nodes[1].start_with_room_for(400);
        until("it leaves the set", || {
            let members = cluster.in_sync(0)?;
            (!members.contains(&"n2".to_owned())).then_some(())
        });
        assert!(cluster.nodes[1].runs(), "the replica's node goes on");
        std::thread::sleep(Duration::from_secs(2));
        cluster.nodes[1].kill();
        cluster.nodes[1].start();
        std::thread::sleep(Duration::from_secs(1));
    });
}

/// The owner's disk is full: its writes fail, and it answers none of them as
/// done. A replica takes its place.
#[test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
fn an_owner_with_a_full_disk_acknowledges_nothing_more() {
    check("full-owner", 2, |cluster, _| {
        cluster.nodes[0].kill();
        cluster.nodes[0].start_with_room_for(400);
        std::thread::sleep(Duration::from_secs(5));
        assert!(cluster.nodes[0].runs(), "the owner's node goes on");
        cluster.nodes[0].kill();
        cluster.promote(1);
        cluster.nodes[0].start();
        std::thread::sleep(Duration::from_secs(2));
    });
}

/// At level `leader`, a promotion loses exactly the acknowledged writes that
/// the replica did not have, and the old owner reports as many.
#[test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
fn at_level_leader_the_reported_loss_is_the_measured_one() {
    each_round("level-leader", 1, "leader", |cluster, _| {
        lose_writes_at_level_leader(cluster);
    });
}

fn lose_writes_at_level_leader(mut cluster: Cluster) {
    const KEPT: u32 = 10;
    const LOST: u32 = 7;
    let to = usize::from(cluster.in_sync(0).unwrap().contains(&"n3".to_owned())) + 1;
    let operations = cluster.path("/operations");
    let write = |cluster: &Cluster, key: u32| {
        let (source, target) = ((2 * key).to_string(), (2 * key + 1).to_string());
        let body = json!({"op": "link", "source": source, "target": target});
        let (status, body) = cluster.nodes[0].ask("POST", &operations, &body).unwrap();
        assert_eq!((status, &body["changed"]), (200, &json!(true)), "{body}");
    };
    (0..KEPT).for_each(|key| write(&cluster, key));
    // The replica has them: a fetch takes much less.
    std::thread::sleep(Duration::from_secs(1));
    cluster.nodes[0].peers.cut(true);
    (KEPT..KEPT + LOST).for_each(|key| write(&cluster, key));
    cluster.nodes[0].kill();

    cluster.promote_with(to, &["--accept-data-loss", "--yes"], true);
    // Not before: the answer that the link holds has the first of these
    // writes, and the replica would still take it.
    cluster.nodes[0].peers.cut(false);
    let queries: Vec<_> = (0..WRITES)
        .map(|key| {
            let (source, target) = ((2 * key).to_string(), (2 * key + 1).to_string());
            json!({"op": "connected", "source": source, "target": target})
        })
        .collect();
    let batch = cluster.path("/batch");
    let body = json!({ "operations": queries });
    cluster.nodes[0].start();
    let body = until("the new owner serves the graph", || {
        let (status, body) = cluster.nodes[to].ask("POST", &batch, &body)?;
        (status == 200).then_some(body)
    });
    let results = body["results"].as_array().unwrap().iter();
    let there: Vec<_> = results.map(|result| result["connected"] == true).collect();
    let expected: Vec<_> = (0..WRITES).map(|key| key < KEPT).collect();
    assert_eq!(there, expected);

    let series = "knotrel_cluster_lost_acknowledged_writes_total ";
    let reported = until("the old owner reports the loss", || {
        let metrics = request(cluster.nodes[0].http, "GET", "/metrics", "", "")?.text;
        let value = metrics.lines().find_map(|line| line.strip_prefix(series))?;
        value.parse().ok().filter(|lost: &u32| *lost > 0)
    });
    assert_eq!(reported, LOST);
}
