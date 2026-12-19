//! The operator commands of control-plane layout 2 (#409 W4): the layout
//! upgrade of [ADR 0037](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0037-per-node-write-isolation.md)
//! decision 9 and the node operations of the W2 operator library, behind
//! one text interface that `knotrel-server cluster ...` runs.
//!
//! The commands connect as etcd's root user. Every setting comes from the
//! environment, and the root password only from a file, so no secret
//! appears on a command line:
//!
//! | Variable | Meaning |
//! |---|---|
//! | `KNOTREL_CLUSTER_ETCD_ENDPOINTS` | etcd client URLs, comma-separated |
//! | `KNOTREL_CLUSTER_ETCD_CA_FILE` | CA of etcd's server certificates |
//! | `KNOTREL_CLUSTER_ETCD_CERT_FILE`, `KNOTREL_CLUSTER_ETCD_KEY_FILE` | the operator's client certificate and key (no common name) |
//! | `KNOTREL_OPERATOR_ETCD_USER` | the etcd user, default `root` |
//! | `KNOTREL_OPERATOR_ETCD_PASSWORD_FILE` | the file holding its password (required) |
//! | `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` | etcd's `--max-txn-ops`, default 128; probed on every member before a write |
//!
//! Snapshot and restore stay commands the operator runs with etcd's own
//! tools (`etcdctl snapshot save`, `etcdutl snapshot restore`): this tool
//! prints the digest the restored backup must give (`upgrade-layout
//! status` on the restored member prints it) and refuses to rewrite or
//! finalize unless the operator passes that digest back.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::auth::EtcdAuth;
use crate::error::ControlPlaneError;
use crate::etcd::{EtcdConfig, EtcdControlPlane};
use crate::ids::{ClusterNodeId, GraphId};
use crate::layout2::values::kid_of;
use crate::plane::ControlPlaneResult;

use super::Store;
use super::exclusion::{EXCLUSION_DRIFT_PPM, EXCLUSION_LEASE_TTL, EXCLUSION_WAIT};
use super::operator::Operator;
use super::probe;
use super::upgrade::{Fresh, NodeKey, Upgrade};

/// The clock-drift bound ρ of [`EXCLUSION_DRIFT_PPM`] as a fraction.
fn drift() -> f64 {
    f64::from(EXCLUSION_DRIFT_PPM) / 1_000_000.0
}

/// The usage text `help` prints and a usage error ends with.
const USAGE: &str = "\
usage: knotrel-server cluster <command>

commands (connect as etcd's root user; see the environment below):
  init
      sets up layout 2 on a new cluster: refuses unless etcd authentication
      is on and the prefix holds no key (or layout 2 already); nodes then
      run with KNOTREL_CLUSTER_ETCD_AUTH=password
  upgrade-layout status
      where the cluster stands; writes nothing. Prints the layout version,
      the state of an upgrade under way and the backup digest
  upgrade-layout prepare --node <id>=<public key hex> ...
      ADR 0037 decision 9, steps 1 to 3: refuses while a node runs,
      freezes layout 1, checks its integrity and prints the manifest
      digest and the digest the verified backup must give
  upgrade-layout run --node <id>=<public key hex> ... --backup-digest <hex>
      steps 4 to 8: rewrites, verifies, switches, waits TTL x (1 + rho)
      and grants the per-node roles; run it again after any interruption
  upgrade-layout abort
      undoes a prepared or interrupted upgrade before its switch
  upgrade-layout finalize --backup-digest <hex>
      deletes the layout-1 keys and role (after a new verified backup)
  upgrade-layout rollback
      returns a switched cluster to layout 1 before finalize
  provision <id> --password-file <path> [--public-key <hex>]
      adds node <id>: its etcd user, its role and its place in the list
  exclude <id>
      revokes the node's write role and leases and waits TTL x (1 + rho)
  assign-adoption <graph> <id>
      lets node <id> adopt a lost owner's graph: excludes the owner, waits
      TTL x (1 + rho), then writes the adoption record naming <id>; node
      <id> then adopts the graph
  generate-key <path>
      writes a new Ed25519 signing key (PKCS #8, DER) to a new file <path>
      and prints its public key and key id

environment:
  KNOTREL_CLUSTER_ETCD_ENDPOINTS, KNOTREL_CLUSTER_ETCD_CA_FILE,
  KNOTREL_CLUSTER_ETCD_CERT_FILE, KNOTREL_CLUSTER_ETCD_KEY_FILE,
  KNOTREL_OPERATOR_ETCD_USER (default root),
  KNOTREL_OPERATOR_ETCD_PASSWORD_FILE (required),
  KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS (default 128)
";

/// Runs one operator command of control-plane layout 2 and writes its
/// result to `out`, one `name: value` line each.
///
/// `args` are the words after `knotrel-server cluster`, for example
/// `["upgrade-layout", "status"]`; `help` lists the commands. `env` reads
/// a setting:
///
/// | Variable | Meaning |
/// |---|---|
/// | `KNOTREL_CLUSTER_ETCD_ENDPOINTS` | etcd client URLs, comma-separated |
/// | `KNOTREL_CLUSTER_ETCD_CA_FILE` | CA of etcd's server certificates |
/// | `KNOTREL_CLUSTER_ETCD_CERT_FILE`, `KNOTREL_CLUSTER_ETCD_KEY_FILE` | the operator's client certificate and key (no common name) |
/// | `KNOTREL_OPERATOR_ETCD_USER` | the etcd user, default `root` |
/// | `KNOTREL_OPERATOR_ETCD_PASSWORD_FILE` | the file holding its password (required) |
/// | `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` | etcd's `--max-txn-ops`, default 128; probed on every member before a write |
///
/// The commands connect to etcd as its root user and are meant for the
/// operator, never for a node; no secret is read from `args`. The upgrade
/// commands are safe to interrupt and run again. Snapshot and restore stay
/// commands the operator runs with etcd's own tools; the tool prints the
/// digest the restored backup must give and checks it.
///
/// This is the experimental operator interface of #409 W4; its words and
/// output may change before layout 2 is declared stable.
///
/// ```
/// let mut out = Vec::new();
/// let env = |_: &str| None;
/// let done = futures_lite_block_on(knotrel_cluster::run_operator_command(
///     &["help".to_owned()],
///     &env,
///     &mut out,
/// ));
/// assert!(done.is_ok());
/// assert!(String::from_utf8(out).unwrap().contains("upgrade-layout"));
/// # fn futures_lite_block_on<F: std::future::Future>(future: F) -> F::Output {
/// #     tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(future)
/// # }
/// ```
///
/// # Errors
///
/// - [`ControlPlaneError::Invalid`] for an unknown command or argument (the
///   message ends with the usage), a missing setting, a refusal of the
///   tool (a node still running, a wrong digest, a mixed or unknown
///   layout, another operation under way) or of etcd;
/// - [`ControlPlaneError::Unavailable`] or
///   [`ControlPlaneError::OutcomeUnknown`] when etcd cannot be reached or
///   an answer is lost too often: run the command again.
pub async fn run_operator_command(
    args: &[String],
    env: &(dyn Fn(&str) -> Option<String> + Sync),
    out: &mut (dyn Write + Send),
) -> Result<(), ControlPlaneError> {
    let words: Vec<&str> = args.iter().map(String::as_str).collect();
    let text = match words.as_slice() {
        [] | ["help" | "--help" | "-h"] => USAGE.to_owned(),
        ["generate-key", path] => generate_key(Path::new(path))?,
        ["init"] => init(env).await?,
        ["upgrade-layout", "status"] => status(&Connection::from_env(env)?.upgrade()?).await?,
        ["upgrade-layout", step, rest @ ..] => upgrade_layout(env, step, rest).await?,
        ["provision", node, rest @ ..] => provision(env, node, rest).await?,
        ["exclude", node] => exclude(env, node).await?,
        ["assign-adoption", graph, node] => assign_adoption(env, graph, node).await?,
        _ => return Err(usage(&format!("unknown command: {}", words.join(" ")))),
    };
    out.write_all(text.as_bytes())
        .and_then(|()| out.flush())
        .map_err(|error| ControlPlaneError::Invalid(format!("cannot write the output: {error}")))
}

fn usage(problem: &str) -> ControlPlaneError {
    ControlPlaneError::Invalid(format!("{problem}\n\n{USAGE}"))
}

/// The settings of one command, from the environment.
struct Connection {
    config: EtcdConfig,
    auth: EtcdAuth,
    max_txn_ops: usize,
}

impl Connection {
    fn from_env(env: &(dyn Fn(&str) -> Option<String> + Sync)) -> ControlPlaneResult<Self> {
        let required = |name: &str| {
            env(name)
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| ControlPlaneError::Invalid(format!("{name} is not set")))
        };
        let endpoints: Vec<String> = required("KNOTREL_CLUSTER_ETCD_ENDPOINTS")?
            .split(',')
            .map(str::trim)
            .filter(|endpoint| !endpoint.is_empty())
            .map(str::to_owned)
            .collect();
        let config = EtcdConfig::new(
            endpoints,
            PathBuf::from(required("KNOTREL_CLUSTER_ETCD_CA_FILE")?),
            PathBuf::from(required("KNOTREL_CLUSTER_ETCD_CERT_FILE")?),
            PathBuf::from(required("KNOTREL_CLUSTER_ETCD_KEY_FILE")?),
        );
        let user = env("KNOTREL_OPERATOR_ETCD_USER")
            .filter(|user| !user.trim().is_empty())
            .unwrap_or_else(|| "root".to_owned());
        let password_file = required("KNOTREL_OPERATOR_ETCD_PASSWORD_FILE")?;
        let max_txn_ops = match env("KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS") {
            None => 128,
            Some(text) => text
                .trim()
                .parse::<usize>()
                .ok()
                .filter(|ops| *ops > 0)
                .ok_or_else(|| {
                    ControlPlaneError::Invalid(format!(
                        "KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS must be a positive integer, not {text:?}"
                    ))
                })?,
        };
        Ok(Self {
            config,
            auth: EtcdAuth::password(user, password_file),
            max_txn_ops,
        })
    }

    fn store(&self) -> ControlPlaneResult<Store> {
        Ok(Store {
            etcd: EtcdControlPlane::connect_with_auth(self.config.clone(), self.auth.clone())?,
            max_txn_ops: self.max_txn_ops,
        })
    }

    fn upgrade(&self) -> ControlPlaneResult<Upgrade> {
        Ok(Upgrade::new(self.store()?, EXCLUSION_LEASE_TTL, drift()))
    }

    /// Checks that every member accepts transactions of `max_txn_ops`
    /// operations, before a command that writes relies on it.
    async fn probed(&self) -> ControlPlaneResult<&Self> {
        probe::probe_members(&self.config, &self.auth, self.max_txn_ops).await?;
        Ok(self)
    }
}

/// `--flag value` pairs; a flag may repeat.
fn flags<'a>(rest: &[&'a str]) -> ControlPlaneResult<BTreeMap<&'a str, Vec<&'a str>>> {
    let mut found: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut words = rest.iter();
    while let Some(word) = words.next() {
        if !word.starts_with("--") {
            return Err(usage(&format!("unexpected argument: {word}")));
        }
        let value = words
            .next()
            .ok_or_else(|| usage(&format!("{word} needs a value")))?;
        found.entry(word).or_default().push(value);
    }
    Ok(found)
}

/// Checks that `found` has only flags of `allowed`.
fn only(found: &BTreeMap<&str, Vec<&str>>, allowed: &[&str]) -> ControlPlaneResult<()> {
    match found.keys().find(|flag| !allowed.contains(flag)) {
        Some(flag) => Err(usage(&format!("unknown option: {flag}"))),
        None => Ok(()),
    }
}

/// The single value of `flag`, when it is given once.
fn single<'a>(
    found: &BTreeMap<&str, Vec<&'a str>>,
    flag: &str,
) -> ControlPlaneResult<Option<&'a str>> {
    match found.get(flag).map(Vec::as_slice) {
        None => Ok(None),
        Some([value]) => Ok(Some(value)),
        Some(_) => Err(usage(&format!("{flag} is given more than once"))),
    }
}

fn required_flag<'a>(
    found: &BTreeMap<&str, Vec<&'a str>>,
    flag: &str,
) -> ControlPlaneResult<&'a str> {
    single(found, flag)?.ok_or_else(|| usage(&format!("{flag} is required")))
}

fn node_id(text: &str) -> ControlPlaneResult<ClusterNodeId> {
    ClusterNodeId::new(text)
}

/// Decodes lowercase or uppercase hexadecimal.
fn hex_decode(text: &str) -> ControlPlaneResult<Vec<u8>> {
    let text = text.trim();
    if !text.len().is_multiple_of(2) || text.is_empty() {
        return Err(ControlPlaneError::Invalid(format!(
            "{text:?} is not an even number of hexadecimal digits"
        )));
    }
    // ASCII only, so every two-byte slice below is on a character boundary.
    if !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(ControlPlaneError::Invalid(format!(
            "{text:?} is not hexadecimal"
        )));
    }
    (0..text.len())
        .step_by(2)
        .map(|at| {
            u8::from_str_radix(&text[at..at + 2], 16)
                .map_err(|_| ControlPlaneError::Invalid(format!("{text:?} is not hexadecimal")))
        })
        .collect()
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut text, byte| {
            let _ = write!(text, "{byte:02x}");
            text
        })
}

/// An Ed25519 public key: 32 bytes.
fn public_key(text: &str) -> ControlPlaneResult<Vec<u8>> {
    let key = hex_decode(text)?;
    if key.len() != 32 {
        return Err(ControlPlaneError::Invalid(format!(
            "an Ed25519 public key has 32 bytes (64 hexadecimal digits), not {}",
            key.len()
        )));
    }
    Ok(key)
}

/// `--node <id>=<public key hex>`, every one.
fn node_keys(found: &BTreeMap<&str, Vec<&str>>) -> ControlPlaneResult<Vec<NodeKey>> {
    let given = found.get("--node").map(Vec::as_slice).unwrap_or_default();
    if given.is_empty() {
        return Err(usage(
            "--node <id>=<public key hex> is required for every node",
        ));
    }
    given
        .iter()
        .map(|pair| {
            let (node, key) = pair
                .split_once('=')
                .ok_or_else(|| usage(&format!("--node {pair}: expected <id>=<public key hex>")))?;
            Ok(NodeKey {
                node: node_id(node)?,
                public_key: public_key(key)?,
            })
        })
        .collect()
}

/// A digest as the tool prints it: 64 lowercase hexadecimal digits.
fn digest(text: &str) -> ControlPlaneResult<&str> {
    if text.len() == 64
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        Ok(text)
    } else {
        Err(ControlPlaneError::Invalid(format!(
            "{text:?} is not a digest (64 lowercase hexadecimal digits)"
        )))
    }
}

async fn status(tool: &Upgrade) -> ControlPlaneResult<String> {
    let status = tool.status().await?;
    let mut text = String::new();
    let _ = writeln!(text, "revision: {}", status.revision);
    match &status.version {
        Ok(version) => {
            let _ = writeln!(text, "layout: {version}");
        }
        Err(why) => {
            let _ = writeln!(text, "layout: unknown ({why})");
        }
    }
    if let Some(id) = status.layout_id {
        let _ = writeln!(text, "layout_id: {id}");
    }
    match &status.state {
        Some(state) => {
            let nodes: Vec<&str> = state.nodes.iter().map(ClusterNodeId::as_str).collect();
            let _ = writeln!(text, "operation: {}", state.stage.name());
            let _ = writeln!(text, "operation_layout_id: {}", state.layout_id);
            let _ = writeln!(text, "operation_nodes: {}", nodes.join(","));
        }
        None => {
            let _ = writeln!(text, "operation: none");
        }
    }
    let _ = writeln!(text, "layout1_graphs: {}", status.layout1_graphs);
    let _ = writeln!(text, "layout2_keys: {}", status.layout2_keys);
    let _ = writeln!(text, "leased_keys: {}", status.leased);
    let _ = writeln!(text, "backup_digest: {}", status.layout1_digest);
    Ok(text)
}

async fn upgrade_layout(
    env: &(dyn Fn(&str) -> Option<String> + Sync),
    step: &str,
    rest: &[&str],
) -> ControlPlaneResult<String> {
    let found = flags(rest)?;
    let mut text = String::new();
    match step {
        "prepare" => {
            only(&found, &["--node"])?;
            let nodes = node_keys(&found)?;
            let connection = Connection::from_env(env)?;
            let prepared = connection
                .probed()
                .await?
                .upgrade()?
                .prepare(&nodes)
                .await?;
            let _ = writeln!(text, "stage: frozen");
            let _ = writeln!(text, "graphs: {}", prepared.graphs);
            let _ = writeln!(text, "layout_id: {}", prepared.layout_id);
            let _ = writeln!(text, "manifest_digest: {}", prepared.manifest_digest);
            let _ = writeln!(text, "backup_digest: {}", prepared.backup_digest);
            let _ = writeln!(
                text,
                "next: take a snapshot (etcdctl snapshot save), restore it into a throwaway \
                 member (etcdutl snapshot restore), check that `upgrade-layout status` there \
                 prints this backup_digest, then run `upgrade-layout run` with it"
            );
        }
        "run" => {
            only(&found, &["--node", "--backup-digest"])?;
            let nodes = node_keys(&found)?;
            let backup = digest(required_flag(&found, "--backup-digest")?)?;
            let connection = Connection::from_env(env)?;
            let upgraded = connection
                .probed()
                .await?
                .upgrade()?
                .upgrade(&nodes, backup)
                .await?;
            let _ = writeln!(text, "stage: live");
            let _ = writeln!(text, "graphs: {}", upgraded.graphs);
            let _ = writeln!(text, "keys_written: {}", upgraded.written);
            let _ = writeln!(text, "layout_id: {}", upgraded.layout_id);
            if !upgraded.manifest_digest.is_empty() {
                let _ = writeln!(text, "manifest_digest: {}", upgraded.manifest_digest);
            }
            let _ = writeln!(text, "already_upgraded: {}", upgraded.already);
        }
        "abort" => {
            only(&found, &[])?;
            let connection = Connection::from_env(env)?;
            connection.probed().await?.upgrade()?.abort().await?;
            let _ = writeln!(text, "aborted: layout 1 is in force and writable again");
        }
        "finalize" => {
            only(&found, &["--backup-digest"])?;
            let backup = digest(required_flag(&found, "--backup-digest")?)?;
            let connection = Connection::from_env(env)?;
            connection
                .probed()
                .await?
                .upgrade()?
                .finalize(backup)
                .await?;
            let _ = writeln!(text, "finalized: the layout-1 keys and role are deleted");
        }
        "rollback" => {
            only(&found, &[])?;
            let connection = Connection::from_env(env)?;
            let rolled = connection.probed().await?.upgrade()?.rollback().await?;
            let dropped: Vec<&str> = rolled.dropped.iter().map(|g| g.as_str()).collect();
            let _ = writeln!(text, "layout: 1");
            let _ = writeln!(text, "graphs: {}", rolled.graphs);
            let _ = writeln!(text, "manifest_digest: {}", rolled.manifest_digest);
            let _ = writeln!(text, "dropped: {}", dropped.join(","));
        }
        other => return Err(usage(&format!("unknown upgrade-layout step: {other}"))),
    }
    Ok(text)
}

async fn init(env: &(dyn Fn(&str) -> Option<String> + Sync)) -> ControlPlaneResult<String> {
    let connection = Connection::from_env(env)?;
    let fresh = connection.probed().await?.upgrade()?.check_fresh().await?;
    let (layout_id, already) = match fresh {
        Fresh::Empty(id) => (id, false),
        Fresh::Layout2(id) => (id, true),
    };
    Operator::new(connection.store()?).set_up(layout_id).await?;
    let mut text = String::new();
    let _ = writeln!(text, "layout: 2");
    let _ = writeln!(text, "layout_id: {layout_id}");
    let _ = writeln!(text, "already_set_up: {already}");
    let _ = writeln!(
        text,
        "next: `cluster provision` each node, then start the nodes with \
         KNOTREL_CLUSTER_ETCD_AUTH=password"
    );
    Ok(text)
}

async fn provision(
    env: &(dyn Fn(&str) -> Option<String> + Sync),
    node: &str,
    rest: &[&str],
) -> ControlPlaneResult<String> {
    let found = flags(rest)?;
    only(&found, &["--password-file", "--public-key"])?;
    let node = node_id(node)?;
    let password_file = required_flag(&found, "--password-file")?;
    let password = read_password(Path::new(password_file))?;
    let key = single(&found, "--public-key")?
        .map(public_key)
        .transpose()?;
    let connection = Connection::from_env(env)?;
    let operator = Operator::new(connection.probed().await?.store()?);
    let (provisioned, attempts) = rerun("provision", || {
        operator.provision(&node, &password, key.as_deref())
    })
    .await?;
    let mut text = String::new();
    let _ = writeln!(text, "node: {node}");
    let _ = writeln!(text, "attempts: {attempts}");
    let _ = writeln!(text, "members: {}", provisioned.members);
    let _ = writeln!(text, "limit: {}", provisioned.limit);
    if let Some(key) = &key {
        let _ = writeln!(text, "kid: {}", kid_of(key).0);
    }
    if provisioned.warn {
        let _ = writeln!(
            text,
            "warning: {} of the {} nodes that --max-txn-ops={} allows",
            provisioned.members, provisioned.limit, connection.max_txn_ops
        );
    }
    Ok(text)
}

/// The password in `path`: its text without a final line break, not empty.
fn read_password(path: &Path) -> ControlPlaneResult<String> {
    let text = std::fs::read_to_string(path).map_err(|error| {
        ControlPlaneError::Invalid(format!("cannot read {}: {error}", path.display()))
    })?;
    let password = text.trim_end_matches(['\r', '\n']);
    if password.is_empty() {
        return Err(ControlPlaneError::Invalid(format!(
            "{} is empty",
            path.display()
        )));
    }
    Ok(password.to_owned())
}

async fn exclude(
    env: &(dyn Fn(&str) -> Option<String> + Sync),
    node: &str,
) -> ControlPlaneResult<String> {
    let node = node_id(node)?;
    let connection = Connection::from_env(env)?;
    let operator = Operator::new(connection.store()?);
    let mut text = String::new();
    let _ = writeln!(text, "node: {node}");
    text.push_str(&excluded(&operator, &node).await?);
    Ok(text)
}

/// Excludes `node` (gate section 9.1): revokes its write role, then its
/// leases, each known applied, and returns only [`EXCLUSION_WAIT`] later,
/// when the node has stopped serving whatever its clock did. Returns the
/// lines that report it.
async fn excluded(operator: &Operator, node: &ClusterNodeId) -> ControlPlaneResult<String> {
    let (exclusion, attempts) = rerun("exclude", || {
        operator.exclude(node, EXCLUSION_LEASE_TTL, drift())
    })
    .await?;
    let leases: Vec<String> = exclusion
        .leases
        .iter()
        .map(|lease| lease.get().to_string())
        .collect();
    // Step (c): both revocations are known applied once `exclude`
    // returned; the exclusion is complete EXCLUSION_WAIT later.
    tokio::time::sleep(EXCLUSION_WAIT).await;
    let leases = if leases.is_empty() {
        "none".to_owned()
    } else {
        leases.join(",")
    };
    let mut text = String::new();
    let _ = writeln!(text, "exclusion_attempts: {attempts}");
    let _ = writeln!(text, "leases_revoked: {leases}");
    let _ = writeln!(text, "excluded: complete");
    Ok(text)
}

/// `assign-adoption <graph> <node>`: the operator's half of adopting a
/// lost owner's graph on layout 2 (ADR 0047 decisions 1 and 2, gate
/// section 9.1). The order is the model's: the graph's owner is excluded
/// and [`EXCLUSION_WAIT`] has passed after both revocations applied
/// before the adoption record naming the candidate is written. The
/// candidate then adopts (the server's adoption route on that node).
async fn assign_adoption(
    env: &(dyn Fn(&str) -> Option<String> + Sync),
    graph: &str,
    candidate: &str,
) -> ControlPlaneResult<String> {
    let g = GraphId::new(graph)?;
    let candidate = node_id(candidate)?;
    let connection = Connection::from_env(env)?;
    let operator = Operator::new(connection.probed().await?.store()?);
    let owner = operator.catalog_owner(&g).await?;
    if owner == candidate {
        return Err(ControlPlaneError::Invalid(format!(
            "node {candidate} owns graph {g} already: an adoption names another node"
        )));
    }
    let mut text = String::new();
    let _ = writeln!(text, "graph: {g}");
    let _ = writeln!(text, "lost_owner: {owner}");
    text.push_str(&excluded(&operator, &owner).await?);
    let (epoch, attempts) = rerun("assign-adoption", || {
        operator.assign_adoption(&g, &candidate)
    })
    .await?;
    let _ = writeln!(text, "candidate: {candidate}");
    let _ = writeln!(text, "record_epoch: {}", epoch.get());
    let _ = writeln!(text, "record_attempts: {attempts}");
    let _ = writeln!(
        text,
        "next: node {candidate} adopts the graph; {owner} stays excluded (its write role \
         revoked) until the adoption is done"
    );
    Ok(text)
}

/// How many times an idempotent command step is run before its
/// undecided outcome is reported.
const RERUNS: usize = 5;

/// Runs an idempotent step until it is decided: an unavailable etcd or an
/// unknown outcome (a lost answer; etcd's "revision of auth store is old"
/// under concurrent role changes) runs it again, at most [`RERUNS`] times,
/// with a growing pause. Returns the value and the report of its runs:
/// their count, and why the earlier ones were not decided. An error still
/// undecided after the last run says the operator may run the same command
/// again.
async fn rerun<T, F>(step: &str, mut run: impl FnMut() -> F) -> ControlPlaneResult<(T, String)>
where
    F: Future<Output = ControlPlaneResult<T>>,
{
    let mut undecided: Vec<String> = Vec::new();
    loop {
        match run().await {
            Ok(value) => {
                let report = if undecided.is_empty() {
                    "1".to_owned()
                } else {
                    format!(
                        "{} (not decided before: {})",
                        undecided.len() + 1,
                        undecided.join("; ")
                    )
                };
                return Ok((value, report));
            }
            Err(ControlPlaneError::Unavailable(why) | ControlPlaneError::OutcomeUnknown(why)) => {
                undecided.push(why);
                if undecided.len() == RERUNS {
                    return Err(ControlPlaneError::Unavailable(format!(
                        "{step} was not decided after {RERUNS} attempts ({}); it is \
                         idempotent: run the same command again",
                        undecided.join("; ")
                    )));
                }
                let pause = 200 * u64::try_from(undecided.len()).unwrap_or(1);
                tokio::time::sleep(std::time::Duration::from_millis(pause)).await;
            }
            Err(error) => return Err(error),
        }
    }
}

/// Writes a new Ed25519 key pair (PKCS #8 v2, DER) to the new file `path`,
/// readable by its owner only on Unix, and returns its public key and key
/// id. Refuses an existing file.
fn generate_key(path: &Path) -> ControlPlaneResult<String> {
    use ring::signature::{Ed25519KeyPair, KeyPair};
    let rng = ring::rand::SystemRandom::new();
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).map_err(|_| {
        ControlPlaneError::Unavailable("the system random source failed".to_owned())
    })?;
    let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref())
        .map_err(|_| ControlPlaneError::Invalid("the new key does not parse".to_owned()))?;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path).map_err(|error| {
        ControlPlaneError::Invalid(format!("cannot create {}: {error}", path.display()))
    })?;
    file.write_all(pkcs8.as_ref())
        .and_then(|()| file.sync_all())
        .map_err(|error| {
            ControlPlaneError::Invalid(format!("cannot write {}: {error}", path.display()))
        })?;
    let public = pair.public_key().as_ref();
    let mut text = String::new();
    let _ = writeln!(text, "private_key_file: {}", path.display());
    let _ = writeln!(text, "public_key: {}", hex_encode(public));
    let _ = writeln!(text, "kid: {}", kid_of(public).0);
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(
        args: &[&str],
        env: &(dyn Fn(&str) -> Option<String> + Sync),
    ) -> Result<String, ControlPlaneError> {
        let args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
        let mut out = Vec::new();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(run_operator_command(&args, env, &mut out))?;
        Ok(String::from_utf8(out).unwrap())
    }

    fn message(result: Result<String, ControlPlaneError>) -> String {
        match result {
            Err(ControlPlaneError::Invalid(message)) => message,
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    #[test]
    fn help_and_usage_errors() {
        let none = |_: &str| None;
        assert!(
            run(&["help"], &none)
                .unwrap()
                .contains("upgrade-layout run")
        );
        assert!(run(&[], &none).unwrap().contains("generate-key"));
        for (args, expected) in [
            (&["frobnicate"][..], "unknown command"),
            (&["upgrade-layout", "jump"], "unknown upgrade-layout step"),
            (&["upgrade-layout", "run", "--node"], "--node needs a value"),
            (&["upgrade-layout", "run", "stray"], "unexpected argument"),
            (
                &["upgrade-layout", "abort", "--force", "yes"],
                "unknown option",
            ),
            (
                &["upgrade-layout", "prepare"],
                "--node <id>=<public key hex> is required",
            ),
            (
                &["upgrade-layout", "prepare", "--node", "n1"],
                "expected <id>=<public key hex>",
            ),
            (&["provision", "n1"], "--password-file is required"),
            (&["assign-adoption", "g"], "unknown command"),
        ] {
            let text = message(run(args, &none));
            assert!(text.contains(expected), "{args:?}: {text}");
            assert!(text.ends_with(USAGE), "{args:?}");
        }
    }

    #[test]
    fn arguments_are_checked_before_any_connection() {
        let none = |_: &str| None;
        let key = "ab".repeat(32);
        let short = message(run(
            &["upgrade-layout", "prepare", "--node", "n1=abcd"],
            &none,
        ));
        assert!(short.contains("32 bytes"), "{short}");
        let run_args = ["upgrade-layout", "run", "--node", &format!("n1={key}")];
        assert!(message(run(&run_args, &none)).contains("--backup-digest is required"));
        let bad = message(run(
            &["upgrade-layout", "finalize", "--backup-digest", "ABC"],
            &none,
        ));
        assert!(bad.contains("not a digest"), "{bad}");
        // Then the environment: nothing connects without it.
        let missing = message(run(&["upgrade-layout", "status"], &none));
        assert!(
            missing.contains("KNOTREL_CLUSTER_ETCD_ENDPOINTS is not set"),
            "{missing}"
        );
        let partial =
            |name: &str| (name != "KNOTREL_OPERATOR_ETCD_PASSWORD_FILE").then(|| "x".to_owned());
        let missing = message(run(&["upgrade-layout", "status"], &partial));
        assert!(
            missing.contains("KNOTREL_OPERATOR_ETCD_PASSWORD_FILE"),
            "{missing}"
        );
        let ops = |name: &str| {
            Some(
                if name == "KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS" {
                    "0"
                } else {
                    "x"
                }
                .to_owned(),
            )
        };
        assert!(message(run(&["upgrade-layout", "status"], &ops)).contains("positive integer"));
    }

    #[test]
    fn an_undecided_step_runs_again_and_says_so() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let runs = std::sync::atomic::AtomicUsize::new(0);
        let (value, report) = runtime
            .block_on(rerun("provision", || async {
                match runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                    0 => Err(ControlPlaneError::Unavailable(
                        "etcdserver: revision of auth store is old".to_owned(),
                    )),
                    1 => Err(ControlPlaneError::OutcomeUnknown("lost".to_owned())),
                    _ => Ok(7),
                }
            }))
            .unwrap();
        assert_eq!(value, 7);
        assert_eq!(
            report,
            "3 (not decided before: etcdserver: revision of auth store is old; lost)"
        );
        // Still undecided after the last run: the operator reruns it.
        let undecided = runtime.block_on(rerun("provision", || async {
            Err::<(), _>(ControlPlaneError::Unavailable("not decided".to_owned()))
        }));
        assert!(
            matches!(&undecided, Err(ControlPlaneError::Unavailable(m))
                if m.contains("after 5 attempts") && m.contains("run the same command again")),
            "{undecided:?}"
        );
        // A refusal is final at once.
        runs.store(0, std::sync::atomic::Ordering::SeqCst);
        let refused = runtime.block_on(rerun("provision", || async {
            runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err::<(), _>(ControlPlaneError::Invalid("too many nodes".to_owned()))
        }));
        assert!(matches!(refused, Err(ControlPlaneError::Invalid(_))));
        assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn hex_round_trips() {
        let bytes: Vec<u8> = (0..=255).collect();
        assert_eq!(hex_decode(&hex_encode(&bytes)).unwrap(), bytes);
        assert_eq!(hex_decode("ABcd").unwrap(), vec![0xab, 0xcd]);
        assert!(hex_decode("abc").is_err());
        assert!(hex_decode("zz").is_err());
        assert!(hex_decode("é1").is_err());
        assert!(hex_decode("").is_err());
    }

    #[test]
    fn a_generated_key_signs_and_an_existing_file_is_kept() {
        let dir = std::env::temp_dir().join(format!(
            "knotrel-generate-key-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("n1.pk8");
        let none = |_: &str| None;
        let text = run(&["generate-key", path.to_str().unwrap()], &none).unwrap();
        let public = text
            .lines()
            .find_map(|line| line.strip_prefix("public_key: "))
            .unwrap();
        let pkcs8 = std::fs::read(&path).unwrap();
        let signer = crate::layout2::values::Signer::ed25519_from_pkcs8(
            &ClusterNodeId::new("n1").unwrap(),
            &pkcs8,
        )
        .unwrap();
        assert_eq!(hex_encode(&signer.public_key().unwrap()), public);
        assert!(text.contains(&format!("kid: {}", kid_of(&hex_decode(public).unwrap()).0)));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let again = message(run(&["generate-key", path.to_str().unwrap()], &none));
        assert!(again.contains("cannot create"), "{again}");
        assert_eq!(std::fs::read(&path).unwrap(), pkcs8);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_password_file_loses_only_its_final_line_break() {
        let path = std::env::temp_dir().join(format!("knotrel-password-{}", std::process::id()));
        std::fs::write(&path, "s3cret\n").unwrap();
        assert_eq!(read_password(&path).unwrap(), "s3cret");
        std::fs::write(&path, "\n").unwrap();
        assert!(read_password(&path).is_err());
        std::fs::remove_file(&path).unwrap();
    }
}
