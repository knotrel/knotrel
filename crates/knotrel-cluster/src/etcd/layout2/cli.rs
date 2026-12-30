//! The operator commands of control-plane layout 2 (#409 W4): the layout
//! upgrade of [ADR 0037](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0037-per-node-write-isolation.md)
//! decision 9 and the node operations of the W2 operator library, behind
//! one text interface that `knotrel-server cluster ...` runs. The
//! operator's guide is `docs/cluster-operations.md`.
//!
//! Conventions every command keeps:
//!
//! - **Separate credentials.** The commands connect as the operator's etcd
//!   user (root by default) with the operator's own client certificate and
//!   password file, `KNOTREL_OPERATOR_ETCD_*`. They never fall back to a
//!   node's (`KNOTREL_CLUSTER_ETCD_CERT_FILE`, `_KEY_FILE`,
//!   `_PASSWORD_FILE`): with only those set, or naming the same files, or as
//!   a provisioned node's etcd user, a command refuses. Only the endpoints
//!   and the CA, which are no credentials, are shared with the nodes.
//! - **No secret on the command line, in the output or in an error.**
//!   Passwords and keys come from files; messages name a file, never its
//!   content, and repeat no free-form argument. No log is written.
//! - **Explicit changes.** A command that revokes access, rewrites or
//!   deletes keys (`exclude`, `assign-adoption`, `assign-promotion`, `retire-key`,
//!   `revoke-key`, every `upgrade-layout` step but `status`) needs
//!   `--yes`; `--dry-run` instead makes every check the command makes,
//!   prints what it would do and writes nothing. `init` and `provision`
//!   only add and accept `--dry-run`; `generate-key` never replaces a
//!   file; `list-keys` and `upgrade-layout status` only read.
//! - **One output shape.** `name: value` lines on standard output; a dry
//!   run starts with `dry_run: true`; `next:` says what to do next.
//! - **Exit statuses** ([`OperatorErrorKind`]): 0 done, 1 refused, 2 wrong
//!   command line, 3 not decided (run the same command again: every
//!   command is idempotent).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Write as _};
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::auth::EtcdAuth;
use crate::error::ControlPlaneError;
use crate::etcd::{EtcdConfig, EtcdControlPlane};
use crate::ids::{ClusterNodeId, GraphId};
use crate::layout2::values::{KeyState, Kid, kid_of};
use crate::plane::ControlPlaneResult;
use crate::rebuild::{self, Decisions, NodeInventory};

use super::Store;
use super::exclusion::{EXCLUSION_DRIFT_PPM, EXCLUSION_LEASE_TTL, EXCLUSION_WAIT};
use super::operator::{Operator, node_role, pairs};
use super::probe;
use super::upgrade::rebuild::catalog_digest;
use super::upgrade::{Fresh, NodeKey, PlanStep, Upgrade};

/// The clock-drift bound ρ of [`EXCLUSION_DRIFT_PPM`] as a fraction.
fn drift() -> f64 {
    f64::from(EXCLUSION_DRIFT_PPM) / 1_000_000.0
}

/// The usage text `help` prints.
const USAGE: &str = "\
usage: knotrel-server cluster <command> [options]

Operator commands of control-plane layout 2. Experimental in 1.8.0: the
commands, options and output may change. They connect to etcd with the
operator's credentials, never a node's, start no server and write no log.

commands:
  init [--dry-run]
      sets up layout 2 on a new cluster: refuses unless etcd authentication
      is on and the prefix holds no key (or layout 2 already)
  provision <node> --password-file <path> [--public-key <hex>] [--dry-run]
      adds a node: its etcd user (password read from <path>), its role, its
      place in the node list and its signing key
  generate-key <path>
      writes a new Ed25519 signing key (PKCS #8, DER) to <path>, which must
      not exist, and prints its public key and key id
  exclude <node> (--yes | --dry-run)
      revokes the node's write role and leases, then waits TTL x (1 + rho)
      until the node has stopped writing
  assign-adoption <graph> <node> (--yes | --dry-run)
      lets <node>, started on the lost owner's data, adopt <graph>: excludes
      the owner, waits, then writes the adoption record naming <node>
  assign-promotion <graph> <node> [--accept-data-loss] (--yes | --dry-run)
      lets <node>, which has a replica of <graph>, take the place of a lost
      leader: writes the promotion record naming <node>; refused while the
      leader holds the graph, and, without --accept-data-loss, if <node> may
      lack acknowledged writes
  list-keys <node>
      the node's registered signing keys by state; writes nothing
  retire-key <node> <kid> (--yes | --dry-run)
      retires a signing key after rotation: it keeps verifying what it
      signed and signs nothing new; refused while a handover it signed is
      not yet taken, or for the node's only active key
  revoke-key <node> <kid> [--confirm <graph>=<holder>]... (--yes | --dry-run)
      revokes an exposed signing key: anchors each graph whose holder you
      confirmed, then marks the key revoked; refused while a holder that
      depends on the key is neither confirmed nor excluded
  inventory --out <file>
      on a stopped node: writes what its data directory holds to <file>,
      which must not exist, and keeps the server from starting until repin
  inventory --cancel
      lets the server of this data directory start again, without a rebuild
  rebuild-catalog --nodes <id>,<id>... --inventory <file>...
      (--disks-intact | --disk-lost <node>...) [--without <node>]...
      [--accept-data-loss] [--choose <graph>=<node>]...
      [--leave-out <graph>]... [--choices <file>] (--yes | --dry-run)
      after etcd was lost: writes the catalog to a new etcd (after init and
      provision) from the inventories of every node; the dry run lists each
      graph's owner and the graphs you must decide
  repin <etcd-cluster-id> (--yes | --dry-run)
      on a stopped node: ties its data directory to the new etcd once the
      catalog is rebuilt; uses the node's own settings
  upgrade-layout status
      where the cluster stands; writes nothing
  upgrade-layout prepare --node <id>=<public key hex> ... (--yes | --dry-run)
      refuses while a node runs, freezes layout 1, checks it and prints the
      digest the verified backup must give
  upgrade-layout run --node <id>=<hex> ... --backup-digest <hex> (--yes | --dry-run)
      rewrites, verifies, switches to layout 2, waits and grants the
      per-node roles; run it again after any interruption
  upgrade-layout abort (--yes | --dry-run)
      undoes a prepared or interrupted upgrade before its switch
  upgrade-layout finalize --backup-digest <hex> (--yes | --dry-run)
      deletes the layout-1 keys and role (after a new verified backup)
  upgrade-layout rollback (--yes | --dry-run)
      returns a switched cluster to layout 1 before finalize

options:
  --yes       go ahead with a command that changes the cluster
  --dry-run   make every check, print what would be done, write nothing

environment:
  KNOTREL_CLUSTER_ETCD_ENDPOINTS   etcd client URLs, comma-separated
  KNOTREL_CLUSTER_ETCD_CA_FILE     CA of etcd's server certificates
  KNOTREL_OPERATOR_ETCD_CERT_FILE, KNOTREL_OPERATOR_ETCD_KEY_FILE
                                   the operator's client certificate and key
  KNOTREL_OPERATOR_ETCD_USER       the operator's etcd user (default root)
  KNOTREL_OPERATOR_ETCD_PASSWORD_FILE
                                   the file holding its password
  KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS etcd's --max-txn-ops (default 128)

exit status: 0 done, 1 refused, 2 wrong command line, 3 not decided (run
the same command again)
";

/// The hint a command-line error ends with.
const SEE_HELP: &str = "run `knotrel-server cluster help` for the commands";

/// What kind of failure ended an operator command; each kind has its own
/// exit status ([`OperatorCommandError::exit_code`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum OperatorErrorKind {
    /// The command line is wrong: an unknown command or option, a missing
    /// argument, or a change asked without `--yes` or `--dry-run`. Nothing
    /// was read or written. Exit status 2.
    Usage,
    /// The command was refused: a missing or unsafe setting, a check of the
    /// tool (a node still running, a wrong digest, a mixed or unknown
    /// layout, another operation under way) or a refusal of etcd. The
    /// message says where the cluster stands. Exit status 1.
    Refused,
    /// etcd could not be reached or its answers were lost too often: the
    /// command may or may not have applied. Every command is idempotent:
    /// run the same command again. Exit status 3.
    Undecided,
}

/// The failure of an operator command ([`run_operator_command`]): its
/// [kind](OperatorErrorKind) and a message for the operator. The message
/// names files, nodes, graphs and digests, never a password, a key or a
/// file's content.
///
/// ```
/// let mut out = Vec::new();
/// let env = |_: &str| None;
/// let failed = tokio::runtime::Builder::new_current_thread()
///     .enable_all()
///     .build()
///     .unwrap()
///     .block_on(knotrel_cluster::run_operator_command(
///         &["exclude".to_owned(), "n1".to_owned()],
///         &env,
///         &mut out,
///     ))
///     .unwrap_err();
/// // A change without --yes or --dry-run is a command-line error.
/// assert_eq!(failed.kind(), knotrel_cluster::OperatorErrorKind::Usage);
/// assert_eq!(failed.exit_code(), 2);
/// assert!(failed.to_string().contains("--yes"));
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperatorCommandError {
    kind: OperatorErrorKind,
    message: String,
}

impl OperatorCommandError {
    /// A failure of `kind` that tells the operator `message`, for the
    /// commands the server implements itself (`inventory` and `repin`).
    #[must_use]
    pub fn new(kind: OperatorErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    /// The kind of the failure.
    #[must_use]
    pub fn kind(&self) -> OperatorErrorKind {
        self.kind
    }

    /// The exit status `knotrel-server cluster` ends with: 1 refused, 2
    /// wrong command line, 3 not decided.
    #[must_use]
    pub fn exit_code(&self) -> u8 {
        match self.kind {
            OperatorErrorKind::Refused => 1,
            OperatorErrorKind::Usage => 2,
            OperatorErrorKind::Undecided => 3,
        }
    }
}

impl fmt::Display for OperatorCommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for OperatorCommandError {}

/// A failure inside the commands: a command-line error, or the control
/// plane's.
#[derive(Debug)]
enum Fail {
    Usage(String),
    Plane(ControlPlaneError),
}

impl From<ControlPlaneError> for Fail {
    fn from(error: ControlPlaneError) -> Self {
        Self::Plane(error)
    }
}

impl From<Fail> for OperatorCommandError {
    fn from(fail: Fail) -> Self {
        match fail {
            Fail::Usage(problem) => Self {
                kind: OperatorErrorKind::Usage,
                message: format!("{problem}; {SEE_HELP}"),
            },
            Fail::Plane(
                error @ (ControlPlaneError::Unavailable(_) | ControlPlaneError::OutcomeUnknown(_)),
            ) => Self {
                kind: OperatorErrorKind::Undecided,
                message: format!("{error}; not decided: the command is idempotent, run it again"),
            },
            Fail::Plane(error) => Self {
                kind: OperatorErrorKind::Refused,
                message: error.to_string(),
            },
        }
    }
}

type Done = Result<String, Fail>;

fn usage(problem: impl Into<String>) -> Fail {
    Fail::Usage(problem.into())
}

fn refused(message: impl Into<String>) -> Fail {
    Fail::Plane(ControlPlaneError::Invalid(message.into()))
}

/// An argument the command line got wrong (a bad node id, key or digest):
/// a command-line error.
fn argument<T>(result: ControlPlaneResult<T>) -> Result<T, Fail> {
    result.map_err(|error| match error {
        ControlPlaneError::Invalid(why) => Fail::Usage(why),
        other => Fail::Plane(other),
    })
}

/// Runs one operator command of control-plane layout 2 and writes its
/// result to `out`, one `name: value` line each.
///
/// `args` are the words after `knotrel-server cluster`, for example
/// `["upgrade-layout", "status"]`; `help` lists the commands and their
/// options. `env` reads a setting:
///
/// | Variable | Meaning |
/// |---|---|
/// | `KNOTREL_CLUSTER_ETCD_ENDPOINTS` | etcd client URLs, comma-separated (shared with the nodes) |
/// | `KNOTREL_CLUSTER_ETCD_CA_FILE` | CA of etcd's server certificates (shared with the nodes) |
/// | `KNOTREL_OPERATOR_ETCD_CERT_FILE`, `KNOTREL_OPERATOR_ETCD_KEY_FILE` | the operator's client certificate and key (no common name) |
/// | `KNOTREL_OPERATOR_ETCD_USER` | the operator's etcd user, default `root` |
/// | `KNOTREL_OPERATOR_ETCD_PASSWORD_FILE` | the file holding its password |
/// | `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` | etcd's `--max-txn-ops`, default 128; probed on every member before a write |
///
/// The operator's credentials never fall back to a node's: the command
/// refuses when only `KNOTREL_CLUSTER_ETCD_CERT_FILE`, `_KEY_FILE` or
/// `_PASSWORD_FILE` is set, when an operator variable names the same file
/// as the node's, or when the operator's user is a provisioned node's.
/// No secret is read from `args`, and none is written to `out` or to an
/// error. A command that changes the cluster runs only with `--yes`;
/// `--dry-run` checks it and prints the plan without writing. The upgrade
/// commands are safe to interrupt and run again. Snapshot and restore stay
/// commands the operator runs with etcd's own tools; the tool prints the
/// digest the restored backup must give and checks it.
///
/// This is the operator interface of #409 W4, experimental in 1.8.0: its
/// words, options and output may change.
///
/// ```
/// let mut out = Vec::new();
/// let env = |_: &str| None;
/// let done = tokio::runtime::Builder::new_current_thread()
///     .enable_all()
///     .build()
///     .unwrap()
///     .block_on(knotrel_cluster::run_operator_command(
///         &["help".to_owned()],
///         &env,
///         &mut out,
///     ));
/// assert!(done.is_ok());
/// assert!(String::from_utf8(out).unwrap().contains("upgrade-layout"));
/// ```
///
/// # Errors
///
/// An [`OperatorCommandError`] whose [kind](OperatorErrorKind) says
/// whether the command line was wrong, the command was refused, or its
/// outcome is not decided and the same command should run again.
pub async fn run_operator_command(
    args: &[String],
    env: &(dyn Fn(&str) -> Option<String> + Sync),
    out: &mut (dyn Write + Send),
) -> Result<(), OperatorCommandError> {
    let text = dispatch(args, env).await?;
    out.write_all(text.as_bytes())
        .and_then(|()| out.flush())
        .map_err(|error| OperatorCommandError {
            kind: OperatorErrorKind::Refused,
            message: format!("cannot write the output: {error}"),
        })
}

type Env<'a> = &'a (dyn Fn(&str) -> Option<String> + Sync);

async fn dispatch(args: &[String], env: Env<'_>) -> Done {
    let words: Vec<&str> = args.iter().map(String::as_str).collect();
    let Some((command, rest)) = words.split_first() else {
        return Ok(USAGE.to_owned());
    };
    match *command {
        "help" | "--help" | "-h" => {
            Parsed::new(rest, 0, &[], &[])?;
            Ok(USAGE.to_owned())
        }
        "init" => init(env, &Parsed::new(rest, 0, &[], &["--dry-run"])?).await,
        "provision" => {
            let parsed = Parsed::new(
                rest,
                1,
                &["--password-file", "--public-key"],
                &["--dry-run"],
            )?;
            provision(env, &parsed).await
        }
        "generate-key" => {
            let path = PathBuf::from(Parsed::new(rest, 1, &[], &[])?.positional[0]);
            blocking(move || generate_key(&path)).await?
        }
        "exclude" => exclude(env, &Parsed::new(rest, 1, &[], CHANGE)?).await,
        "assign-adoption" => assign_adoption(env, &Parsed::new(rest, 2, &[], CHANGE)?).await,
        "assign-promotion" => {
            let switches = ["--accept-data-loss", "--yes", "--dry-run"];
            assign_promotion(env, &Parsed::new(rest, 2, &[], &switches)?).await
        }
        "list-keys" => list_keys(env, &Parsed::new(rest, 1, &[], &[])?).await,
        "retire-key" => retire_key(env, &Parsed::new(rest, 2, &[], CHANGE)?).await,
        "revoke-key" => revoke_key(env, &Parsed::new(rest, 2, &["--confirm"], CHANGE)?).await,
        "rebuild-catalog" => {
            let valued = [
                "--nodes",
                "--inventory",
                "--without",
                "--disk-lost",
                "--choose",
                "--leave-out",
                "--choices",
            ];
            let switches = ["--disks-intact", "--accept-data-loss", "--yes", "--dry-run"];
            rebuild_catalog(env, &Parsed::new(rest, 0, &valued, &switches)?).await
        }
        "inventory" | "repin" => Err(refused(format!(
            "{command} works on a node's data directory: run it with knotrel-server on the node"
        ))),
        "upgrade-layout" => {
            let Some((step, rest)) = rest.split_first() else {
                return Err(usage("upgrade-layout needs a step"));
            };
            upgrade_layout(env, step, rest).await
        }
        // Only the command word is repeated: a mistyped secret is not.
        other if other.starts_with('-') => Err(usage("a command comes before any option")),
        other => Err(usage(format!("unknown command: {other}"))),
    }
}

/// The switches of a command that changes the cluster.
const CHANGE: &[&str] = &["--yes", "--dry-run"];

/// A command's words after its name: positional arguments, `--flag value`
/// options (a flag may repeat) and switches.
struct Parsed<'a> {
    positional: Vec<&'a str>,
    values: BTreeMap<&'a str, Vec<&'a str>>,
    switches: BTreeSet<&'a str>,
}

impl<'a> Parsed<'a> {
    /// Parses `words`: exactly `positional` arguments, options of `valued`
    /// and switches of `switches`. Errors repeat no argument, which could
    /// be a mistyped secret, only the option names the command knows.
    fn new(
        words: &[&'a str],
        positional: usize,
        valued: &[&str],
        switches: &[&str],
    ) -> Result<Self, Fail> {
        let mut parsed = Self {
            positional: Vec::new(),
            values: BTreeMap::new(),
            switches: BTreeSet::new(),
        };
        let mut words = words.iter().enumerate();
        while let Some((at, word)) = words.next() {
            if let Some(&flag) = valued.iter().find(|flag| *flag == word) {
                let (_, value) = words
                    .next()
                    .ok_or_else(|| usage(format!("{flag} needs a value")))?;
                parsed.values.entry(word).or_default().push(value);
            } else if switches.contains(word) {
                parsed.switches.insert(word);
            } else if word.starts_with("--") {
                return Err(usage(format!(
                    "unknown option (word {} after the command); the options here are: {}",
                    at + 1,
                    known(valued, switches)
                )));
            } else {
                parsed.positional.push(word);
            }
        }
        if parsed.positional.len() != positional {
            return Err(usage(format!(
                "expected {positional} argument(s) before the options, found {}",
                parsed.positional.len()
            )));
        }
        Ok(parsed)
    }

    /// The single value of `flag`, when it is given once.
    fn single(&self, flag: &str) -> Result<Option<&'a str>, Fail> {
        match self.values.get(flag).map(Vec::as_slice) {
            None => Ok(None),
            Some([value]) => Ok(Some(value)),
            Some(_) => Err(usage(format!("{flag} is given more than once"))),
        }
    }

    fn required(&self, flag: &str) -> Result<&'a str, Fail> {
        self.single(flag)?
            .ok_or_else(|| usage(format!("{flag} is required")))
    }

    fn dry_run(&self) -> bool {
        self.switches.contains("--dry-run")
    }

    /// Whether to apply a change or only plan it: `--yes` or `--dry-run`,
    /// exactly one, for a command that changes the cluster.
    fn confirmed(&self, what: &str) -> Result<Mode, Fail> {
        match (self.switches.contains("--yes"), self.dry_run()) {
            (true, false) => Ok(Mode::Apply),
            (false, true) => Ok(Mode::DryRun),
            (true, true) => Err(usage("pass --yes or --dry-run, not both")),
            (false, false) => Err(usage(format!(
                "{what} changes the cluster: pass --yes to go ahead, or --dry-run to see \
                 what it would do without writing anything"
            ))),
        }
    }
}

fn known(valued: &[&str], switches: &[&str]) -> String {
    let all: Vec<&str> = valued.iter().chain(switches).copied().collect();
    if all.is_empty() {
        "none".to_owned()
    } else {
        all.join(", ")
    }
}

/// Apply a change, or only check it and print the plan.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Apply,
    DryRun,
}

/// Output lines, `name: value` each.
#[derive(Default)]
struct Lines(String);

impl Lines {
    fn starting(mode: Mode) -> Self {
        let mut lines = Self::default();
        if mode == Mode::DryRun {
            lines.put("dry_run", "true");
        }
        lines
    }

    fn put(&mut self, name: &str, value: impl fmt::Display) {
        let _ = writeln!(self.0, "{name}: {value}");
    }

    /// Ends a dry run: what to run to apply it.
    fn rerun_with_yes(mut self) -> String {
        self.put(
            "next",
            "nothing was written; run the same command with --yes instead of --dry-run to apply it",
        );
        self.0
    }
}

/// The settings of one command, from the environment.
struct Connection {
    config: EtcdConfig,
    auth: EtcdAuth,
    user: String,
    max_txn_ops: usize,
}

/// The operator credentials and the node settings they must never fall
/// back to or share a file with.
const CREDENTIALS: [(&str, &str); 3] = [
    (
        "KNOTREL_OPERATOR_ETCD_CERT_FILE",
        "KNOTREL_CLUSTER_ETCD_CERT_FILE",
    ),
    (
        "KNOTREL_OPERATOR_ETCD_KEY_FILE",
        "KNOTREL_CLUSTER_ETCD_KEY_FILE",
    ),
    (
        "KNOTREL_OPERATOR_ETCD_PASSWORD_FILE",
        "KNOTREL_CLUSTER_ETCD_PASSWORD_FILE",
    ),
];

impl Connection {
    async fn from_env(env: Env<'_>) -> Result<Self, Fail> {
        let set = |name: &str| env(name).filter(|value| !value.trim().is_empty());
        let required = |name: &str| set(name).ok_or_else(|| refused(format!("{name} is not set")));
        let mut files = Vec::new();
        for (operator, node) in CREDENTIALS {
            let Some(file) = set(operator) else {
                return Err(refused(match set(node) {
                    Some(_) => format!(
                        "{operator} is not set: the operator commands never use a node's \
                         credentials ({node}); give the operator its own"
                    ),
                    None => format!("{operator} is not set"),
                }));
            };
            let shared = match set(node) {
                Some(node_file) => {
                    let operator_file = file.clone();
                    blocking(move || same_file(&node_file, &operator_file)).await?
                }
                None => false,
            };
            if shared {
                return Err(refused(format!(
                    "{operator} names the same file as {node}: the operator needs credentials \
                     of its own, never a node's"
                )));
            }
            files.push(PathBuf::from(file));
        }
        let [cert, key, password_file] = <[PathBuf; 3]>::try_from(files)
            .map_err(|_| refused("the operator credentials are incomplete"))?;
        let user = set("KNOTREL_OPERATOR_ETCD_USER").unwrap_or_else(|| "root".to_owned());
        if set("KNOTREL_CLUSTER_NODE_ID").is_some_and(|node| node.trim() == user.trim()) {
            return Err(refused(format!(
                "KNOTREL_OPERATOR_ETCD_USER is node {user}'s etcd user (KNOTREL_CLUSTER_NODE_ID): \
                 the operator needs a user of its own"
            )));
        }
        let endpoints: Vec<String> = required("KNOTREL_CLUSTER_ETCD_ENDPOINTS")?
            .split(',')
            .map(str::trim)
            .filter(|endpoint| !endpoint.is_empty())
            .map(str::to_owned)
            .collect();
        let config = EtcdConfig::new(
            endpoints,
            PathBuf::from(required("KNOTREL_CLUSTER_ETCD_CA_FILE")?),
            cert,
            key,
        );
        let max_txn_ops =
            super::node::parse_max_txn_ops(env("KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS").as_deref())?;
        Ok(Self {
            config,
            auth: EtcdAuth::password(user.clone(), password_file),
            user,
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

    fn operator(&self) -> ControlPlaneResult<Operator> {
        Ok(Operator::new(self.store()?))
    }

    /// Checks that every member accepts transactions of `max_txn_ops`
    /// operations, before a command that writes relies on it.
    async fn probed(&self) -> ControlPlaneResult<&Self> {
        probe::probe_members(&self.config, &self.auth, self.max_txn_ops).await?;
        Ok(self)
    }

    /// The provisioned nodes of layout 2, after checking that the
    /// operator's user is none of them (a node's credentials never run an
    /// operator command).
    async fn members(&self, operator: &Operator) -> Result<(bool, Vec<ClusterNodeId>), Fail> {
        let (set_up, members) = operator.members().await?;
        if members.iter().any(|node| node.as_str() == self.user) {
            return Err(refused(format!(
                "the operator's etcd user {} is a provisioned node's: the operator needs a \
                 user of its own (KNOTREL_OPERATOR_ETCD_USER)",
                self.user
            )));
        }
        Ok((set_up, members))
    }
}

/// Whether two settings name the same file: the same text, or the same
/// file once both resolve.
fn same_file(a: &str, b: &str) -> bool {
    a == b
        || matches!(
            (std::fs::canonicalize(a), std::fs::canonicalize(b)),
            (Ok(a), Ok(b)) if a == b
        )
}

/// Runs blocking file work (reading a password file, creating a key file,
/// resolving paths) on the runtime's blocking pool, so no async task blocks
/// its thread. The error names no file content.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> ControlPlaneResult<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| ControlPlaneError::Invalid("a file operation did not complete".to_owned()))
}

fn node_id(text: &str) -> Result<ClusterNodeId, Fail> {
    argument(ClusterNodeId::new(text))
}

/// Decodes lowercase or uppercase hexadecimal. Errors do not repeat the
/// text, which could be a mistyped secret.
fn hex_decode(text: &str) -> ControlPlaneResult<Vec<u8>> {
    let text = text.trim();
    if text.is_empty() || !text.len().is_multiple_of(2) {
        return Err(ControlPlaneError::Invalid(
            "expected an even, nonzero number of hexadecimal digits".to_owned(),
        ));
    }
    // ASCII only, so every two-byte slice below is on a character boundary.
    if !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(ControlPlaneError::Invalid(
            "expected hexadecimal digits only".to_owned(),
        ));
    }
    (0..text.len())
        .step_by(2)
        .map(|at| {
            u8::from_str_radix(&text[at..at + 2], 16).map_err(|_| {
                ControlPlaneError::Invalid("expected hexadecimal digits only".to_owned())
            })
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
fn public_key(text: &str) -> Result<Vec<u8>, Fail> {
    let key = argument(hex_decode(text)).map_err(|fail| match fail {
        Fail::Usage(why) => usage(format!("a public key: {why}")),
        other => other,
    })?;
    if key.len() != 32 {
        return Err(usage(format!(
            "an Ed25519 public key has 32 bytes (64 hexadecimal digits), not {}",
            key.len()
        )));
    }
    Ok(key)
}

/// `--node <id>=<public key hex>`, every one.
fn node_keys(parsed: &Parsed<'_>) -> Result<Vec<NodeKey>, Fail> {
    let given = parsed
        .values
        .get("--node")
        .map(Vec::as_slice)
        .unwrap_or_default();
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
                .ok_or_else(|| usage("--node takes <id>=<public key hex>"))?;
            Ok(NodeKey {
                node: node_id(node)?,
                public_key: public_key(key)?,
            })
        })
        .collect()
}

/// A digest as the tool prints it: 64 lowercase hexadecimal digits.
fn digest(text: &str) -> Result<&str, Fail> {
    if text.len() == 64
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        Ok(text)
    } else {
        Err(usage(
            "--backup-digest takes a digest as the tool prints it (64 lowercase hexadecimal \
             digits)",
        ))
    }
}

async fn status(tool: &Upgrade) -> Done {
    let status = tool.status().await?;
    let mut lines = Lines::default();
    lines.put("revision", status.revision);
    match &status.version {
        Ok(version) => lines.put("layout", version),
        Err(why) => lines.put("layout", format!("unknown ({why})")),
    }
    if let Some(id) = status.layout_id {
        lines.put("layout_id", id);
    }
    match &status.state {
        Some(state) => {
            let nodes: Vec<&str> = state.nodes.iter().map(ClusterNodeId::as_str).collect();
            lines.put("operation", state.stage.name());
            lines.put("operation_layout_id", state.layout_id);
            lines.put("operation_nodes", nodes.join(","));
        }
        None => lines.put("operation", "none"),
    }
    lines.put("layout1_graphs", status.layout1_graphs);
    lines.put("layout2_keys", status.layout2_keys);
    lines.put("leased_keys", status.leased);
    lines.put("backup_digest", status.layout1_digest);
    Ok(lines.0)
}

async fn upgrade_layout(env: Env<'_>, step: &str, rest: &[&str]) -> Done {
    let (valued, what): (&[&str], &str) = match step {
        "status" => {
            Parsed::new(rest, 0, &[], &[])?;
            let connection = Connection::from_env(env).await?;
            connection.members(&connection.operator()?).await?;
            return status(&connection.upgrade()?).await;
        }
        "prepare" => (&["--node"], "upgrade-layout prepare"),
        "run" => (&["--node", "--backup-digest"], "upgrade-layout run"),
        "abort" => (&[], "upgrade-layout abort"),
        "finalize" => (&["--backup-digest"], "upgrade-layout finalize"),
        "rollback" => (&[], "upgrade-layout rollback"),
        _ => return Err(usage("unknown upgrade-layout step")),
    };
    let parsed = Parsed::new(rest, 0, valued, CHANGE)?;
    let nodes = match step {
        "prepare" | "run" => node_keys(&parsed)?,
        _ => Vec::new(),
    };
    let backup = match step {
        "run" | "finalize" => Some(digest(parsed.required("--backup-digest")?)?),
        _ => None,
    };
    let mode = parsed.confirmed(what)?;
    let connection = Connection::from_env(env).await?;
    connection.members(&connection.operator()?).await?;
    let tool = connection.probed().await?.upgrade()?;
    let backup = backup.unwrap_or_default();
    let mut lines = Lines::starting(mode);
    if mode == Mode::DryRun {
        let plan_step = match step {
            "prepare" => PlanStep::Prepare(&nodes),
            "run" => PlanStep::Run(&nodes, backup),
            "abort" => PlanStep::Abort,
            "finalize" => PlanStep::Finalize(backup),
            _ => PlanStep::Rollback,
        };
        for (name, value) in tool.plan(plan_step).await? {
            lines.put(name, value);
        }
        return Ok(lines.rerun_with_yes());
    }
    match step {
        "prepare" => {
            let prepared = tool.prepare(&nodes).await?;
            lines.put("operation", "frozen");
            lines.put("graphs", prepared.graphs);
            lines.put("layout_id", prepared.layout_id);
            lines.put("manifest_digest", prepared.manifest_digest);
            lines.put("backup_digest", prepared.backup_digest);
            lines.put(
                "next",
                "take a snapshot (etcdctl snapshot save), restore it into a throwaway member \
                 (etcdutl snapshot restore), check that `upgrade-layout status` there prints \
                 this backup_digest, then run `upgrade-layout run` with it",
            );
        }
        "run" => {
            let upgraded = tool.upgrade(&nodes, backup).await?;
            lines.put("operation", "live");
            lines.put("graphs", upgraded.graphs);
            lines.put("keys_written", upgraded.written);
            lines.put("layout_id", upgraded.layout_id);
            if !upgraded.manifest_digest.is_empty() {
                lines.put("manifest_digest", upgraded.manifest_digest);
            }
            lines.put("already_upgraded", upgraded.already);
            lines.put(
                "next",
                "start the nodes with KNOTREL_CLUSTER_ETCD_AUTH=password; once they serve, \
                 take a new verified backup and run `upgrade-layout finalize` with its digest \
                 (until then `upgrade-layout rollback` returns to layout 1)",
            );
        }
        "abort" => {
            let already = tool.abort().await?;
            lines.put("layout", 1);
            lines.put("operation", "none");
            lines.put("already_aborted", already);
            lines.put(
                "next",
                if already {
                    "nothing to do: no upgrade is in progress and layout 1 is in force (an \
                     earlier abort finished, or no upgrade was started); start the nodes"
                } else {
                    "layout 1 is in force and writable again: start the nodes"
                },
            );
        }
        "finalize" => {
            let already = tool.finalize(backup).await?;
            lines.put("layout", 2);
            lines.put("operation", "none");
            lines.put("already_finalized", already);
            lines.put(
                "next",
                if already {
                    "nothing to do: no upgrade is in progress and layout 2 is in force (an \
                     earlier finalize finished); the backup digest was not checked, since no \
                     layout 1 remains to compare it with"
                } else {
                    "the layout-1 keys and role are deleted; no rollback remains"
                },
            );
        }
        _ => {
            let rolled = tool.rollback().await?;
            let dropped: Vec<&str> = rolled.dropped.iter().map(GraphId::as_str).collect();
            lines.put("layout", 1);
            lines.put("operation", "none");
            lines.put("already_rolled_back", rolled.already);
            if rolled.already {
                lines.put(
                    "next",
                    "nothing to do: no upgrade is in progress and layout 1 is in force (an \
                     earlier rollback finished, or no upgrade was started); start the nodes with \
                     their layout-1 settings",
                );
                return Ok(lines.0);
            }
            lines.put("graphs", rolled.graphs);
            lines.put("manifest_digest", rolled.manifest_digest);
            lines.put("dropped", dropped.join(","));
            lines.put("next", "start the nodes with their layout-1 settings");
        }
    }
    Ok(lines.0)
}

async fn init(env: Env<'_>, parsed: &Parsed<'_>) -> Done {
    let mode = if parsed.dry_run() {
        Mode::DryRun
    } else {
        Mode::Apply
    };
    let connection = Connection::from_env(env).await?;
    let operator = connection.operator()?;
    connection.members(&operator).await?;
    let fresh = connection.probed().await?.upgrade()?.check_fresh().await?;
    let (layout_id, already) = match fresh {
        Fresh::Empty(id) => (id, false),
        Fresh::Layout2(id) => (id, true),
    };
    let mut lines = Lines::starting(mode);
    lines.put("layout", 2);
    lines.put("already_set_up", already);
    if mode == Mode::DryRun {
        lines.put(
            "would",
            if already {
                "check the layout-2 roles and records, writing only what is missing"
            } else {
                "write admin/layout and admin/members and create the layout-2 roles"
            },
        );
        return Ok(lines.rerun_with_yes());
    }
    operator.set_up(layout_id).await?;
    lines.put("layout_id", layout_id);
    lines.put(
        "next",
        "`cluster provision` each node, then start the nodes with \
         KNOTREL_CLUSTER_ETCD_AUTH=password",
    );
    Ok(lines.0)
}

async fn provision(env: Env<'_>, parsed: &Parsed<'_>) -> Done {
    let node = node_id(parsed.positional[0])?;
    let password_file = parsed.required("--password-file")?;
    let key = parsed.single("--public-key")?.map(public_key).transpose()?;
    let mode = if parsed.dry_run() {
        Mode::DryRun
    } else {
        Mode::Apply
    };
    // Read even in a dry run, so it fails as the change would.
    let path = PathBuf::from(password_file);
    let password = blocking(move || read_password(&path)).await??;
    let connection = Connection::from_env(env).await?;
    let operator = Operator::new(connection.probed().await?.store()?);
    connection.members(&operator).await?;
    let mut lines = Lines::starting(mode);
    lines.put("node", &node);
    let provisioned = if mode == Mode::DryRun {
        let (listed, plan) = operator.provision_plan(&node, key.as_deref()).await?;
        lines.put("already_provisioned", listed);
        plan
    } else {
        let (provisioned, attempts) = rerun("provision", || {
            operator.provision(&node, &password, key.as_deref())
        })
        .await?;
        lines.put("attempts", attempts);
        provisioned
    };
    lines.put("members", provisioned.members);
    lines.put("limit", provisioned.limit);
    if let Some(key) = &key {
        lines.put("kid", kid_of(key).0);
    }
    if provisioned.warn {
        lines.put(
            "warning",
            format!(
                "{} of the {} nodes that --max-txn-ops={} allows",
                provisioned.members, provisioned.limit, connection.max_txn_ops
            ),
        );
    }
    if mode == Mode::DryRun {
        lines.put(
            "would",
            format!(
                "create etcd user {node} with the password of the file, role {}, add {node} to \
                 admin/members{}",
                node_role(&node),
                if key.is_some() {
                    " and register its signing key"
                } else {
                    ""
                }
            ),
        );
        return Ok(lines.rerun_with_yes());
    }
    lines.put(
        "next",
        format!(
            "start node {node} with KNOTREL_CLUSTER_NODE_ID={node}, its password file and \
             KNOTREL_CLUSTER_ETCD_AUTH=password"
        ),
    );
    Ok(lines.0)
}

/// The password in `path`: its text without a final line break, not empty.
/// Errors name the file, never its content.
fn read_password(path: &Path) -> ControlPlaneResult<String> {
    let text = std::fs::read(path).map_err(|error| {
        ControlPlaneError::Invalid(format!("cannot read {}: {}", path.display(), error.kind()))
    })?;
    let text = String::from_utf8(text)
        .map_err(|_| ControlPlaneError::Invalid(format!("{} is not UTF-8 text", path.display())))?;
    let password = text.trim_end_matches(['\r', '\n']);
    if password.is_empty() {
        return Err(ControlPlaneError::Invalid(format!(
            "{} is empty",
            path.display()
        )));
    }
    Ok(password.to_owned())
}

/// Checks that layout 2 is set up and `node` provisioned, before
/// excluding it.
async fn provisioned(
    connection: &Connection,
    operator: &Operator,
    node: &ClusterNodeId,
) -> Result<(), Fail> {
    let (set_up, members) = connection.members(operator).await?;
    if !set_up {
        return Err(refused(
            "layout 2 is not in force (no admin/members): exclusion is a layout-2 operation",
        ));
    }
    if !members.contains(node) {
        return Err(refused(format!("node {node} is not provisioned")));
    }
    Ok(())
}

async fn exclude(env: Env<'_>, parsed: &Parsed<'_>) -> Done {
    let node = node_id(parsed.positional[0])?;
    let mode = parsed.confirmed("exclude")?;
    let connection = Connection::from_env(env).await?;
    let operator = connection.operator()?;
    provisioned(&connection, &operator, &node).await?;
    let mut lines = Lines::starting(mode);
    lines.put("node", &node);
    if mode == Mode::DryRun {
        planned_exclusion(&mut lines, &operator, &node).await?;
        return Ok(lines.rerun_with_yes());
    }
    excluded(&mut lines, &operator, &node).await?;
    lines.put(
        "next",
        format!(
            "node {node} writes nothing more; `cluster assign-adoption <graph> <node>` moves \
             each of its graphs to a node started on its data"
        ),
    );
    Ok(lines.0)
}

/// The lines of an exclusion's plan: what it would revoke, and the wait.
async fn planned_exclusion(
    lines: &mut Lines,
    operator: &Operator,
    node: &ClusterNodeId,
) -> Result<(), Fail> {
    let leases: Vec<String> = operator
        .leases_of(node)
        .await?
        .iter()
        .map(|lease| lease.get().to_string())
        .collect();
    lines.put("role_to_revoke", node_role(node));
    lines.put(
        "leases_to_revoke",
        if leases.is_empty() {
            "none".to_owned()
        } else {
            leases.join(",")
        },
    );
    lines.put("wait_ms", EXCLUSION_WAIT.as_millis());
    Ok(())
}

/// Excludes `node` (gate section 9.1): revokes its write role, then its
/// leases, each known applied, and returns only [`EXCLUSION_WAIT`] later,
/// when the node has stopped serving whatever its clock did. Adds the
/// lines that report it.
async fn excluded(
    lines: &mut Lines,
    operator: &Operator,
    node: &ClusterNodeId,
) -> Result<(), Fail> {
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
    lines.put("exclusion_attempts", attempts);
    lines.put(
        "leases_revoked",
        if leases.is_empty() {
            "none".to_owned()
        } else {
            leases.join(",")
        },
    );
    lines.put("excluded", "complete");
    Ok(())
}

/// `assign-adoption <graph> <node>`: the operator's half of adopting a
/// lost owner's graph on layout 2 (ADR 0047 decisions 1 and 2, gate
/// section 9.1). The order is the model's: the graph's owner is excluded
/// and [`EXCLUSION_WAIT`] has passed after both revocations applied
/// before the adoption record naming the candidate is written. The
/// candidate then adopts (the server's adoption route on that node).
async fn assign_adoption(env: Env<'_>, parsed: &Parsed<'_>) -> Done {
    let g = argument(GraphId::new(parsed.positional[0]))?;
    let candidate = node_id(parsed.positional[1])?;
    let mode = parsed.confirmed("assign-adoption")?;
    let connection = Connection::from_env(env).await?;
    let operator = Operator::new(connection.probed().await?.store()?);
    let owner = operator.catalog_owner(&g).await?;
    if owner == candidate {
        return Err(refused(format!(
            "node {candidate} owns graph {g} already: an adoption names another node"
        )));
    }
    provisioned(&connection, &operator, &owner).await?;
    let (_, members) = connection.members(&operator).await?;
    if !members.contains(&candidate) {
        return Err(refused(format!("node {candidate} is not provisioned")));
    }
    let mut lines = Lines::starting(mode);
    lines.put("graph", &g);
    lines.put("lost_owner", &owner);
    lines.put("candidate", &candidate);
    if mode == Mode::DryRun {
        planned_exclusion(&mut lines, &operator, &owner).await?;
        lines.put("record_epoch", operator.adoption_epoch(&g).await?.get());
        lines.put(
            "would",
            format!(
                "exclude {owner} (revoke its role, then its leases, then wait), then write the \
                 adoption record naming {candidate}"
            ),
        );
        return Ok(lines.rerun_with_yes());
    }
    excluded(&mut lines, &operator, &owner).await?;
    let (epoch, attempts) = rerun("assign-adoption", || {
        operator.assign_adoption(&g, &candidate)
    })
    .await?;
    lines.put("record_epoch", epoch.get());
    lines.put("record_attempts", attempts);
    lines.put(
        "next",
        format!(
            "node {candidate} adopts the graph (POST /v1/cluster/graphs/{g}/adopt on it); \
             {owner} stays excluded"
        ),
    );
    Ok(lines.0)
}

/// `assign-promotion <graph> <node>`: the operator's half of a promotion
/// (ADR 0042 decisions 2 and 6). The record names the node at the graph's
/// epoch, so it allows nothing once the old leader has claimed the graph
/// again. The node then promotes its replica (the server's promotion route).
async fn assign_promotion(env: Env<'_>, parsed: &Parsed<'_>) -> Done {
    let g = argument(GraphId::new(parsed.positional[0]))?;
    let candidate = node_id(parsed.positional[1])?;
    let mode = parsed.confirmed("assign-promotion")?;
    let accept_data_loss = parsed.switches.contains("--accept-data-loss");
    let connection = Connection::from_env(env).await?;
    let operator = Operator::new(connection.probed().await?.store()?);
    connection.members(&operator).await?;
    let owner = operator.catalog_owner(&g).await?;
    let epoch = operator.adoption_epoch(&g).await?;
    let mut lines = Lines::starting(mode);
    lines.put("graph", &g);
    lines.put("lost_leader", &owner);
    lines.put("candidate", &candidate);
    lines.put("record_epoch", epoch.get());
    lines.put("accept_data_loss", accept_data_loss);
    let checked = operator.check_promotion(&g, &candidate, epoch, accept_data_loss);
    checked
        .await
        .map_err(|error| promotion_refused(error, &owner))?;
    if mode == Mode::DryRun {
        lines.put(
            "would",
            format!("write the promotion record naming {candidate}"),
        );
        return Ok(lines.rerun_with_yes());
    }
    let (_, attempts) = rerun("assign-promotion", || {
        operator.assign_promotion(&g, &candidate, epoch, accept_data_loss)
    })
    .await?;
    lines.put("record_attempts", attempts);
    lines.put(
        "next",
        format!(
            "node {candidate} promotes its replica (POST /v1/cluster/graphs/{g}/promote on it, \
             with expected_epoch {epoch}); if {owner} starts again before that, it keeps the graph"
        ),
    );
    Ok(lines.0)
}

/// `error` of a promotion's check, with what the operator can do about it.
fn promotion_refused(error: ControlPlaneError, owner: &ClusterNodeId) -> Fail {
    match error.conflict() {
        Some(crate::Conflict::ClaimHeld { .. }) => refused(format!(
            "node {owner} still holds the graph: it runs, or its lease has not expired yet; if it \
             must not come back, run `cluster exclude {owner}` first"
        )),
        Some(crate::Conflict::NotInSync) => refused(
            "the node may lack acknowledged writes; --accept-data-loss assigns it all the same",
        ),
        _ => error.into(),
    }
}

/// A key id as the tool prints it: 32 lowercase hexadecimal digits (the
/// first 16 bytes of the SHA-256 of the public key).
fn kid(text: &str) -> Result<Kid, Fail> {
    if text.len() == 32
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        Ok(Kid(text.to_owned()))
    } else {
        Err(usage(
            "a key id is 32 lowercase hexadecimal digits, as `cluster list-keys` prints it",
        ))
    }
}

/// Key ids, comma-separated, or `none`.
fn kids<'a>(items: impl IntoIterator<Item = &'a Kid>) -> String {
    let text: Vec<&str> = items.into_iter().map(|kid| kid.0.as_str()).collect();
    if text.is_empty() {
        "none".to_owned()
    } else {
        text.join(",")
    }
}

/// A key state as the tool prints it.
fn state_name(state: KeyState) -> &'static str {
    match state {
        KeyState::Active => "active",
        KeyState::Retired => "retired",
        KeyState::Revoked => "revoked",
    }
}

/// `list-keys <node>`: the node's registered signing keys by state.
async fn list_keys(env: Env<'_>, parsed: &Parsed<'_>) -> Done {
    let node = node_id(parsed.positional[0])?;
    let connection = Connection::from_env(env).await?;
    let operator = connection.operator()?;
    connection.members(&operator).await?;
    let keys = operator.keys_of(&node).await?;
    if keys.keys.is_empty() && !keys.provisioned {
        return Err(refused(format!(
            "node {node} is not provisioned and has no registered key"
        )));
    }
    let mut lines = Lines::default();
    lines.put("node", &node);
    lines.put("provisioned", keys.provisioned);
    for state in [KeyState::Active, KeyState::Retired, KeyState::Revoked] {
        let of: Vec<&Kid> = keys
            .keys
            .iter()
            .filter(|(_, s)| *s == state)
            .map(|(kid, _)| kid)
            .collect();
        lines.put(state_name(state), kids(of));
    }
    Ok(lines.0)
}

/// `retire-key <node> <kid>`: rotation step 3 (ADR 0047 decision 8).
async fn retire_key(env: Env<'_>, parsed: &Parsed<'_>) -> Done {
    let node = node_id(parsed.positional[0])?;
    let kid = kid(parsed.positional[1])?;
    let mode = parsed.confirmed("retire-key")?;
    let connection = Connection::from_env(env).await?;
    let operator = Operator::new(connection.probed().await?.store()?);
    connection.members(&operator).await?;
    let plan = operator.retire_plan(&node, &kid).await?;
    let mut lines = Lines::starting(mode);
    lines.put("node", &node);
    lines.put("kid", &kid.0);
    lines.put("state", state_name(plan.state));
    lines.put("other_active_keys", kids(&plan.others_active));
    lines.put("untaken_handovers", "none");
    if mode == Mode::DryRun {
        lines.put(
            "would",
            if plan.state == KeyState::Retired {
                "change nothing: the key is retired already".to_owned()
            } else {
                format!(
                    "mark key {} retired: it keeps verifying the handovers it signed and signs \
                    no new one",
                    kid.0
                )
            },
        );
        return Ok(lines.rerun_with_yes());
    }
    let (already, attempts) = rerun("retire-key", || operator.retire_key(&node, &kid)).await?;
    lines.put(
        if already {
            "already_retired"
        } else {
            "retired"
        },
        true,
    );
    lines.put("attempts", attempts);
    lines.put(
        "next",
        format!(
            "node {node} signs with its other active key; keep the retired key's file until \
            you no longer need to restart {node} on it, then delete it"
        ),
    );
    Ok(lines.0)
}

/// `--confirm <graph>=<holder>`, every one.
fn confirms(parsed: &Parsed<'_>) -> Result<Vec<(GraphId, ClusterNodeId)>, Fail> {
    let mut confirms = Vec::new();
    for value in parsed.values.get("--confirm").into_iter().flatten() {
        let (graph, holder) = value
            .split_once('=')
            .ok_or_else(|| usage("--confirm takes <graph>=<holder>"))?;
        confirms.push((argument(GraphId::new(graph))?, node_id(holder)?));
    }
    Ok(confirms)
}

/// `revoke-key <node> <kid> [--confirm <graph>=<holder>]...`: ADR 0045
/// decision 3 with ADR 0047 decision 6. Every graph whose current record a
/// receipt under the key justifies needs its holder confirmed by the
/// operator (an anchor keeps it) or stopped (`cluster exclude`; the graph
/// then needs `cluster assign-adoption`): no node keeps the log of the
/// receipts it signed, so the key's owner confirms none. The dry run shows
/// every such holder.
async fn revoke_key(env: Env<'_>, parsed: &Parsed<'_>) -> Done {
    let node = node_id(parsed.positional[0])?;
    let kid = kid(parsed.positional[1])?;
    let confirms = confirms(parsed)?;
    let mode = parsed.confirmed("revoke-key")?;
    let connection = Connection::from_env(env).await?;
    let operator = Operator::new(connection.probed().await?.store()?);
    connection.members(&operator).await?;
    let plan = operator.revoke_plan(&node, &kid, &confirms).await?;
    let mut stopped = BTreeSet::new();
    for (_, holder) in &plan.unconfirmed {
        if !stopped.contains(holder) && operator.is_stopped(holder).await? {
            stopped.insert(holder.clone());
        }
    }
    let (gone, open): (Vec<_>, Vec<_>) = plan
        .unconfirmed
        .iter()
        .cloned()
        .partition(|(_, holder)| stopped.contains(holder));
    let mut lines = Lines::starting(mode);
    lines.put("node", &node);
    lines.put("kid", &kid.0);
    lines.put("state", state_name(plan.state));
    lines.put("other_active_keys", kids(&plan.others_active));
    lines.put("held_under_key", pairs(plan.held.clone()));
    lines.put("confirmed", pairs(plan.confirmed.clone()));
    lines.put("stopped", pairs(gone.clone()));
    lines.put("unconfirmed", pairs(open.clone()));
    let contested: Vec<&str> = plan.contested.iter().map(GraphId::as_str).collect();
    lines.put(
        "contested",
        if contested.is_empty() {
            "none".to_owned()
        } else {
            contested.join(",")
        },
    );
    lines.put("to_anchor", pairs(plan.to_anchor.clone()));
    if !contested.is_empty() {
        lines.put(
            "contested_action",
            "confirm the genuine holder of each contested graph so an anchor keeps it, and \
             exclude the node whose record you do not recognize (it used the exposed key); a \
             contested graph left unconfirmed shows its earlier record after the revocation \
             and needs `cluster assign-adoption`",
        );
    }
    if !gone.is_empty() {
        lines.put("wait_ms", EXCLUSION_WAIT.as_millis());
    }
    if mode == Mode::DryRun {
        if plan.state == KeyState::Revoked {
            lines.put("would", "change nothing: the key is revoked already");
            return Ok(lines.rerun_with_yes());
        }
        if !open.is_empty() {
            lines.put(
                "would",
                "refuse: every unconfirmed holder must be confirmed or stopped first",
            );
            lines.put(
                "next",
                "nothing was written; for each unconfirmed graph, check its holder yourself and \
                add --confirm <graph>=<holder>, or stop the holder with `cluster exclude \
                <holder>`; then run this command again",
            );
            return Ok(lines.0);
        }
        lines.put(
            "would",
            format!(
                "{}write {} anchor(s), then mark key {} revoked",
                if gone.is_empty() {
                    ""
                } else {
                    "wait until the stopped holders' deadlines have passed, then "
                },
                plan.to_anchor.len(),
                kid.0
            ),
        );
        return Ok(lines.rerun_with_yes());
    }
    // ADR 0047 decision 6: a stopped holder's deadline must have passed.
    // Its write role and leases were revoked before this command saw them
    // gone, so EXCLUSION_WAIT from now is past its deadline whatever its
    // clock did; then check that it is still stopped.
    if !gone.is_empty() {
        tokio::time::sleep(EXCLUSION_WAIT).await;
        for (_, holder) in &gone {
            if !operator.is_stopped(holder).await? {
                return Err(refused(format!(
                    "node {holder} is no longer stopped (its write role or a lease is back): \
                     confirm it with --confirm or exclude it again, then run this command again"
                )));
            }
        }
    }
    let (revoked, attempts) = rerun("revoke-key", || {
        operator.revoke_key(&node, &kid, &confirms, &stopped)
    })
    .await?;
    let anchored: Vec<&str> = revoked.anchored.iter().map(GraphId::as_str).collect();
    lines.put(
        "anchored",
        if anchored.is_empty() {
            "none".to_owned()
        } else {
            anchored.join(",")
        },
    );
    lines.put(
        if revoked.already {
            "already_revoked"
        } else {
            "revoked"
        },
        true,
    );
    lines.put("attempts", attempts);
    lines.put(
        "next",
        if gone.is_empty() {
            format!(
                "receipts signed with key {} no longer verify; the confirmed holders keep their \
                graphs. Delete the key's file wherever a copy exists",
                kid.0
            )
        } else {
            format!(
                "receipts signed with key {} no longer verify; the confirmed holders keep their \
                graphs. Move each stopped graph with `cluster assign-adoption <graph> <node>` \
                ({}). Delete the key's file wherever a copy exists",
                kid.0,
                pairs(gone)
            )
        },
    );
    Ok(lines.0)
}

/// The graphs the operator decided, by `--choose`, `--leave-out` and the
/// lines of the `--choices` file.
fn graph_choices(
    parsed: &Parsed<'_>,
    file: Option<&str>,
) -> Result<BTreeMap<GraphId, Option<ClusterNodeId>>, Fail> {
    let each = |flag: &str| parsed.values.get(flag).into_iter().flatten().copied();
    let mut words: Vec<(bool, &str)> = each("--choose").map(|word| (true, word)).collect();
    words.extend(each("--leave-out").map(|word| (false, word)));
    for (at, line) in file.unwrap_or_default().lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        words.push(match line.split_once(char::is_whitespace) {
            Some(("choose", word)) => (true, word.trim()),
            Some(("leave-out", word)) => (false, word.trim()),
            _ => {
                return Err(usage(format!(
                    "line {} of the --choices file is neither `choose <graph>=<node>` nor \
                     `leave-out <graph>`",
                    at + 1
                )));
            }
        });
    }
    let mut graphs = BTreeMap::new();
    for (choose, word) in words {
        let (graph, node) = if choose {
            let (graph, node) = word
                .rsplit_once('=')
                .ok_or_else(|| usage("--choose takes <graph>=<node>"))?;
            (graph, Some(node_id(node)?))
        } else {
            (word, None)
        };
        let graph = argument(GraphId::new(graph))?;
        if graphs.insert(graph.clone(), node).is_some() {
            return Err(usage(format!("graph {graph} is decided twice")));
        }
    }
    Ok(graphs)
}

/// What the operator says about the nodes and graphs of a rebuild.
fn rebuild_decisions(parsed: &Parsed<'_>, file: Option<&str>) -> Result<Decisions, Fail> {
    let nodes_of = |flag: &str| -> Result<BTreeSet<ClusterNodeId>, Fail> {
        parsed
            .values
            .get(flag)
            .into_iter()
            .flatten()
            .map(|node| node_id(node))
            .collect()
    };
    let nodes = parsed
        .required("--nodes")?
        .split(',')
        .map(|node| node_id(node.trim()))
        .collect::<Result<BTreeSet<_>, _>>()?;
    let without = nodes_of("--without")?;
    let disk_lost = nodes_of("--disk-lost")?;
    if parsed.switches.contains("--disks-intact") != disk_lost.is_empty() {
        return Err(usage(
            "say whether every node still has the data directory it had when etcd was lost: \
             pass --disks-intact, or --disk-lost <node> for each one that was lost and \
             replaced (an inventory cannot show it), and not both",
        ));
    }
    if !(without.is_empty() && disk_lost.is_empty())
        && !parsed.switches.contains("--accept-data-loss")
    {
        return Err(usage(
            "a node without its data may have held the newest copy of any graph, and no other \
             inventory can show it: pass --accept-data-loss to go on, and never start that \
             node on its old data again",
        ));
    }
    Ok(Decisions {
        nodes,
        without,
        disk_lost,
        graphs: graph_choices(parsed, file)?,
    })
}

/// Reads one text file named on the command line.
async fn read_text(path: &str) -> Result<String, Fail> {
    let file = PathBuf::from(path);
    let name = path.to_owned();
    Ok(blocking(move || {
        std::fs::read_to_string(file).map_err(|error| {
            ControlPlaneError::Invalid(format!("cannot read {name}: {}", error.kind()))
        })
    })
    .await??)
}

/// `rebuild-catalog`: ADR 0053 decisions 3 to 5.
async fn rebuild_catalog(env: Env<'_>, parsed: &Parsed<'_>) -> Done {
    let mode = parsed.confirmed("rebuild-catalog")?;
    let choices = match parsed.single("--choices")? {
        Some(path) => Some(read_text(path).await?),
        None => None,
    };
    let decisions = rebuild_decisions(parsed, choices.as_deref())?;
    let files = parsed.values.get("--inventory");
    let mut inventories = Vec::new();
    for path in files.into_iter().flatten() {
        let text = read_text(path).await?;
        inventories.push(
            NodeInventory::parse(&text).map_err(|error| refused(format!("{path}: {error}")))?,
        );
    }
    let plan = rebuild::plan(&inventories, &decisions)?;
    let mut lines = Lines::starting(mode);
    describe_plan(&mut lines, &plan);
    if !plan.undecided.is_empty() {
        lines.put(
            "next",
            "nothing was written; decide each undecided graph with --choose <graph>=<node> or \
             --leave-out <graph> (or in the --choices file), then run this command again",
        );
        return if mode == Mode::DryRun {
            Ok(lines.0)
        } else {
            Err(refused(format!(
                "{} graph(s) need your decision:\n{}",
                plan.undecided.len(),
                lines.0
            )))
        };
    }
    let connection = Connection::from_env(env).await?;
    connection.members(&connection.operator()?).await?;
    let tool = connection.probed().await?.upgrade()?;
    if mode == Mode::DryRun {
        lines.put("already_rebuilt", tool.rebuild_plan(&plan).await?);
        return Ok(lines.rerun_with_yes());
    }
    let done = tool.rebuild(&plan).await?;
    lines.put("keys_written", done.written);
    lines.put("already_rebuilt", done.already);
    lines.put(
        "next",
        "on each node, run `cluster repin <etcd-cluster-id> --yes` with the new etcd's cluster \
         ID (etcdctl endpoint status shows it), then start the nodes",
    );
    Ok(lines.0)
}

/// The lines that show a plan: the nodes, every graph with its owner, and
/// what is left to decide.
fn describe_plan(lines: &mut Lines, plan: &rebuild::Plan) {
    lines.put("old_etcd_cluster_id", plan.old_cluster);
    for (node, inventory) in &plan.nodes {
        let inventory = inventory.as_deref().unwrap_or("none: left out");
        lines.put("node", format!("{node} inventory {inventory}"));
    }
    for (graph, planned) in &plan.graphs {
        let entry = &planned.entry;
        lines.put(
            "graph",
            format!(
                "{graph} owner {} epoch {} position {} tenant {:?}{}",
                entry.owner,
                entry.epoch,
                planned.position,
                entry.tenant.name().unwrap_or_default(),
                if planned.by_operator {
                    " (your choice)"
                } else {
                    ""
                }
            ),
        );
    }
    for (graph, undecided) in &plan.undecided {
        lines.put("undecided", format!("{graph}: {}", undecided.reason));
        for copy in &undecided.copies {
            lines.put("  copy", copy);
        }
    }
    for graph in &plan.left_out {
        lines.put("left_out", graph);
    }
    for graph in &plan.without_files {
        lines.put("without_files", format!("{graph}: create it again"));
    }
    lines.put("graphs", plan.graphs.len());
    lines.put("undecided_graphs", plan.undecided.len());
    lines.put("plan_digest", plan.digest());
    lines.put("catalog_digest", catalog_digest(plan));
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
                        "{step} was not decided after {RERUNS} attempts ({})",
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

/// `generate-key <path>` (on the blocking pool, see [`blocking`]): writes a new Ed25519 key pair (PKCS #8 v2, DER)
/// to the new file `path`, readable by its owner only on Unix, and prints
/// its public key and key id, never the private key. Never replaces a file:
/// a key in use is retired by rotation, not overwritten.
fn generate_key(path: &Path) -> Done {
    use ring::signature::{Ed25519KeyPair, KeyPair};
    if path.exists() {
        return Err(refused(format!(
            "{} exists: generate-key never replaces a key file; choose a new path or move \
             the old file away yourself",
            path.display()
        )));
    }
    let rng = ring::rand::SystemRandom::new();
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).map_err(|_| {
        ControlPlaneError::Unavailable("the system random source failed".to_owned())
    })?;
    let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref())
        .map_err(|_| refused("the new key does not parse"))?;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path).map_err(|error| {
        refused(format!(
            "cannot create {}: {}",
            path.display(),
            error.kind()
        ))
    })?;
    file.write_all(pkcs8.as_ref())
        .and_then(|()| file.sync_all())
        .map_err(|error| refused(format!("cannot write {}: {}", path.display(), error.kind())))?;
    let public = pair.public_key().as_ref();
    let mut lines = Lines::default();
    lines.put("private_key_file", path.display());
    lines.put("public_key", hex_encode(public));
    lines.put("kid", kid_of(public).0);
    lines.put(
        "next",
        "give the public key to `cluster provision --public-key` and the file to the node \
         (KNOTREL_CLUSTER_SIGNING_KEY_FILE)",
    );
    Ok(lines.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(
        args: &[&str],
        env: &(dyn Fn(&str) -> Option<String> + Sync),
    ) -> Result<String, OperatorCommandError> {
        let args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
        let mut out = Vec::new();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(run_operator_command(&args, env, &mut out))?;
        Ok(String::from_utf8(out).unwrap())
    }

    fn failure(result: Result<String, OperatorCommandError>, kind: OperatorErrorKind) -> String {
        match result {
            Err(error) if error.kind() == kind => error.to_string(),
            other => panic!("expected {kind:?}, got {other:?}"),
        }
    }

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "knotrel-cli-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn help_and_command_line_errors() {
        let none = |_: &str| None;
        let help = run(&["help"], &none).unwrap();
        assert!(help.contains("upgrade-layout run"));
        assert!(help.contains("revoke-key <node> <kid> [--confirm <graph>=<holder>]"));
        assert!(help.contains("Experimental in 1.8.0"));
        assert!(help.contains("exit status: 0 done, 1 refused, 2 wrong command line"));
        assert_eq!(run(&[], &none).unwrap(), help);
        let key = "ab".repeat(32);
        let node = format!("n1={key}");
        for (args, expected) in [
            (&["frobnicate"][..], "unknown command: frobnicate"),
            (&["--yes"], "a command comes before any option"),
            (&["upgrade-layout"], "needs a step"),
            (&["upgrade-layout", "jump"], "unknown upgrade-layout step"),
            (&["upgrade-layout", "run", "--node"], "--node needs a value"),
            (
                &["upgrade-layout", "run", "stray"],
                "expected 0 argument(s)",
            ),
            (
                &["upgrade-layout", "abort", "--force"],
                "unknown option (word 1 after the command); the options here are: --yes, \
                 --dry-run",
            ),
            (
                &["upgrade-layout", "prepare", "--yes"],
                "--node <id>=<public key hex> is required",
            ),
            (
                &["upgrade-layout", "prepare", "--node", "n1"],
                "--node takes <id>=<public key hex>",
            ),
            (
                &["upgrade-layout", "prepare", "--node", "n1=abcd", "--yes"],
                "32 bytes",
            ),
            (
                &["upgrade-layout", "run", "--node", &node, "--yes"],
                "--backup-digest is required",
            ),
            (
                &[
                    "upgrade-layout",
                    "finalize",
                    "--backup-digest",
                    "ABC",
                    "--yes",
                ],
                "not a digest",
            ),
            (&["provision", "n1"], "--password-file is required"),
            (&["provision"], "expected 1 argument(s)"),
            (&["assign-adoption", "g"], "expected 2 argument(s)"),
            (&["assign-promotion", "g"], "expected 2 argument(s)"),
            (&["exclude", "n1", "n2", "--yes"], "expected 1 argument(s)"),
            (&["generate-key"], "expected 1 argument(s)"),
            (&["list-keys"], "expected 1 argument(s)"),
            (&["list-keys", "n1", "--yes"], "unknown option"),
            (&["retire-key", "n1"], "expected 2 argument(s)"),
            (
                &["retire-key", "n1", "XYZ", "--yes"],
                "a key id is 32 lowercase hexadecimal",
            ),
            (
                &["retire-key", "n1", "0123456789abcdef0123456789abcdef"],
                "retire-key changes the cluster: pass --yes",
            ),
            (
                &[
                    "revoke-key",
                    "n1",
                    "0123456789abcdef0123456789abcdef",
                    "--confirm",
                    "g",
                    "--yes",
                ],
                "--confirm takes <graph>=<holder>",
            ),
            (
                &["revoke-key", "n1", "0123456789abcdef0123456789abcdef"],
                "revoke-key changes the cluster: pass --yes",
            ),
            (
                &["rebuild-catalog", "--nodes", "n1"],
                "rebuild-catalog changes the cluster: pass --yes",
            ),
            (&["rebuild-catalog", "--yes"], "--nodes is required"),
            (
                &["rebuild-catalog", "--nodes", "n1", "--yes"],
                "pass --disks-intact, or --disk-lost",
            ),
            (
                &[
                    "rebuild-catalog",
                    "--nodes",
                    "n1",
                    "--disks-intact",
                    "--disk-lost",
                    "n1",
                    "--yes",
                ],
                "and not both",
            ),
            (
                &[
                    "rebuild-catalog",
                    "--nodes",
                    "n1",
                    "--disk-lost",
                    "n1",
                    "--yes",
                ],
                "pass --accept-data-loss",
            ),
            (
                &[
                    "rebuild-catalog",
                    "--nodes",
                    "n1,n2",
                    "--disks-intact",
                    "--without",
                    "n2",
                    "--yes",
                ],
                "pass --accept-data-loss",
            ),
            (
                &[
                    "rebuild-catalog",
                    "--nodes",
                    "n1",
                    "--disks-intact",
                    "--choose",
                    "g1=n1",
                    "--leave-out",
                    "g1",
                    "--yes",
                ],
                "graph g1 is decided twice",
            ),
            (&["help", "me"], "expected 0 argument(s)"),
        ] {
            let text = failure(run(args, &none), OperatorErrorKind::Usage);
            let expected = expected.replace("not a digest", "takes a digest");
            assert!(text.contains(&expected), "{args:?}: {text}");
            assert!(text.ends_with(SEE_HELP), "{args:?}");
        }
    }

    #[test]
    fn a_change_needs_yes_or_a_dry_run_before_anything_is_read() {
        let none = |_: &str| None;
        let key = "ab".repeat(32);
        let node = format!("n1={key}");
        let digest = "0".repeat(64);
        for args in [
            &["exclude", "n1"][..],
            &["assign-adoption", "g1", "n3"],
            &["assign-promotion", "g1", "n3", "--accept-data-loss"],
            &["upgrade-layout", "prepare", "--node", &node],
            &[
                "upgrade-layout",
                "run",
                "--node",
                &node,
                "--backup-digest",
                &digest,
            ],
            &["upgrade-layout", "abort"],
            &["upgrade-layout", "finalize", "--backup-digest", &digest],
            &["upgrade-layout", "rollback"],
        ] {
            let text = failure(run(args, &none), OperatorErrorKind::Usage);
            assert!(
                text.contains("pass --yes to go ahead, or --dry-run"),
                "{args:?}: {text}"
            );
            let mut both = args.to_vec();
            both.extend(["--yes", "--dry-run"]);
            let text = failure(run(&both, &none), OperatorErrorKind::Usage);
            assert!(text.contains("not both"), "{args:?}: {text}");
            // With the confirmation, the environment comes next: nothing
            // connects without it.
            let mut yes = args.to_vec();
            yes.push("--yes");
            let text = failure(run(&yes, &none), OperatorErrorKind::Refused);
            assert!(
                text.contains("KNOTREL_OPERATOR_ETCD_CERT_FILE is not set"),
                "{text}"
            );
        }
        // Read-only and additive commands take no --yes.
        for args in [
            &["upgrade-layout", "status", "--yes"][..],
            &["init", "--yes"],
            &["provision", "n1", "--password-file", "p", "--yes"],
            &["generate-key", "k", "--dry-run"],
        ] {
            let text = failure(run(args, &none), OperatorErrorKind::Usage);
            assert!(text.contains("unknown option"), "{args:?}: {text}");
        }
    }

    /// The environment of a node, with the operator's settings added by
    /// `operator`.
    fn settings(operator: &[(&str, &str)]) -> BTreeMap<String, String> {
        let mut all: BTreeMap<String, String> = [
            ("KNOTREL_CLUSTER_ETCD_ENDPOINTS", "https://127.0.0.1:1"),
            ("KNOTREL_CLUSTER_ETCD_CA_FILE", "/etc/knotrel/ca.pem"),
            ("KNOTREL_CLUSTER_ETCD_CERT_FILE", "/etc/knotrel/node.pem"),
            ("KNOTREL_CLUSTER_ETCD_KEY_FILE", "/etc/knotrel/node-key.pem"),
            (
                "KNOTREL_CLUSTER_ETCD_PASSWORD_FILE",
                "/etc/knotrel/node-password",
            ),
            ("KNOTREL_CLUSTER_NODE_ID", "n1"),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
        for (name, value) in operator {
            all.insert((*name).to_owned(), (*value).to_owned());
        }
        all
    }

    #[test]
    fn the_operator_never_uses_a_nodes_credentials() {
        let operator = [
            (
                "KNOTREL_OPERATOR_ETCD_CERT_FILE",
                "/etc/knotrel/operator.pem",
            ),
            (
                "KNOTREL_OPERATOR_ETCD_KEY_FILE",
                "/etc/knotrel/operator-key.pem",
            ),
            (
                "KNOTREL_OPERATOR_ETCD_PASSWORD_FILE",
                "/etc/knotrel/root-password",
            ),
        ];
        let status = ["upgrade-layout", "status"];
        // A node's environment alone: refused, naming the node's variable.
        let node = settings(&[]);
        let text = failure(
            run(&status, &|name: &str| node.get(name).cloned()),
            OperatorErrorKind::Refused,
        );
        assert!(
            text.contains("KNOTREL_OPERATOR_ETCD_CERT_FILE is not set: the operator commands never use a node's credentials (KNOTREL_CLUSTER_ETCD_CERT_FILE)"),
            "{text}"
        );
        // Each operator credential missing in turn, or naming the node's file.
        for (at, (name, _)) in operator.iter().enumerate() {
            let mut partial: Vec<(&str, &str)> = operator.to_vec();
            partial.remove(at);
            let env = settings(&partial);
            let text = failure(
                run(&status, &|n: &str| env.get(n).cloned()),
                OperatorErrorKind::Refused,
            );
            assert!(text.contains(&format!("{name} is not set")), "{text}");
            assert!(text.contains("never use a node's credentials"), "{text}");
            let node_file = node[&name.replace("OPERATOR", "CLUSTER")].clone();
            let mut shared: Vec<(&str, &str)> = operator.to_vec();
            shared[at].1 = &node_file;
            let env = settings(&shared);
            let text = failure(
                run(&status, &|n: &str| env.get(n).cloned()),
                OperatorErrorKind::Refused,
            );
            assert!(
                text.contains(&format!("{name} names the same file as")),
                "{text}"
            );
        }
        // The node's etcd user as the operator's.
        let mut as_node = operator.to_vec();
        as_node.push(("KNOTREL_OPERATOR_ETCD_USER", "n1"));
        let env = settings(&as_node);
        let text = failure(
            run(&status, &|n: &str| env.get(n).cloned()),
            OperatorErrorKind::Refused,
        );
        assert!(text.contains("is node n1's etcd user"), "{text}");
        // The operator's own settings pass these checks (and then fail on
        // the missing certificate files, not on a node's settings).
        let env = settings(&operator);
        let text = failure(
            run(&status, &|n: &str| env.get(n).cloned()),
            OperatorErrorKind::Refused,
        );
        assert!(!text.contains("KNOTREL_OPERATOR"), "{text}");
        assert!(!text.contains("node"), "{text}");
        let ops = settings(&[
            operator[0],
            operator[1],
            operator[2],
            ("KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS", "0"),
        ]);
        let text = failure(
            run(&status, &|n: &str| ops.get(n).cloned()),
            OperatorErrorKind::Refused,
        );
        assert!(text.contains("integer of at least 8"), "{text}");
    }

    #[test]
    fn no_secret_reaches_the_output_or_an_error() {
        const SENTINEL: &str = "SENTINEL-c0ffee-secret";
        let dir = scratch("secret");
        let password = dir.join("password");
        std::fs::write(&password, format!("{SENTINEL}\n")).unwrap();
        let not_utf8 = dir.join("binary");
        std::fs::write(&not_utf8, [0xff, 0xfe, b'S', b'E']).unwrap();
        let sentinel_hex = hex_encode(SENTINEL.as_bytes());
        let password_text = password.to_str().unwrap();
        let env = settings(&[
            ("KNOTREL_OPERATOR_ETCD_CERT_FILE", password_text),
            ("KNOTREL_OPERATOR_ETCD_KEY_FILE", password_text),
            ("KNOTREL_OPERATOR_ETCD_PASSWORD_FILE", password_text),
        ]);
        let lookup = |name: &str| env.get(name).cloned();
        for args in [
            &["provision", "n2", "--password-file", password_text][..],
            &[
                "provision",
                "n2",
                "--password-file",
                password_text,
                "--dry-run",
            ],
            &[
                "provision",
                "n2",
                "--password-file",
                not_utf8.to_str().unwrap(),
            ],
            &[
                "provision",
                "n2",
                "--password-file",
                password_text,
                "--public-key",
                &sentinel_hex,
            ],
            &[
                "provision",
                "n2",
                SENTINEL,
                "--password-file",
                password_text,
            ],
            &["provision", "n2", "--password", SENTINEL],
            &["exclude", SENTINEL, "--yes"],
            &["upgrade-layout", "status"],
            &[
                "upgrade-layout",
                "run",
                "--node",
                &format!("n1={sentinel_hex}"),
                "--yes",
            ],
            &[
                "upgrade-layout",
                "finalize",
                "--backup-digest",
                SENTINEL,
                "--yes",
            ],
            &["generate-key", password_text],
        ] {
            let outcome = run(args, &lookup);
            let shown = match &outcome {
                Ok(text) => text.clone(),
                Err(error) => format!("{error} {error:?}"),
            };
            assert!(!shown.contains(SENTINEL), "{args:?}: {shown}");
            assert!(!shown.contains(&sentinel_hex), "{args:?}: {shown}");
            assert!(outcome.is_err(), "{args:?}");
        }
        assert_eq!(
            std::fs::read_to_string(&password).unwrap(),
            format!("{SENTINEL}\n"),
            "generate-key kept the existing file"
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn failures_map_to_their_exit_status() {
        let cases = [
            (Fail::Usage("bad".to_owned()), OperatorErrorKind::Usage, 2),
            (
                Fail::Plane(ControlPlaneError::Invalid("no".to_owned())),
                OperatorErrorKind::Refused,
                1,
            ),
            (
                Fail::Plane(ControlPlaneError::Unavailable("down".to_owned())),
                OperatorErrorKind::Undecided,
                3,
            ),
            (
                Fail::Plane(ControlPlaneError::OutcomeUnknown("lost".to_owned())),
                OperatorErrorKind::Undecided,
                3,
            ),
        ];
        for (fail, kind, code) in cases {
            let error = OperatorCommandError::from(fail);
            assert_eq!(error.kind(), kind);
            assert_eq!(error.exit_code(), code);
            if kind == OperatorErrorKind::Undecided {
                assert!(
                    error
                        .to_string()
                        .ends_with("the command is idempotent, run it again")
                );
            }
        }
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
                if m.contains("after 5 attempts")),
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
        let dir = scratch("generate-key");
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
        // Nothing of the private key is printed: in PKCS #8 v2 (RFC 8410
        // section 7) the 32-byte seed follows a 16-byte header; the public
        // key ends the file.
        assert!(!text.contains(&hex_encode(&pkcs8[16..48])));
        assert!(!text.contains(&hex_encode(&pkcs8)));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let again = failure(
            run(&["generate-key", path.to_str().unwrap()], &none),
            OperatorErrorKind::Refused,
        );
        assert!(again.contains("never replaces a key file"), "{again}");
        assert_eq!(std::fs::read(&path).unwrap(), pkcs8);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_password_file_loses_only_its_final_line_break() {
        let dir = scratch("password");
        let path = dir.join("password");
        std::fs::write(&path, "s3cret\n").unwrap();
        assert_eq!(read_password(&path).unwrap(), "s3cret");
        std::fs::write(&path, "\n").unwrap();
        assert!(read_password(&path).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
