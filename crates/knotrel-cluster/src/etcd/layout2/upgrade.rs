//! The data upgrade from control-plane layout 1 to layout 2, and its
//! rollback ([ADR 0037](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0037-per-node-write-isolation.md)
//! decision 9; #409, W4).
//!
//! The upgrade is offline: every node is stopped, and the tool runs as
//! etcd's root user. It never revokes a node's lease: it refuses to go on
//! while any key under the prefix is attached to one.
//!
//! # The mapping
//!
//! A layout-1 catalog entry for graph g, owned by x at epoch E, becomes:
//! - x's creation mark `n/x/created/g`;
//! - x's record `n/x/graphs/g`, holding, at epoch E, received at epoch 0,
//!   with the entry's tenant, record, state and creation time.
//!
//! The reader rule (ADR 0045 decision 2) justifies that record by creation:
//! it is the only mark of g. The model of the #409 gate reaches exactly
//! this state when x creates g and claims it E times, since every claim
//! takes the next epoch and keeps the received epoch at 0
//! (`ops::prepare_with`, the holder's own update). So the upgraded store is
//! one the gate's simulation reaches, and needs no operator record and no
//! receipt. Each tenant's count is split by owner (`n/x/tenants/<t>` holds
//! the graphs x owns), creation entries go with their graph's owner, and a
//! node's reservations for its unconfirmed creations move to
//! `n/x/reservations`. The node list `admin/members`, the signing keys
//! `admin/keys/<x>/<kid>` and the layout record `admin/layout` complete the
//! store.
//!
//! # The order
//!
//! ADR 0037 decision 9, with the node roles frozen first:
//!
//! 1. **Stopped.** No key under the prefix is attached to a lease: no
//!    registration, no claim.
//! 2. **Frozen.** The tool writes its state record `admin/upgrade` (stage
//!    `frozen`, the layout identifier, the node list) and revokes the
//!    layout-1 write roles of ADR 0035 (`knotrel-write`, `knotrel-node-<x>`)
//!    from every node user. From then on no node can change layout 1, and it
//!    is checked again: still no leased key.
//! 3. **Integrity check and manifest.** Layout 1 must hold no claim,
//!    registration, migration, token, move or drain; every index key must
//!    name a graph of its tenant and every graph must have one; every
//!    tenant count must equal the number of its graphs; every owner must be
//!    a listed node; no key may be unknown or undecodable. The manifest
//!    lists every graph, tenant and reservation; its digest is printed.
//! 4. **Verified backup.** [`Upgrade::prepare`] returns the digest of the
//!    layout-1 keys (every key under the prefix but the layout-2 ones and
//!    the tool's state record). The operator restores the snapshot into a
//!    throwaway member and computes the same digest there
//!    ([`layout1_digest`]); [`Upgrade::upgrade`] starts only when given the
//!    live digest. Frozen layout-1 keys do not change, so the digest holds
//!    across an interrupted run.
//! 5. **Rewrite**, in transactions of at most `--max-txn-ops − 2` puts,
//!    each comparing every key it writes as absent, `admin/layout` as
//!    absent and the state record unchanged. A layout-2 key already present
//!    must equal what the tool would write; any other is a mixed layout,
//!    refused.
//! 6. **Verification before the switch.** The tool reads layout 2 back
//!    with the model's reader (`layout2::materialize`): every graph,
//!    tenant and reservation must equal the manifest, and no claim,
//!    migration, move, drain or registration may appear.
//! 7. **The switch.** `admin/layout` (version 2) is written last, in a
//!    transaction that compares it absent, the state record and the node
//!    list; the state becomes `switched`. The verification runs again.
//! 8. **Roles**, once `TTL × (1 + ρ)` has passed since the tool first saw
//!    no leased key after the freeze: role `knotrel-node-<x>` is pointed
//!    from `nodes/<x>` to `n/<x>/` (read-write) and granted with
//!    `knotrel-read`. The state becomes `live`; only then can nodes write.
//! 9. **Finalize** ([`Upgrade::finalize`]), after the operator's
//!    observation period and a second verified backup: the layout-1 keys and
//!    the role `knotrel-write` are deleted, then the state record.
//!
//! # Why no node serves across the upgrade
//!
//! The gate's P1a, P1b and P1c concern nodes that serve. During the
//! procedure none can:
//! - before the switch no node holds a claim (no leased key), and the
//!   frozen roles let none take one or register;
//! - a node that held a lease before the freeze stops serving by its local
//!   deadline, at most `TTL × (1 + ρ)` after its last renewal (ADR 0026,
//!   gate section 1, P1c); the roles of step 8 wait that long after the
//!   tool saw no leased key, so no layout-2 node starts while a layout-1
//!   node may still serve;
//! - the tool revokes no lease, so it opens no revocation interval.
//!
//! Every graph keeps its owner and epoch, and holds no claim. A node's first
//! layout-2 claim takes epoch E + 1, above every epoch served under layout
//! 1, so P1a's "no acknowledgement at e after another node served at e or
//! above" and P2 hold across the switch; after it, the gate's results apply
//! to a store the model reaches.
//!
//! # Interruption and re-runs
//!
//! Every step is idempotent and keyed on the state record and on
//! `admin/layout`, so a run stopped anywhere, or whose answers were lost,
//! is run again with the same input:
//!
//! | `admin/layout` | `admin/upgrade` | [`Upgrade::upgrade`] does |
//! | --- | --- | --- |
//! | absent | absent, no layout-2 key | starts |
//! | absent | absent, layout-2 keys | refuses: mixed layout |
//! | absent | `frozen` | continues the rewrite (same node list required) |
//! | absent | `aborting`, `rolling_back` | refuses: finish that operation |
//! | version 2 | `switched` | verifies again, then the roles |
//! | version 2 | `live`, or absent | nothing: already layout 2 |
//! | version 2 | `finalizing` | refuses: finish the finalization |
//! | another version, or undecodable | any | refuses: unknown layout |
//!
//! [`Upgrade::abort`] undoes an upgrade before its switch: it removes the
//! layout-2 keys and gives the layout-1 roles back.
//!
//! # Rollback
//!
//! [`Upgrade::rollback`], before finalization, is the same procedure in
//! reverse, without a snapshot restore (which would lose graphs created
//! since and lower epochs nodes have seen): freeze the layout-2 roles,
//! check that no key is leased, rebuild layout 1 from layout 2's logical
//! view (refused while a claim, migration, move, drain or contested graph
//! remains), verify it against that view, delete `admin/layout`, delete the
//! layout-2 keys, and give the ADR 0035 roles back after the same wait.
//!
//! # Cost
//!
//! Every step reads the whole prefix once or twice (`O(K)` for K keys);
//! the rewrite sends `O(G / max-txn-ops)` transactions for G graphs, and
//! the verification runs the model's reader over the whole store
//! (`O(G · N)` for N nodes, as `layout2::materialize`).

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use ring::digest::{Context, SHA256};
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{Value as Json, json};

use crate::error::ControlPlaneError;
use crate::etcd::codec::{self as l1, Key};
use crate::etcd::transport::Failure;
use crate::etcd::{Kv, MAX_ATTEMPTS, base64_encode, committed, prefix_end};
use crate::ids::{ClusterNodeId, Epoch, GraphId, TenantId};
use crate::layout2::ops;
use crate::layout2::reader::{Current, Reader};
use crate::layout2::values::{
    KeyState, LAYOUT_KEY, Phase, Record, TenantVal, Value, graph_key, kid_of, mark_key,
    reservations_key, signing_key_key, tenant_key,
};
use crate::layout2::{self, Logical};
use crate::model::{CatalogEntry, CreationEntry, GraphState, Reservation};
use crate::plane::ControlPlaneResult;
use crate::rules::TenantState;

use super::operator::{READ_ROLE, node_role};
use super::{Store, codec};

pub(crate) mod rebuild;

/// The tool's state record, written only by root.
pub(crate) const UPGRADE_NAME: &str = "admin/upgrade";

/// The shared layout-1 write role of ADR 0035 decision 3.
pub(crate) const WRITE_ROLE: &str = "knotrel-write";

/// How many keys one range call returns at most.
const PAGE: usize = 1000;

/// How many problems a refusal lists before it counts the rest.
const SHOWN: usize = 12;

/// The domain tag of the layout-1 digest.
const LAYOUT1_DOMAIN: &[u8] = b"knotrel/v1/layout1-keys";

/// The domain tag of the manifest digest.
const MANIFEST_DOMAIN: &[u8] = b"knotrel/v1/layout-manifest";

/// The families of layout-1 keys the rollback rewrites.
const LAYOUT1_DATA: [&str; 4] = ["graphs/", "index/", "tenants/", "reservations/"];

/// Every family of layout-1 keys, deleted by the finalization.
const LAYOUT1_FAMILIES: [&str; 10] = [
    "graphs/",
    "index/",
    "tenants/",
    "reservations/",
    "claims/",
    "migrations/",
    "tokens/",
    "moves/",
    "drains/",
    "nodes/",
];

/// The name prefixes of layout-2 data the abort and the rollback delete.
const LAYOUT2_RANGES: [&str; 3] = ["n/", "admin/keys/", "admin/operator/"];

// ----- Inputs and results -------------------------------------------------------

/// A node of the upgraded cluster: its etcd user (named after it) and the
/// public key of its handover-receipt signing key (ADR 0045 decision 3),
/// registered as `active`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NodeKey {
    pub(crate) node: ClusterNodeId,
    /// The 32-byte Ed25519 public key.
    pub(crate) public_key: Vec<u8>,
}

/// What [`Upgrade::prepare`] found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Prepared {
    /// The SHA-256 of the layout-1 keys: the verified backup must give the
    /// same ([`layout1_digest`]), and [`Upgrade::upgrade`] requires it.
    pub(crate) backup_digest: String,
    /// The SHA-256 of the manifest, to compare with the upgrade's.
    pub(crate) manifest_digest: String,
    /// The graphs in the manifest.
    pub(crate) graphs: usize,
    /// The layout identifier the upgrade will write.
    pub(crate) layout_id: u64,
}

/// What [`Upgrade::upgrade`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Upgraded {
    /// The SHA-256 of the manifest, verified against layout 2.
    pub(crate) manifest_digest: String,
    /// The graphs upgraded.
    pub(crate) graphs: usize,
    /// The layout-2 keys this run wrote (0 on a run that found them all).
    pub(crate) written: usize,
    /// The layout identifier in `admin/layout`.
    pub(crate) layout_id: u64,
    /// The run found the upgrade complete and changed nothing.
    pub(crate) already: bool,
}

/// What [`Upgrade::rollback`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct RolledBack {
    /// The SHA-256 of the manifest of layout 2, which layout 1 now equals.
    pub(crate) manifest_digest: String,
    /// The graphs written back.
    pub(crate) graphs: usize,
    /// Graphs with layout-2 keys but no justified record, which layout 1
    /// does not keep.
    pub(crate) dropped: Vec<GraphId>,
    /// Layout 1 was in force with no upgrade recorded: nothing was done,
    /// and the other fields are empty.
    pub(crate) already: bool,
}

/// What [`Upgrade::check_fresh`] found: where `cluster init` may set up
/// layout 2.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fresh {
    /// Nothing under the prefix: set up layout 2 with this new identifier.
    Empty(u64),
    /// Layout 2 is already in force with this identifier: setting it up
    /// again completes a setup that was interrupted, and changes nothing
    /// else.
    Layout2(u64),
}

/// A step of the upgrade that [`Upgrade::plan`] checks without running it.
#[derive(Clone, Copy, Debug)]
pub(crate) enum PlanStep<'a> {
    /// [`Upgrade::prepare`] with these nodes.
    Prepare(&'a [NodeKey]),
    /// [`Upgrade::upgrade`] with these nodes and backup digest.
    Run(&'a [NodeKey], &'a str),
    /// [`Upgrade::abort`].
    Abort,
    /// [`Upgrade::finalize`] with this backup digest.
    Finalize(&'a str),
    /// [`Upgrade::rollback`].
    Rollback,
}

/// Where the cluster stands, as [`Upgrade::status`] reads it.
#[derive(Clone, Debug)]
pub(crate) struct Status {
    /// The revision of the read.
    pub(crate) revision: u64,
    /// The layout version in force, or why it is not known.
    pub(crate) version: Result<u64, String>,
    /// The layout id of `admin/layout`, when it decodes.
    pub(crate) layout_id: Option<u64>,
    /// The state record, when an operation is under way or done.
    pub(crate) state: Option<UpgradeState>,
    /// Graphs in the layout-1 catalog.
    pub(crate) layout1_graphs: usize,
    /// Layout-2 keys.
    pub(crate) layout2_keys: usize,
    /// Keys attached to a lease (nodes still running).
    pub(crate) leased: usize,
    /// The digest of the layout-1 keys, as the backup must give it.
    pub(crate) layout1_digest: String,
}

// ----- The manifest -------------------------------------------------------------

/// A tenant's count and creation entries, the entries in a canonical order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TenantManifest {
    pub(crate) graphs: u64,
    pub(crate) creations: Vec<CreationEntry>,
}

impl TenantManifest {
    fn of(state: &TenantState) -> Self {
        let mut creations = state.creations.clone();
        creations.sort_by(|a, b| {
            (
                a.key.as_str(),
                a.graph.as_str(),
                a.created_at_ms,
                a.digest.as_bytes(),
            )
                .cmp(&(
                    b.key.as_str(),
                    b.graph.as_str(),
                    b.created_at_ms,
                    b.digest.as_bytes(),
                ))
        });
        creations.dedup();
        Self {
            graphs: state.graphs,
            creations,
        }
    }
}

/// The control plane's state as the upgrade carries it over: every graph,
/// every tenant and every reservation that counts (ADR 0037 decision 9,
/// step 3). Equal manifests mean equal logical control planes, apart from
/// what the upgrade requires absent (claims, registrations, migrations,
/// moves, drains).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Manifest {
    pub(crate) graphs: BTreeMap<GraphId, CatalogEntry>,
    pub(crate) tenants: BTreeMap<TenantId, TenantManifest>,
    /// Per node, its reservations for creations it owns in state `Loading`
    /// (the ones that count), in graph order.
    pub(crate) reservations: BTreeMap<ClusterNodeId, Vec<Reservation>>,
}

fn put_text(context: &mut Context, text: &str) {
    let length = u32::try_from(text.len()).expect("control-plane text fits in 4 GiB");
    context.update(&length.to_be_bytes());
    context.update(text.as_bytes());
}

fn put_tenant(context: &mut Context, tenant: &TenantId) {
    match tenant.name() {
        None => context.update(&[0]),
        Some(name) => {
            context.update(&[1]);
            put_text(context, name);
        }
    }
}

fn state_name(state: GraphState) -> &'static str {
    match state {
        GraphState::Loading => "loading",
        GraphState::Active => "active",
        GraphState::Deleting => "deleting",
    }
}

fn hex(bytes: &[u8]) -> String {
    l1::hex(bytes)
}

impl Manifest {
    /// The SHA-256 of a canonical encoding: fields in a fixed order,
    /// integers as unsigned 64-bit big-endian, text as a 32-bit big-endian
    /// length and its UTF-8 bytes.
    pub(crate) fn digest(&self) -> String {
        let mut c = Context::new(&SHA256);
        c.update(MANIFEST_DOMAIN);
        c.update(&(self.graphs.len() as u64).to_be_bytes());
        for entry in self.graphs.values() {
            put_text(&mut c, entry.graph.as_str());
            put_tenant(&mut c, &entry.tenant);
            put_text(&mut c, &entry.record);
            put_text(&mut c, entry.owner.as_str());
            c.update(&entry.epoch.get().to_be_bytes());
            put_text(&mut c, state_name(entry.state));
            c.update(&entry.created_at_ms.to_be_bytes());
        }
        c.update(&(self.tenants.len() as u64).to_be_bytes());
        for (tenant, state) in &self.tenants {
            put_tenant(&mut c, tenant);
            c.update(&state.graphs.to_be_bytes());
            c.update(&(state.creations.len() as u64).to_be_bytes());
            for entry in &state.creations {
                put_text(&mut c, entry.key.as_str());
                c.update(entry.digest.as_bytes());
                put_text(&mut c, entry.graph.as_str());
                c.update(&entry.created_at_ms.to_be_bytes());
            }
        }
        c.update(&(self.reservations.len() as u64).to_be_bytes());
        for (node, list) in &self.reservations {
            put_text(&mut c, node.as_str());
            c.update(&(list.len() as u64).to_be_bytes());
            for reservation in list {
                put_text(&mut c, reservation.graph.as_str());
                put_tenant(&mut c, &reservation.tenant);
                c.update(&reservation.bytes.to_be_bytes());
                c.update(&reservation.created_at_ms.to_be_bytes());
            }
        }
        hex(c.finish().as_ref())
    }

    /// The first differences from `other`, for a refusal.
    fn differences(&self, other: &Self) -> Vec<String> {
        let mut out = Vec::new();
        for g in self.graphs.keys().chain(other.graphs.keys()) {
            let (a, b) = (self.graphs.get(g), other.graphs.get(g));
            if a != b
                && !out
                    .iter()
                    .any(|d: &String| d.starts_with(&format!("graph {g}:")))
            {
                out.push(format!("graph {g}: expected {a:?}, found {b:?}"));
            }
        }
        for t in self.tenants.keys().chain(other.tenants.keys()) {
            let (a, b) = (self.tenants.get(t), other.tenants.get(t));
            if a != b {
                out.push(format!("tenant {t:?}: expected {a:?}, found {b:?}"));
            }
        }
        for x in self.reservations.keys().chain(other.reservations.keys()) {
            let (a, b) = (self.reservations.get(x), other.reservations.get(x));
            if a != b {
                out.push(format!("reservations of {x}: expected {a:?}, found {b:?}"));
            }
        }
        out.dedup();
        out
    }

    /// The manifest of a logical control plane (layout 2's, as the model's
    /// reader derives it).
    fn of_logical(logical: &Logical) -> Self {
        Self {
            graphs: logical
                .graphs
                .iter()
                .map(|(g, entry)| (g.clone(), entry.value.clone()))
                .collect(),
            tenants: logical
                .tenants
                .iter()
                .map(|(t, state)| (t.clone(), TenantManifest::of(state)))
                .collect(),
            reservations: logical
                .reservations
                .iter()
                .map(|(x, list)| (x.clone(), sorted(list.clone())))
                .collect(),
        }
    }
}

fn sorted(mut list: Vec<Reservation>) -> Vec<Reservation> {
    list.sort_by(|a, b| a.graph.cmp(&b.graph));
    list
}

/// A step that ends with no upgrade recorded, on the layout it leaves in
/// force, found with no upgrade recorded: the step is done, or was never
/// needed, and the two look the same. `Ok` when nothing contradicts that
/// (no key of the other layout left), so a rerun after a lost answer
/// finishes with status 0. Refused when keys of the other layout remain
/// without a record, which no completed step leaves. Cost: O(1).
fn nothing_in_progress(read: &Read, version: u64) -> ControlPlaneResult<()> {
    let leftover: Vec<String> = if version == 1 {
        read.l2.keys().cloned().collect()
    } else {
        read.l1_data
            .keys()
            .chain(read.in_flight.iter())
            .cloned()
            .collect()
    };
    if leftover.is_empty() {
        Ok(())
    } else {
        Err(refusal(
            &format!(
                "mixed layout: layout {version} is in force with no upgrade in progress, but keys \
                 of the other layout remain"
            ),
            &leftover,
        ))
    }
}

/// A refusal that lists `problems`, the first [`SHOWN`] of them.
fn refusal(what: &str, problems: &[String]) -> ControlPlaneError {
    let mut text = format!("{what}: ");
    text.push_str(
        &problems
            .iter()
            .take(SHOWN)
            .cloned()
            .collect::<Vec<_>>()
            .join("; "),
    );
    if problems.len() > SHOWN {
        text.push_str(&format!("; and {} more", problems.len() - SHOWN));
    }
    ControlPlaneError::Invalid(text)
}

// ----- The state record ---------------------------------------------------------

/// Where an upgrade, an abort, a rollback or a finalization stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stage {
    /// Layout 1 is frozen; the rewrite may be under way.
    Frozen,
    /// `admin/layout` is written; the layout-2 roles may not be.
    Switched,
    /// Layout 2 is in force with its roles; layout-1 keys remain.
    Live,
    /// The layout-1 keys are being deleted.
    Finalizing,
    /// Layout 2 is being rolled back to layout 1.
    RollingBack,
    /// An upgrade is being undone before its switch.
    Aborting,
}

impl Stage {
    /// The stage's name in the state record and in the tool's output.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Frozen => "frozen",
            Self::Switched => "switched",
            Self::Live => "live",
            Self::Finalizing => "finalizing",
            Self::RollingBack => "rolling_back",
            Self::Aborting => "aborting",
        }
    }

    fn of(name: &str) -> Option<Self> {
        [
            Self::Frozen,
            Self::Switched,
            Self::Live,
            Self::Finalizing,
            Self::RollingBack,
            Self::Aborting,
        ]
        .into_iter()
        .find(|stage| stage.name() == name)
    }
}

/// The value of `admin/upgrade`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UpgradeState {
    pub(crate) stage: Stage,
    pub(crate) layout_id: u64,
    /// The nodes whose roles the operation changes, sorted.
    pub(crate) nodes: Vec<ClusterNodeId>,
}

fn encode_state(state: &UpgradeState) -> Vec<u8> {
    let nodes: Vec<&str> = state.nodes.iter().map(ClusterNodeId::as_str).collect();
    serde_json::to_vec(&json!({
        "v": 1,
        "kind": "upgrade",
        "stage": state.stage.name(),
        "layout_id": state.layout_id.to_string(),
        "nodes": nodes,
    }))
    .expect("a JSON value always encodes")
}

fn decode_state(key: &str, bytes: &[u8]) -> ControlPlaneResult<UpgradeState> {
    let corrupt = |detail: &str| ControlPlaneError::Corrupt {
        key: key.to_owned(),
        detail: detail.to_owned(),
    };
    let doc: Json = serde_json::from_slice(bytes).map_err(|_| corrupt("not JSON"))?;
    if doc.get("v").and_then(Json::as_u64) != Some(1)
        || doc.get("kind").and_then(Json::as_str) != Some("upgrade")
    {
        return Err(corrupt("not an upgrade record of version 1"));
    }
    let stage = doc
        .get("stage")
        .and_then(Json::as_str)
        .and_then(Stage::of)
        .ok_or_else(|| corrupt("unknown stage"))?;
    let layout_id = doc
        .get("layout_id")
        .and_then(Json::as_str)
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| corrupt("no layout identifier"))?;
    let mut nodes = Vec::new();
    for node in doc
        .get("nodes")
        .and_then(Json::as_array)
        .ok_or_else(|| corrupt("no node list"))?
    {
        let text = node.as_str().ok_or_else(|| corrupt("a node is not text"))?;
        nodes.push(ClusterNodeId::new(text).map_err(|_| corrupt("an invalid node"))?);
    }
    Ok(UpgradeState {
        stage,
        layout_id,
        nodes,
    })
}

// ----- One read of the whole prefix ---------------------------------------------

/// `admin/layout` as read.
#[derive(Clone, Debug)]
struct LayoutRecord {
    version: u64,
    id: u64,
    mod_rev: u64,
}

/// Everything under the prefix, at one revision, sorted by kind.
#[derive(Debug, Default)]
struct Read {
    revision: u64,
    /// `admin/layout`: absent, decoded, or undecodable (the message).
    layout: Option<Result<LayoutRecord, String>>,
    /// `admin/upgrade` and its modification revision.
    state: Option<(UpgradeState, u64)>,
    /// `admin/rebuild`, the record of a catalog rebuild ([`rebuild`]), and
    /// its modification revision.
    rebuild: Option<(rebuild::RebuildRecord, u64)>,
    /// Layout-2 keys (`n/`, `admin/members`, `admin/keys/`,
    /// `admin/operator/`) by name: value and modification revision.
    l2: BTreeMap<String, (Vec<u8>, u64)>,
    /// Layout-1 data keys (graphs, index, tenants, reservations): value.
    l1_data: BTreeMap<String, Vec<u8>>,
    entries: BTreeMap<GraphId, CatalogEntry>,
    tenants: BTreeMap<TenantId, TenantState>,
    index: BTreeSet<(TenantId, GraphId)>,
    reservations: BTreeMap<ClusterNodeId, Vec<Reservation>>,
    /// Claims, registrations, migrations, tokens, moves and drains.
    in_flight: Vec<String>,
    /// Keys attached to a lease.
    leased: Vec<String>,
    /// Keys of no known kind.
    unknown: Vec<String>,
    /// Layout-1 values that do not decode.
    corrupt: Vec<String>,
    /// [`layout1_digest`] of this read.
    layout1_digest: String,
}

impl Read {
    fn layout_rev(&self) -> u64 {
        match &self.layout {
            Some(Ok(record)) => record.mod_rev,
            _ => 0,
        }
    }

    fn state_rev(&self) -> u64 {
        self.state.as_ref().map_or(0, |(_, rev)| *rev)
    }

    fn members_rev(&self) -> u64 {
        self.l2.get(codec::MEMBERS_NAME).map_or(0, |(_, rev)| *rev)
    }

    /// The layout version in force: 1 when `admin/layout` is absent.
    fn version(&self) -> ControlPlaneResult<u64> {
        match &self.layout {
            None => Ok(1),
            Some(Ok(record)) if record.version == 2 => Ok(2),
            Some(Ok(record)) => Err(ControlPlaneError::Invalid(format!(
                "admin/layout names layout version {}, which this tool does not know",
                record.version
            ))),
            Some(Err(detail)) => Err(ControlPlaneError::Invalid(format!(
                "admin/layout does not decode ({detail}): unknown layout"
            ))),
        }
    }

    /// Sorts one key into the read; `digest` takes every layout-1 key.
    fn take(&mut self, prefix: &str, layout: &l1::Layout, kv: &Kv, digest: &mut Context) {
        let Ok(key) = std::str::from_utf8(&kv.key) else {
            self.unknown
                .push(String::from_utf8_lossy(&kv.key).into_owned());
            return;
        };
        let rest = &key[prefix.len()..];
        if kv.lease != 0 {
            self.leased.push(key.to_owned());
        }
        if rest == LAYOUT_KEY {
            self.layout = Some(
                codec::decode_layout(key, &kv.value)
                    .map(|(version, id)| LayoutRecord {
                        version,
                        id,
                        mod_rev: kv.mod_revision,
                    })
                    .map_err(|error| error.to_string()),
            );
            return;
        }
        if rest == UPGRADE_NAME {
            match decode_state(key, &kv.value) {
                Ok(state) => self.state = Some((state, kv.mod_revision)),
                Err(error) => self.corrupt.push(error.to_string()),
            }
            return;
        }
        if rest == rebuild::REBUILD_NAME {
            match rebuild::RebuildRecord::decode(key, &kv.value) {
                Ok(record) => self.rebuild = Some((record, kv.mod_revision)),
                Err(error) => self.corrupt.push(error.to_string()),
            }
            return;
        }
        if rest.starts_with("n/")
            || rest == codec::MEMBERS_NAME
            || rest.starts_with("admin/keys/")
            || rest.starts_with("admin/operator/")
        {
            match codec::name_of(prefix, key) {
                Some(name) => {
                    self.l2.insert(name, (kv.value.clone(), kv.mod_revision));
                }
                None => self.unknown.push(key.to_owned()),
            }
            return;
        }
        // Layout 1, and other operator keys such as ADR 0035's rollback
        // record: part of the backup digest.
        digest.update(&(kv.key.len() as u64).to_be_bytes());
        digest.update(&kv.key);
        digest.update(&(kv.value.len() as u64).to_be_bytes());
        digest.update(&kv.value);
        if rest.starts_with("admin/") {
            return;
        }
        let mut corrupt = |error: ControlPlaneError| self.corrupt.push(error.to_string());
        match layout.parse_any(key) {
            Some(Key::Entry(g)) => match l1::decode_entry(key, &kv.value) {
                Ok(entry) if entry.graph == g => {
                    self.entries.insert(g, entry);
                }
                Ok(_) => corrupt(ControlPlaneError::Corrupt {
                    key: key.to_owned(),
                    detail: "the entry names another graph".to_owned(),
                }),
                Err(error) => corrupt(error),
            },
            Some(Key::Tenant(t)) => match l1::decode_tenant(key, &kv.value, &t) {
                Ok(state) => {
                    self.tenants.insert(t, state);
                }
                Err(error) => corrupt(error),
            },
            Some(Key::Index(t, g)) => {
                self.index.insert((t, g));
            }
            Some(Key::Reservations(x)) => match l1::decode_reservations(key, &kv.value) {
                Ok(list) => {
                    self.reservations.insert(x, list);
                }
                Err(error) => corrupt(error),
            },
            Some(
                Key::Claim(_)
                | Key::Migration(_)
                | Key::Token(_)
                | Key::Move(_)
                | Key::Drain(_)
                | Key::Node(_),
            ) => {
                self.in_flight.push(key.to_owned());
                return;
            }
            None => {
                self.unknown.push(key.to_owned());
                return;
            }
        }
        self.l1_data.insert(key.to_owned(), kv.value.clone());
    }

    /// The integrity check of ADR 0037 decision 9 step 3, and the manifest
    /// of layout 1. Every owner must be in `nodes`.
    fn layout1_manifest(&self, nodes: &BTreeSet<ClusterNodeId>) -> ControlPlaneResult<Manifest> {
        let mut problems = Vec::new();
        let listed = |what: &str, keys: &[String], problems: &mut Vec<String>| {
            for key in keys {
                problems.push(format!("{what}: {key}"));
            }
        };
        listed("undecodable value", &self.corrupt, &mut problems);
        listed("unknown key", &self.unknown, &mut problems);
        listed(
            "claim, registration, migration, token, move or drain left",
            &self.in_flight,
            &mut problems,
        );
        for (g, entry) in &self.entries {
            if !nodes.contains(&entry.owner) {
                problems.push(format!(
                    "graph {g} is owned by {}, which is not in the node list",
                    entry.owner
                ));
            }
            if !self.index.contains(&(entry.tenant.clone(), g.clone())) {
                problems.push(format!("graph {g} has no index entry"));
            }
        }
        for (t, g) in &self.index {
            if self.entries.get(g).is_none_or(|entry| entry.tenant != *t) {
                problems.push(format!(
                    "index entry {t:?}/{g} names no graph of its tenant"
                ));
            }
        }
        let mut counts: BTreeMap<&TenantId, u64> = BTreeMap::new();
        for entry in self.entries.values() {
            *counts.entry(&entry.tenant).or_default() += 1;
        }
        for (t, count) in &counts {
            if !self.tenants.contains_key(*t) {
                problems.push(format!(
                    "tenant {t:?} has {count} graphs and no tenant record"
                ));
            }
        }
        for (t, state) in &self.tenants {
            let count = counts.get(t).copied().unwrap_or(0);
            if state.graphs != count {
                problems.push(format!(
                    "tenant {t:?} counts {} graphs, but has {count}",
                    state.graphs
                ));
            }
        }
        if !problems.is_empty() {
            return Err(refusal(
                "layout 1 fails the integrity check; nothing was written",
                &problems,
            ));
        }
        let reservations = self
            .reservations
            .iter()
            .filter_map(|(x, list)| {
                let counted: Vec<Reservation> = list
                    .iter()
                    .filter(|reservation| {
                        self.entries.get(&reservation.graph).is_some_and(|entry| {
                            entry.owner == *x && entry.state == GraphState::Loading
                        })
                    })
                    .cloned()
                    .collect();
                (!counted.is_empty()).then(|| (x.clone(), sorted(counted)))
            })
            .collect();
        Ok(Manifest {
            graphs: self.entries.clone(),
            tenants: self
                .tenants
                .iter()
                .map(|(t, state)| (t.clone(), TenantManifest::of(state)))
                .collect(),
            reservations,
        })
    }
}

// ----- What each layout holds for a manifest ------------------------------------

/// The layout-2 keys of the upgraded store, by name: see the module
/// documentation.
fn layout2_target(manifest: &Manifest, nodes: &[NodeKey]) -> BTreeMap<String, Vec<u8>> {
    let first = nodes
        .iter()
        .map(|node| &node.node)
        .min()
        .expect("the node list is not empty");
    let mut out = graphs_target(manifest, first);
    for node in nodes {
        let key = signing_key_key(&node.node, &kid_of(&node.public_key));
        let value = codec::encode(&Value::Key(KeyState::Active), Some(&node.public_key));
        out.insert(key, value);
    }
    let mut members: Vec<ClusterNodeId> = nodes.iter().map(|node| node.node.clone()).collect();
    members.sort();
    out.insert(
        codec::MEMBERS_NAME.to_owned(),
        codec::encode_members(&members),
    );
    out
}

/// The layout-2 keys of the graphs, tenants and reservations of
/// `manifest`, by name; `first` keeps what belongs to no graph.
fn graphs_target(manifest: &Manifest, first: &ClusterNodeId) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut put = |name: String, value: Value| {
        out.insert(name, codec::encode(&value, None));
    };
    for (g, entry) in &manifest.graphs {
        let x = &entry.owner;
        put(mark_key(x, g), Value::Mark);
        let record = Record {
            graph: g.clone(),
            tenant: entry.tenant.clone(),
            record: entry.record.clone(),
            created_at_ms: entry.created_at_ms,
            state: entry.state,
            epoch: entry.epoch,
            received: Epoch::ZERO,
            receipt: None,
            phase: Phase::Holding,
            replica_set: None,
        };
        put(graph_key(x, g), Value::Record(Box::new(record)));
    }
    // Tenants: each owner counts its own graphs and keeps the creation
    // entries of its graphs; entries of no catalogued graph, and tenants
    // with neither, go to the first node.
    for (t, state) in &manifest.tenants {
        let mut vals: BTreeMap<&ClusterNodeId, TenantVal> = BTreeMap::new();
        for entry in manifest.graphs.values().filter(|entry| entry.tenant == *t) {
            vals.entry(&entry.owner)
                .or_insert_with(|| TenantVal {
                    graphs: 0,
                    creations: Vec::new(),
                })
                .graphs += 1;
        }
        for creation in &state.creations {
            let holder = manifest
                .graphs
                .get(&creation.graph)
                .map_or(first, |entry| &entry.owner);
            vals.entry(holder)
                .or_insert_with(|| TenantVal {
                    graphs: 0,
                    creations: Vec::new(),
                })
                .creations
                .push(creation.clone());
        }
        if vals.is_empty() {
            vals.insert(
                first,
                TenantVal {
                    graphs: 0,
                    creations: Vec::new(),
                },
            );
        }
        for (x, val) in vals {
            put(tenant_key(x, t), Value::Tenant(Box::new(val)));
        }
    }
    for (x, list) in &manifest.reservations {
        put(reservations_key(x), Value::Reservations(list.clone()));
    }
    out
}

/// The layout-1 data keys of a manifest (graphs, index, tenants,
/// reservations), by etcd key, as layout 1 encodes them.
fn layout1_target(manifest: &Manifest, layout: &l1::Layout) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    for (g, entry) in &manifest.graphs {
        out.insert(layout.key(&Key::Entry(g.clone())), l1::encode_entry(entry));
        out.insert(
            layout.key(&Key::Index(entry.tenant.clone(), g.clone())),
            Vec::new(),
        );
    }
    for (t, state) in &manifest.tenants {
        let state = TenantState {
            graphs: state.graphs,
            creations: state.creations.clone(),
        };
        out.insert(
            layout.key(&Key::Tenant(t.clone())),
            l1::encode_tenant(&state),
        );
    }
    for (x, list) in &manifest.reservations {
        out.insert(
            layout.key(&Key::Reservations(x.clone())),
            l1::encode_reservations(list),
        );
    }
    out
}

/// The SHA-256 of the layout-1 keys of a store, as [`Upgrade::prepare`]
/// reports it: every key under `prefix` but the layout-2 keys, the layout
/// record and the tool's state record, in key order. The operator computes
/// it on the member restored from the backup (ADR 0037 decision 9, step 2).
pub(crate) async fn layout1_digest(store: &Store) -> ControlPlaneResult<String> {
    Ok(read_all(store).await?.layout1_digest)
}

/// Reads every key under the prefix at one revision.
async fn read_all(store: &Store) -> ControlPlaneResult<Read> {
    let prefix = store.prefix().to_owned();
    let layout = store.etcd.layout.clone();
    let end = prefix_end(&prefix);
    let mut from = prefix.clone().into_bytes();
    let mut read = Read::default();
    let mut digest = Context::new(&SHA256);
    digest.update(LAYOUT1_DOMAIN);
    loop {
        let mut body = json!({
            "key": base64_encode(&from),
            "range_end": base64_encode(&end),
            "limit": (PAGE + 1).to_string(),
        });
        if read.revision > 0 {
            body["revision"] = json!(read.revision.to_string());
        }
        let (revision, found) = store.etcd.range(body).await?;
        if read.revision == 0 {
            read.revision = revision;
        }
        for kv in found.iter().take(PAGE) {
            read.take(&prefix, &layout, kv, &mut digest);
        }
        if found.len() <= PAGE {
            break;
        }
        from = found[PAGE].key.clone();
    }
    read.layout1_digest = hex(digest.finish().as_ref());
    Ok(read)
}

// ----- The tool ---------------------------------------------------------------

/// Faults the tests inject into the tool's writes.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct Faults {
    /// The tool stops (as if killed) before its write number `crash_after`
    /// (counted from 0); `usize::MAX` for never.
    pub(crate) crash_after: std::sync::atomic::AtomicUsize,
    /// Write number `lose_at` applies and its answer is lost.
    pub(crate) lose_at: std::sync::atomic::AtomicUsize,
    /// The writes sent so far.
    pub(crate) writes: std::sync::atomic::AtomicUsize,
    /// A layout-2 record the rewrite writes with its epoch one too high.
    pub(crate) corrupt: std::sync::Mutex<Option<String>>,
}

#[cfg(test)]
impl Default for Faults {
    fn default() -> Self {
        Self {
            crash_after: usize::MAX.into(),
            lose_at: usize::MAX.into(),
            writes: 0.into(),
            corrupt: std::sync::Mutex::new(None),
        }
    }
}

/// The message of a write the tests' crash stopped.
#[cfg(test)]
pub(crate) const CRASHED: &str = "test: the upgrade tool was stopped";

/// The upgrade tool, connected as etcd's root user. See the module
/// documentation.
#[derive(Debug)]
pub(crate) struct Upgrade {
    pub(crate) store: Store,
    /// The cluster's node lease TTL.
    ttl: Duration,
    /// The clock drift bound ρ.
    drift: f64,
    #[cfg(test)]
    pub(crate) faults: Faults,
}

/// A layout-1 manifest checked after the freeze, with what to write.
struct Begun {
    read: Read,
    state: UpgradeState,
    manifest: Manifest,
    target: BTreeMap<String, Vec<u8>>,
    /// When the tool first saw no leased key after the freeze.
    quiet_since: Instant,
}

impl Upgrade {
    /// A tool on `store` (connected as root, its `max_txn_ops` confirmed by
    /// the probe), for a cluster whose node lease TTL is `ttl` and clock
    /// drift bound `drift` (ρ, for example 0.01).
    pub(crate) fn new(store: Store, ttl: Duration, drift: f64) -> Self {
        Self {
            store,
            ttl,
            drift,
            #[cfg(test)]
            faults: Faults::default(),
        }
    }

    fn etcd_key(&self, name: &str) -> String {
        self.store.etcd_key(name)
    }

    fn b64(&self, name: &str) -> String {
        base64_encode(self.etcd_key(name).as_bytes())
    }

    /// Sends one write.
    async fn send(&self, path: &str, body: &Json) -> Result<Json, Failure> {
        #[cfg(test)]
        {
            use std::sync::atomic::Ordering::SeqCst;
            let n = self.faults.writes.fetch_add(1, SeqCst);
            if n >= self.faults.crash_after.load(SeqCst) {
                return Err(Failure::Status {
                    code: 9,
                    message: CRASHED.to_owned(),
                });
            }
            if n == self.faults.lose_at.load(SeqCst) {
                let _ = self.store.etcd.call(path, body).await;
                return Err(Failure::Sent("test: the answer was lost".to_owned()));
            }
        }
        self.store.etcd.call(path, body).await
    }

    /// A refusal is final; anything else (lost answer, unavailable) is
    /// decided again from a new read. A stale token that the client's one
    /// renewal did not cure (roles changed again in between, as when two
    /// tools freeze at once) applied nothing, so it is retried too.
    fn write_error(failure: Failure) -> ControlPlaneError {
        match failure {
            Failure::Status { code, message }
                if code == 16
                    || (code == 3 && message.contains("revision of auth store is old")) =>
            {
                ControlPlaneError::Unavailable(format!("etcd: {message}"))
            }
            Failure::Status { code, message } if !matches!(code, 1 | 2 | 4 | 10 | 14) => {
                ControlPlaneError::Invalid(format!("etcd refused the upgrade tool: {message}"))
            }
            other => other.for_write(),
        }
    }

    /// Sends one transaction: whether its compares held.
    async fn txn(&self, body: &Json) -> ControlPlaneResult<bool> {
        let answer = self
            .send("/v3/kv/txn", body)
            .await
            .map_err(Self::write_error)?;
        Ok(committed(&answer)?.is_some())
    }

    /// Sends an idempotent request until etcd answers it; an answer whose
    /// message contains one of `done` means it was already applied.
    async fn until_applied(
        &self,
        path: &str,
        body: &Json,
        done: &[&str],
    ) -> ControlPlaneResult<()> {
        self.retrying(|| async {
            match self.send(path, body).await {
                Ok(_) => Ok(Some(())),
                Err(Failure::Status { message, .. })
                    if done.iter().any(|text| message.contains(text)) =>
                {
                    Ok(Some(()))
                }
                Err(failure) => Err(Self::write_error(failure)),
            }
        })
        .await
    }

    /// Runs `step` (read, decide, write) until it is decided: a failed
    /// compare, a lost answer and an unavailable etcd all read again.
    async fn retrying<T, F>(&self, mut step: impl FnMut() -> F) -> ControlPlaneResult<T>
    where
        F: Future<Output = ControlPlaneResult<Option<T>>>,
    {
        let mut last = String::from("a compare failed");
        for attempt in 0..MAX_ATTEMPTS {
            match step().await {
                Ok(Some(value)) => return Ok(value),
                Ok(None) => last = "a compare failed".to_owned(),
                Err(
                    ControlPlaneError::OutcomeUnknown(detail)
                    | ControlPlaneError::Unavailable(detail),
                ) => {
                    last = detail;
                    let pause = 50 * u64::try_from(attempt.min(20)).unwrap_or(20);
                    tokio::time::sleep(Duration::from_millis(pause)).await;
                }
                Err(error) => return Err(error),
            }
        }
        Err(ControlPlaneError::Unavailable(format!(
            "the upgrade step was not decided after {MAX_ATTEMPTS} attempts: {last}"
        )))
    }

    async fn read(&self) -> ControlPlaneResult<Read> {
        self.retrying(|| async { read_all(&self.store).await.map(Some) })
            .await
    }

    /// A read-only auth call (root only).
    async fn auth_read(&self, path: &str, body: &Json) -> ControlPlaneResult<Json> {
        self.retrying(|| async {
            match self.store.etcd.call(path, body).await {
                Ok(answer) => Ok(Some(answer)),
                Err(Failure::Status { message, .. }) if message.contains("permission denied") => {
                    Err(ControlPlaneError::Invalid(
                        "the upgrade tool must run as etcd's root user".to_owned(),
                    ))
                }
                Err(failure) => Err(Self::write_error(failure)),
            }
        })
        .await
    }

    // ----- Checks -------------------------------------------------------------

    /// The node list: not empty, without duplicates, 32-byte keys, and
    /// within what `--max-txn-ops` allows (gate section 10).
    fn check_nodes(&self, nodes: &[NodeKey]) -> ControlPlaneResult<BTreeSet<ClusterNodeId>> {
        let set: BTreeSet<ClusterNodeId> = nodes.iter().map(|node| node.node.clone()).collect();
        if set.is_empty() {
            return Err(ControlPlaneError::Invalid(
                "the node list is empty".to_owned(),
            ));
        }
        if set.len() != nodes.len() {
            return Err(ControlPlaneError::Invalid(
                "the node list names a node twice".to_owned(),
            ));
        }
        if let Some(node) = nodes.iter().find(|node| node.public_key.len() != 32) {
            return Err(ControlPlaneError::Invalid(format!(
                "the public key of node {} is not a 32-byte Ed25519 key",
                node.node
            )));
        }
        let limit = ops::max_nodes_on_etcd(self.store.max_txn_ops);
        if set.len() > limit {
            return Err(ControlPlaneError::Invalid(format!(
                "layout 2 allows at most {limit} nodes with --max-txn-ops={} \
                 (KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS); the node list has {}",
                self.store.max_txn_ops,
                set.len()
            )));
        }
        Ok(set)
    }

    /// etcd authentication is on, the tool is root, every node has a user,
    /// and no user outside the list holds the layout-1 write role.
    async fn check_auth(&self, nodes: &BTreeSet<ClusterNodeId>) -> ControlPlaneResult<()> {
        let status = self.auth_read("/v3/auth/status", &json!({})).await?;
        if status.get("enabled").and_then(Json::as_bool) != Some(true) {
            return Err(ControlPlaneError::Invalid(
                "etcd authentication is off: layout 2 runs only with \
                 KNOTREL_CLUSTER_ETCD_AUTH=password (ADR 0037 decision 9)"
                    .to_owned(),
            ));
        }
        let users = self.auth_read("/v3/auth/user/list", &json!({})).await?;
        let users: BTreeSet<String> = users["users"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|user| user.as_str().map(str::to_owned))
            .collect();
        let mut problems = Vec::new();
        for x in nodes {
            if !users.contains(x.as_str()) {
                problems.push(format!("node {x} has no etcd user"));
            }
        }
        for user in &users {
            if user == "root" || nodes.iter().any(|x| x.as_str() == user) {
                continue;
            }
            if self.user_roles(user).await?.iter().any(|r| r == WRITE_ROLE) {
                problems.push(format!(
                    "etcd user {user} holds {WRITE_ROLE} but is not in the node list"
                ));
            }
        }
        if problems.is_empty() {
            Ok(())
        } else {
            Err(refusal(
                "the etcd users do not match the node list",
                &problems,
            ))
        }
    }

    async fn user_roles(&self, user: &str) -> ControlPlaneResult<Vec<String>> {
        let answer = self
            .auth_read("/v3/auth/user/get", &json!({"name": user}))
            .await?;
        Ok(answer["roles"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|role| role.as_str().map(str::to_owned))
            .collect())
    }

    // ----- Roles --------------------------------------------------------------

    fn perm(&self, perm: &str, name: &str, range: bool) -> Json {
        let key = format!("{}{name}", self.store.prefix());
        let mut out = json!({"permType": perm, "key": base64_encode(key.as_bytes())});
        if range {
            out["range_end"] = json!(base64_encode(&prefix_end(&key)));
        }
        out
    }

    async fn revoke_role(&self, user: &ClusterNodeId, role: &str) -> ControlPlaneResult<()> {
        self.until_applied(
            "/v3/auth/user/revoke",
            &json!({"name": user.as_str(), "role": role}),
            &["is not granted", "role name not found"],
        )
        .await
    }

    async fn grant_role(&self, user: &ClusterNodeId, role: &str) -> ControlPlaneResult<()> {
        self.until_applied(
            "/v3/auth/user/grant",
            &json!({"user": user.as_str(), "role": role}),
            &[],
        )
        .await
    }

    async fn add_role(&self, role: &str) -> ControlPlaneResult<()> {
        self.until_applied(
            "/v3/auth/role/add",
            &json!({"name": role}),
            &["already exists"],
        )
        .await
    }

    async fn grant_perm(&self, role: &str, perm: Json) -> ControlPlaneResult<()> {
        self.until_applied(
            "/v3/auth/role/grant",
            &json!({"name": role, "perm": perm}),
            &[],
        )
        .await
    }

    async fn revoke_perm(&self, role: &str, name: &str, range: bool) -> ControlPlaneResult<()> {
        let key = format!("{}{name}", self.store.prefix());
        let mut body = json!({"role": role, "key": base64_encode(key.as_bytes())});
        if range {
            body["range_end"] = json!(base64_encode(&prefix_end(&key)));
        }
        self.until_applied(
            "/v3/auth/role/revoke",
            &body,
            &["is not granted", "role name not found"],
        )
        .await
    }

    /// Step 2: no node can write layout 1 any more.
    async fn freeze_layout1(&self, nodes: &[ClusterNodeId]) -> ControlPlaneResult<()> {
        for x in nodes {
            self.revoke_role(x, WRITE_ROLE).await?;
            self.revoke_role(x, &node_role(x)).await?;
        }
        Ok(())
    }

    /// The abort's undo of the freeze (the node roles are unchanged before
    /// the switch).
    async fn unfreeze_layout1(&self, nodes: &[ClusterNodeId]) -> ControlPlaneResult<()> {
        for x in nodes {
            self.grant_role(x, WRITE_ROLE).await?;
            self.grant_role(x, &node_role(x)).await?;
        }
        Ok(())
    }

    /// Step 8: each node's role on its own namespace, and the read role.
    async fn grant_layout2(&self, nodes: &[ClusterNodeId]) -> ControlPlaneResult<()> {
        self.add_role(READ_ROLE).await?;
        self.grant_perm(READ_ROLE, self.perm("READ", "", true))
            .await?;
        for x in nodes {
            let role = node_role(x);
            self.add_role(&role).await?;
            self.revoke_perm(&role, &format!("nodes/{x}"), false)
                .await?;
            self.grant_perm(&role, self.perm("READWRITE", &format!("n/{x}/"), true))
                .await?;
            self.grant_role(x, READ_ROLE).await?;
            self.grant_role(x, &role).await?;
        }
        Ok(())
    }

    /// The rollback's freeze: no node can write layout 2 any more.
    async fn freeze_layout2(&self, nodes: &[ClusterNodeId]) -> ControlPlaneResult<()> {
        for x in nodes {
            self.revoke_role(x, &node_role(x)).await?;
        }
        Ok(())
    }

    /// The rollback's last step: the three roles of ADR 0035 decision 3.
    async fn restore_layout1(&self, nodes: &[ClusterNodeId]) -> ControlPlaneResult<()> {
        self.add_role(READ_ROLE).await?;
        self.grant_perm(READ_ROLE, self.perm("READ", "", true))
            .await?;
        // `[p, p/admin/)`, `[p/admin0, p/nodes/)`, `[p/nodes0, p0)`.
        self.add_role(WRITE_ROLE).await?;
        let p = self.store.prefix().to_owned();
        let admin = format!("{p}admin/");
        let nodes_prefix = format!("{p}nodes/");
        for (start, end) in [
            (p.clone().into_bytes(), admin.clone().into_bytes()),
            (prefix_end(&admin), nodes_prefix.clone().into_bytes()),
            (prefix_end(&nodes_prefix), prefix_end(&p)),
        ] {
            let perm = json!({
                "permType": "WRITE",
                "key": base64_encode(&start),
                "range_end": base64_encode(&end),
            });
            self.grant_perm(WRITE_ROLE, perm).await?;
        }
        for x in nodes {
            let role = node_role(x);
            self.add_role(&role).await?;
            self.revoke_perm(&role, &format!("n/{x}/"), true).await?;
            self.grant_perm(&role, self.perm("WRITE", &format!("nodes/{x}"), false))
                .await?;
            for role in [READ_ROLE, WRITE_ROLE, role.as_str()] {
                self.grant_role(x, role).await?;
            }
        }
        Ok(())
    }

    /// Waits until `TTL × (1 + ρ)` has passed since `quiet_since`.
    async fn wait_quiet(&self, quiet_since: Instant) {
        let until = quiet_since + self.ttl.mul_f64(1.0 + self.drift);
        tokio::time::sleep_until(until.into()).await;
    }

    // ----- State record ---------------------------------------------------------

    /// Writes the state record when `admin/upgrade` still has modification
    /// revision `expected` and `admin/layout` revision `layout_rev`.
    async fn put_state(
        &self,
        state: &UpgradeState,
        expected: u64,
        layout_rev: u64,
    ) -> ControlPlaneResult<bool> {
        self.txn(&json!({
            "compare": [
                self.cmp(UPGRADE_NAME, expected),
                self.cmp(LAYOUT_KEY, layout_rev),
            ],
            "success": [{"request_put": {
                "key": self.b64(UPGRADE_NAME),
                "value": base64_encode(&encode_state(state)),
            }}],
        }))
        .await
    }

    async fn delete_state(&self, expected: u64, layout_rev: u64) -> ControlPlaneResult<bool> {
        self.txn(&json!({
            "compare": [
                self.cmp(UPGRADE_NAME, expected),
                self.cmp(LAYOUT_KEY, layout_rev),
            ],
            "success": [{"request_delete_range": {"key": self.b64(UPGRADE_NAME)}}],
        }))
        .await
    }

    fn cmp(&self, name: &str, mod_rev: u64) -> Json {
        json!({
            "key": self.b64(name),
            "target": "MOD",
            "result": "EQUAL",
            "mod_revision": mod_rev.to_string(),
        })
    }

    /// A delete of every key under the name prefix `name`.
    fn delete_prefix(&self, name: &str) -> Json {
        let start = self.etcd_key(name);
        json!({"request_delete_range": {
            "key": base64_encode(start.as_bytes()),
            "range_end": base64_encode(&prefix_end(&start)),
        }})
    }

    /// Checks that layout 2 may be set up on a fresh cluster (`cluster
    /// init`): etcd authentication is on (ADR 0037 decision 9), and the
    /// prefix holds no key at all, or layout 2 is already in force. Writes
    /// nothing. Refuses a prefix with layout-1 data, leased keys, an
    /// operation under way, or layout-2 keys without `admin/layout`: those
    /// clusters move with the upgrade instead.
    pub(crate) async fn check_fresh(&self) -> ControlPlaneResult<Fresh> {
        let status = self.auth_read("/v3/auth/status", &json!({})).await?;
        if status.get("enabled").and_then(Json::as_bool) != Some(true) {
            return Err(ControlPlaneError::Invalid(
                "etcd authentication is off: layout 2 runs only with \
                 KNOTREL_CLUSTER_ETCD_AUTH=password (ADR 0037 decision 9)"
                    .to_owned(),
            ));
        }
        let read = self.read().await?;
        if read.version()? == 2 {
            return match &read.layout {
                Some(Ok(record)) => Ok(Fresh::Layout2(record.id)),
                _ => unreachable!("version 2 comes from a decoded admin/layout"),
            };
        }
        let mut problems = Vec::new();
        if !read.l1_data.is_empty() || !read.in_flight.is_empty() {
            problems.push(format!(
                "{} layout-1 keys: run `cluster upgrade-layout` instead",
                read.l1_data.len() + read.in_flight.len()
            ));
        }
        if !read.leased.is_empty() {
            problems.push(format!("{} keys attached to a lease", read.leased.len()));
        }
        if read.state.is_some() {
            problems.push(format!("an operation is under way ({UPGRADE_NAME})"));
        }
        if !read.l2.is_empty() {
            problems.push(format!(
                "{} layout-2 keys without admin/layout",
                read.l2.len()
            ));
        }
        if !read.unknown.is_empty() || !read.corrupt.is_empty() {
            problems.push(format!(
                "{} keys of no known kind",
                read.unknown.len() + read.corrupt.len()
            ));
        }
        if problems.is_empty() {
            Ok(Fresh::Empty(new_layout_id()?))
        } else {
            Err(refusal("the prefix is not empty", &problems))
        }
    }

    /// What `step` would do, as `(name, value)` lines, after the checks the
    /// step itself makes first; refused as the step would be. Writes
    /// nothing (the `--dry-run` of the operator commands).
    pub(crate) async fn plan(
        &self,
        step: PlanStep<'_>,
    ) -> ControlPlaneResult<Vec<(&'static str, String)>> {
        let read = self.read().await?;
        let version = read.version()?;
        let state = read.state.as_ref().map(|(state, _)| state);
        let stage = state.map(|state| state.stage);
        let in_progress = |stage: Stage| {
            ControlPlaneError::Invalid(format!(
                "an operation in stage {} is in progress",
                stage.name()
            ))
        };
        let mut lines = vec![("layout", version.to_string())];
        if let Some(stage) = stage {
            lines.push(("operation", stage.name().to_owned()));
        }
        let digest_matches = |backup: &str| {
            if read.layout1_digest == backup {
                Ok(())
            } else {
                Err(ControlPlaneError::Invalid(format!(
                    "the backup digest {backup} does not match the live layout-1 digest {}: \
                     take and verify a new backup",
                    read.layout1_digest
                )))
            }
        };
        match step {
            PlanStep::Prepare(nodes) | PlanStep::Run(nodes, _) => {
                if version == 2 {
                    return match (step, stage) {
                        (PlanStep::Run(..), Some(Stage::Switched)) => {
                            lines.push((
                                "would",
                                "wait TTL x (1 + rho), then grant the per-node roles".to_owned(),
                            ));
                            Ok(lines)
                        }
                        (PlanStep::Run(..), None | Some(Stage::Live)) => {
                            lines.push((
                                "would",
                                "nothing: the cluster is already upgraded".to_owned(),
                            ));
                            Ok(lines)
                        }
                        (PlanStep::Prepare(_), _) => Err(ControlPlaneError::Invalid(
                            "the cluster is already on layout 2".to_owned(),
                        )),
                        (PlanStep::Run(..), Some(stage)) => Err(in_progress(stage)),
                        _ => unreachable!("only prepare and run reach here"),
                    };
                }
                let set = self.check_nodes(nodes)?;
                let listed: Vec<ClusterNodeId> = set.iter().cloned().collect();
                self.check_auth(&set).await?;
                match state {
                    None if !read.l2.is_empty() => {
                        let keys: Vec<String> = read.l2.keys().cloned().collect();
                        return Err(refusal(
                            "mixed layout: layout-2 keys exist without admin/layout and \
                             without an upgrade in progress",
                            &keys,
                        ));
                    }
                    None => {}
                    Some(state) if state.stage == Stage::Frozen => {
                        if state.nodes != listed {
                            return Err(ControlPlaneError::Invalid(format!(
                                "an upgrade is in progress for the nodes {:?}, not {listed:?}",
                                state.nodes
                            )));
                        }
                    }
                    Some(state) => return Err(in_progress(state.stage)),
                }
                if !read.leased.is_empty() {
                    return Err(refusal(
                        "nodes are running: stop every node first (keys held by a lease)",
                        &read.leased,
                    ));
                }
                let manifest = read.layout1_manifest(&set)?;
                let target = layout2_target(&manifest, nodes);
                let missing = target
                    .iter()
                    .filter(|(name, value)| {
                        read.l2.get(*name).map(|(found, _)| found) != Some(*value)
                    })
                    .count();
                lines.push(("graphs", manifest.graphs.len().to_string()));
                lines.push(("manifest_digest", manifest.digest()));
                lines.push(("backup_digest", read.layout1_digest.clone()));
                lines.push((
                    "layout2_keys_to_write",
                    format!("{missing} of {}", target.len()),
                ));
                match step {
                    PlanStep::Prepare(_) => lines.push((
                        "would",
                        "record the upgrade and revoke the layout-1 write roles of the listed nodes"
                            .to_owned(),
                    )),
                    PlanStep::Run(_, backup) => {
                        digest_matches(backup)?;
                        lines.push((
                            "would",
                            "freeze layout 1 if not yet, write the layout-2 keys, verify them, \
                             write admin/layout, wait TTL x (1 + rho), grant the per-node roles"
                                .to_owned(),
                        ));
                    }
                    _ => unreachable!(),
                }
            }
            PlanStep::Abort => {
                if version != 1 {
                    return Err(ControlPlaneError::Invalid(
                        "layout 2 is in force: roll it back instead".to_owned(),
                    ));
                }
                match stage {
                    None => {
                        nothing_in_progress(&read, 1)?;
                        lines.push(("operation", "none".to_owned()));
                        lines.push((
                            "would",
                            "nothing: no upgrade is in progress and layout 1 is in force"
                                .to_owned(),
                        ));
                        return Ok(lines);
                    }
                    Some(Stage::Frozen | Stage::Aborting) => {}
                    Some(stage) => return Err(in_progress(stage)),
                }
                lines.push(("layout2_keys_to_delete", read.l2.len().to_string()));
                lines.push((
                    "would",
                    "delete the layout-2 keys, give the listed nodes their layout-1 write roles \
                     back and delete the upgrade record"
                        .to_owned(),
                ));
            }
            PlanStep::Finalize(backup) => {
                if version != 2 {
                    return Err(ControlPlaneError::Invalid(
                        "the cluster is not on layout 2".to_owned(),
                    ));
                }
                match stage {
                    None => {
                        nothing_in_progress(&read, 2)?;
                        lines.push(("operation", "none".to_owned()));
                        lines.push((
                            "would",
                            "nothing: no upgrade is in progress and layout 2 is in force (the \
                             backup digest is not checked: there is no layout 1 to compare it with)"
                                .to_owned(),
                        ));
                        return Ok(lines);
                    }
                    Some(Stage::Live) => digest_matches(backup)?,
                    Some(Stage::Finalizing) => {}
                    Some(stage) => return Err(in_progress(stage)),
                }
                lines.push((
                    "layout1_keys_to_delete",
                    (read.l1_data.len() + read.in_flight.len()).to_string(),
                ));
                lines.push((
                    "would",
                    format!("delete the layout-1 keys and the {WRITE_ROLE} role, then the upgrade record"),
                ));
            }
            PlanStep::Rollback => {
                match (version, stage) {
                    (1, None) => {
                        nothing_in_progress(&read, 1)?;
                        lines.push(("operation", "none".to_owned()));
                        lines.push((
                            "would",
                            "nothing: no upgrade is in progress and layout 1 is in force"
                                .to_owned(),
                        ));
                        return Ok(lines);
                    }
                    (_, None) => {
                        return Err(ControlPlaneError::Invalid(
                            "no upgrade to roll back: layout 2 is in force with no upgrade \
                             recorded (finalized, or set up on layout 2)"
                                .to_owned(),
                        ));
                    }
                    (_, Some(Stage::RollingBack)) | (2, Some(Stage::Live | Stage::Switched)) => {}
                    (_, Some(stage)) => {
                        return Err(ControlPlaneError::Invalid(format!(
                            "cannot roll back in stage {} on layout {version}",
                            stage.name()
                        )));
                    }
                }
                if !read.leased.is_empty() {
                    return Err(refusal(
                        "nodes are running: stop every node first (keys held by a lease)",
                        &read.leased,
                    ));
                }
                if version == 2 {
                    let (logical, dropped) = self.rollback_source().await?;
                    let dropped: Vec<&str> = dropped.iter().map(GraphId::as_str).collect();
                    lines.push(("graphs", logical.graphs.len().to_string()));
                    lines.push(("would_drop", dropped.join(",")));
                }
                lines.push((
                    "would",
                    "revoke the per-node roles, write layout 1 back from layout 2, verify it, \
                     delete admin/layout and the layout-2 keys, wait TTL x (1 + rho), restore \
                     the layout-1 roles"
                        .to_owned(),
                ));
            }
        }
        Ok(lines)
    }

    /// Reads where the cluster stands; writes nothing.
    pub(crate) async fn status(&self) -> ControlPlaneResult<Status> {
        let read = self.read().await?;
        Ok(Status {
            revision: read.revision,
            version: read.version().map_err(|error| error.to_string()),
            layout_id: match &read.layout {
                Some(Ok(record)) => Some(record.id),
                _ => None,
            },
            state: read.state.as_ref().map(|(state, _)| state.clone()),
            layout1_graphs: read.entries.len(),
            layout2_keys: read.l2.len(),
            leased: read.leased.len(),
            layout1_digest: read.layout1_digest.clone(),
        })
    }

    // ----- The upgrade ----------------------------------------------------------

    /// Steps 1 to 4: checks that every node is stopped, freezes layout 1,
    /// runs the integrity check and returns the digests the operator needs.
    /// Writes only the state record and the role changes; [`Self::abort`]
    /// undoes both.
    pub(crate) async fn prepare(&self, nodes: &[NodeKey]) -> ControlPlaneResult<Prepared> {
        let begun = self.begin(nodes).await?;
        Ok(Prepared {
            backup_digest: begun.read.layout1_digest.clone(),
            manifest_digest: begun.manifest.digest(),
            graphs: begun.manifest.graphs.len(),
            layout_id: begun.state.layout_id,
        })
    }

    /// Steps 1 to 3, shared by [`Self::prepare`] and [`Self::upgrade`].
    async fn begin(&self, nodes: &[NodeKey]) -> ControlPlaneResult<Begun> {
        let set = self.check_nodes(nodes)?;
        let listed: Vec<ClusterNodeId> = set.iter().cloned().collect();
        self.check_auth(&set).await?;
        let state = self
            .retrying(|| async {
                let read = self.read().await?;
                if read.version()? == 2 {
                    return Err(ControlPlaneError::Invalid(
                        "the cluster is already on layout 2".to_owned(),
                    ));
                }
                match &read.state {
                    None if !read.l2.is_empty() => {
                        let keys: Vec<String> = read.l2.keys().cloned().collect();
                        return Err(refusal(
                            "mixed layout: layout-2 keys exist without admin/layout and \
                             without an upgrade in progress",
                            &keys,
                        ));
                    }
                    None => {}
                    Some((state, _)) if state.stage == Stage::Frozen => {
                        if state.nodes != listed {
                            return Err(ControlPlaneError::Invalid(format!(
                                "an upgrade is in progress for the nodes {:?}, not {listed:?}",
                                state.nodes
                            )));
                        }
                        return Ok(Some(state.clone()));
                    }
                    Some((state, _)) => {
                        return Err(ControlPlaneError::Invalid(format!(
                            "an operation in stage {} is in progress without admin/layout: \
                             run it to completion first",
                            state.stage.name()
                        )));
                    }
                }
                if !read.leased.is_empty() {
                    return Err(refusal(
                        "nodes are running: stop every node first (keys held by a lease)",
                        &read.leased,
                    ));
                }
                let state = UpgradeState {
                    stage: Stage::Frozen,
                    layout_id: new_layout_id()?,
                    nodes: listed.clone(),
                };
                Ok(self.put_state(&state, 0, 0).await?.then_some(state))
            })
            .await?;
        self.freeze_layout1(&listed).await?;
        let read = self.read().await?;
        match &read.state {
            Some((found, _)) if *found == state && read.version()? == 1 => {}
            _ => {
                return Err(ControlPlaneError::Invalid(
                    "the upgrade record changed while freezing: another tool runs".to_owned(),
                ));
            }
        }
        if !read.leased.is_empty() {
            return Err(refusal(
                "nodes are running: stop every node first (keys held by a lease)",
                &read.leased,
            ));
        }
        let quiet_since = Instant::now();
        let manifest = read.layout1_manifest(&set)?;
        let target = layout2_target(&manifest, nodes);
        let mixed: Vec<String> = read
            .l2
            .iter()
            .filter(|(name, (value, _))| target.get(*name) != Some(value))
            .map(|(name, _)| name.clone())
            .collect();
        if !mixed.is_empty() {
            return Err(refusal(
                "mixed layout: layout-2 keys this upgrade would not write (run abort, or \
                 restore the backup)",
                &mixed,
            ));
        }
        Ok(Begun {
            read,
            state,
            manifest,
            target,
            quiet_since,
        })
    }

    /// Steps 1 to 8. `backup_digest` is the digest [`Self::prepare`]
    /// returned, checked on the verified backup. Run it again with the same
    /// input after any interruption.
    pub(crate) async fn upgrade(
        &self,
        nodes: &[NodeKey],
        backup_digest: &str,
    ) -> ControlPlaneResult<Upgraded> {
        let read = self.read().await?;
        if read.version()? == 2 {
            return match read.state.as_ref().map(|(state, _)| state.stage) {
                Some(Stage::Switched) => self.complete(nodes, read).await,
                None | Some(Stage::Live) => Ok(Upgraded {
                    manifest_digest: String::new(),
                    graphs: 0,
                    written: 0,
                    layout_id: match &read.layout {
                        Some(Ok(record)) => record.id,
                        _ => 0,
                    },
                    already: true,
                }),
                Some(stage) => Err(ControlPlaneError::Invalid(format!(
                    "layout 2 is in force and an operation in stage {} is in progress: \
                     run it to completion first",
                    stage.name()
                ))),
            };
        }
        let begun = self.begin(nodes).await?;
        if begun.read.layout1_digest != backup_digest {
            return Err(ControlPlaneError::Invalid(format!(
                "the backup digest {backup_digest} does not match the live layout-1 digest {}: \
                 take and verify a new backup",
                begun.read.layout1_digest
            )));
        }
        let written = self.rewrite(&begun).await?;
        let verified = self.verify_layout2(&begun.manifest).await?;
        // The switch.
        self.retrying(|| async {
            let read = self.read().await?;
            match (&read.layout, &read.state) {
                (Some(Ok(record)), Some((state, _)))
                    if record.version == 2 && state.stage == Stage::Switched =>
                {
                    // An earlier attempt applied; its answer was lost.
                    return Ok(Some(()));
                }
                (None, Some((state, _))) if *state == begun.state => {}
                _ => {
                    return Err(ControlPlaneError::Invalid(
                        "the upgrade record changed before the switch: another tool runs"
                            .to_owned(),
                    ));
                }
            }
            let switched = UpgradeState {
                stage: Stage::Switched,
                ..begun.state.clone()
            };
            let layout = Value::Layout {
                version: 2,
                id: begun.state.layout_id,
            };
            let request = json!({
                "compare": [
                    self.cmp(LAYOUT_KEY, 0),
                    self.cmp(UPGRADE_NAME, read.state_rev()),
                    self.cmp(codec::MEMBERS_NAME, verified),
                ],
                "success": [
                    {"request_put": {
                        "key": self.b64(LAYOUT_KEY),
                        "value": base64_encode(&codec::encode(&layout, None)),
                    }},
                    {"request_put": {
                        "key": self.b64(UPGRADE_NAME),
                        "value": base64_encode(&encode_state(&switched)),
                    }},
                ],
            });
            Ok(self.txn(&request).await?.then_some(()))
        })
        .await?;
        let read = self.read().await?;
        let mut upgraded = self
            .finish(&begun.manifest, read, begun.quiet_since)
            .await?;
        upgraded.written = written;
        Ok(upgraded)
    }

    /// Step 5: writes every missing layout-2 key. Returns how many.
    async fn rewrite(&self, begun: &Begun) -> ControlPlaneResult<usize> {
        let mut written = 0;
        let mut fresh: Option<Read> = None;
        let mut last = String::from("a compare failed");
        for attempt in 0..MAX_ATTEMPTS {
            // The first attempt writes from the read of `begin`; later ones,
            // after a failed compare or an unknown outcome, read again.
            let read = fresh.as_ref().unwrap_or(&begun.read);
            match self.write_missing(begun, read, &mut written).await {
                Ok(true) => return Ok(written),
                Ok(false) => last = "a compare failed".to_owned(),
                Err(
                    ControlPlaneError::OutcomeUnknown(detail)
                    | ControlPlaneError::Unavailable(detail),
                ) => {
                    last = detail;
                    let pause = 50 * u64::try_from(attempt.min(20)).unwrap_or(20);
                    tokio::time::sleep(Duration::from_millis(pause)).await;
                }
                Err(error) => return Err(error),
            }
            fresh = Some(self.read().await?);
        }
        Err(ControlPlaneError::Unavailable(format!(
            "the rewrite was not decided after {MAX_ATTEMPTS} attempts: {last}"
        )))
    }

    /// One pass of the rewrite from `read`: `false` when a compare failed.
    async fn write_missing(
        &self,
        begun: &Begun,
        read: &Read,
        written: &mut usize,
    ) -> ControlPlaneResult<bool> {
        match &read.state {
            Some((state, _)) if *state == begun.state && read.version()? == 1 => {}
            _ => {
                return Err(ControlPlaneError::Invalid(
                    "the upgrade record changed during the rewrite: another tool runs".to_owned(),
                ));
            }
        }
        let mixed: Vec<String> = read
            .l2
            .iter()
            .filter(|(name, (value, _))| begun.target.get(*name) != Some(value))
            .map(|(name, _)| name.clone())
            .collect();
        if !mixed.is_empty() {
            return Err(refusal("mixed layout during the rewrite", &mixed));
        }
        let missing: Vec<(&String, &Vec<u8>)> = begun
            .target
            .iter()
            .filter(|(name, _)| !read.l2.contains_key(*name))
            .collect();
        // Two compares besides one per key: within --max-txn-ops.
        let batch = self.store.max_txn_ops.saturating_sub(2).max(1);
        for chunk in missing.chunks(batch) {
            let mut compare = vec![
                self.cmp(LAYOUT_KEY, 0),
                self.cmp(UPGRADE_NAME, read.state_rev()),
            ];
            let mut success = Vec::with_capacity(chunk.len());
            for (name, value) in chunk {
                compare.push(self.cmp(name, 0));
                #[cfg(test)]
                let value = &self.corrupted(name, value);
                success.push(json!({"request_put": {
                    "key": self.b64(name),
                    "value": base64_encode(value),
                }}));
            }
            if !self
                .txn(&json!({"compare": compare, "success": success}))
                .await?
            {
                return Ok(false);
            }
            *written += chunk.len();
        }
        Ok(true)
    }

    /// The value the tests' corruption fault writes for `name`.
    #[cfg(test)]
    fn corrupted(&self, name: &str, value: &[u8]) -> Vec<u8> {
        let corrupt = self.faults.corrupt.lock().expect("not poisoned");
        if corrupt.as_deref() != Some(name) {
            return value.to_vec();
        }
        match codec::decode(name, value).0 {
            Value::Record(mut record) => {
                record.epoch = Epoch::new(record.epoch.get() + 1);
                codec::encode(&Value::Record(record), None)
            }
            _ => value.to_vec(),
        }
    }

    /// Steps 6 and 7's check: layout 2, read with the model's reader,
    /// equals `manifest` and holds nothing in flight. Returns the
    /// modification revision of `admin/members` it read.
    async fn verify_layout2(&self, manifest: &Manifest) -> ControlPlaneResult<u64> {
        let (members_rev, problems) = self.compare_layout2(manifest).await?;
        if !problems.is_empty() {
            return Err(refusal(
                "layout 2 does not match the manifest of layout 1 (run abort, or restore \
                 the backup)",
                &problems,
            ));
        }
        Ok(members_rev)
    }

    /// Reads layout 2 with the model's reader: the modification revision of
    /// `admin/members`, and every difference from `manifest` with nothing
    /// in flight.
    async fn compare_layout2(&self, manifest: &Manifest) -> ControlPlaneResult<(u64, Vec<String>)> {
        let (snap, (logical, contested)) = self
            .retrying(|| async {
                self.store
                    .whole(|plane| {
                        let reader = Reader::untracked(&plane.kv, &plane.ring);
                        let contested: Vec<GraphId> = reader
                            .all_graphs()
                            .into_iter()
                            .filter(|g| matches!(reader.current(g), Current::Contested))
                            .collect();
                        (layout2::materialize(plane), contested)
                    })
                    .await
                    .map(Some)
            })
            .await?;
        let mut problems = Vec::new();
        if !contested.is_empty() {
            problems.push(format!("contested graphs {contested:?}"));
        }
        for (what, count) in [
            ("claims", logical.claims.len()),
            ("migrations", logical.migrations.len()),
            ("registrations", logical.nodes.len()),
            ("drains", logical.drains.len()),
            ("moves", logical.moves.len()),
        ] {
            if count > 0 {
                problems.push(format!("{count} {what}"));
            }
        }
        problems.extend(manifest.differences(&Manifest::of_logical(&logical)));
        Ok((snap.members_rev, problems))
    }

    /// An upgrade found switched: checks again, then the roles.
    async fn complete(&self, nodes: &[NodeKey], read: Read) -> ControlPlaneResult<Upgraded> {
        let set = self.check_nodes(nodes)?;
        let Some((state, _)) = &read.state else {
            unreachable!("complete runs on a switched upgrade");
        };
        if state.nodes != set.iter().cloned().collect::<Vec<_>>() {
            return Err(ControlPlaneError::Invalid(format!(
                "the upgrade in progress is for the nodes {:?}",
                state.nodes
            )));
        }
        if !read.leased.is_empty() {
            return Err(refusal(
                "nodes are running before the layout-2 roles were granted",
                &read.leased,
            ));
        }
        let quiet_since = Instant::now();
        let manifest = read.layout1_manifest(&set)?;
        self.finish(&manifest, read, quiet_since).await
    }

    /// Steps 7 (the check again) and 8, on a switched upgrade.
    async fn finish(
        &self,
        manifest: &Manifest,
        read: Read,
        quiet_since: Instant,
    ) -> ControlPlaneResult<Upgraded> {
        let Some((state, _)) = read.state.clone() else {
            return Err(ControlPlaneError::Invalid(
                "the upgrade record disappeared after the switch".to_owned(),
            ));
        };
        self.verify_layout2(manifest).await?;
        self.wait_quiet(quiet_since).await;
        self.grant_layout2(&state.nodes).await?;
        self.retrying(|| async {
            let read = self.read().await?;
            match &read.state {
                Some((found, _)) if found.stage == Stage::Live => Ok(Some(())),
                Some((found, rev)) if found.stage == Stage::Switched => {
                    let live = UpgradeState {
                        stage: Stage::Live,
                        ..found.clone()
                    };
                    Ok(self
                        .put_state(&live, *rev, read.layout_rev())
                        .await?
                        .then_some(()))
                }
                _ => Err(ControlPlaneError::Invalid(
                    "the upgrade record changed while granting the roles".to_owned(),
                )),
            }
        })
        .await?;
        Ok(Upgraded {
            manifest_digest: manifest.digest(),
            graphs: manifest.graphs.len(),
            written: 0,
            layout_id: state.layout_id,
            already: false,
        })
    }

    // ----- Abort, finalization ----------------------------------------------------

    /// Undoes an upgrade before its switch: deletes the layout-2 keys and
    /// gives the layout-1 roles back. Refused once `admin/layout` exists
    /// (use [`Self::rollback`]). Returns `true`, changing nothing, when
    /// layout 1 is in force with no upgrade recorded: an abort already
    /// finished, or none was needed.
    pub(crate) async fn abort(&self) -> ControlPlaneResult<bool> {
        let Some(nodes) = self
            .retrying(|| async {
                let read = self.read().await?;
                if read.version()? != 1 {
                    return Err(ControlPlaneError::Invalid(
                        "layout 2 is in force: roll it back instead".to_owned(),
                    ));
                }
                let Some((state, rev)) = &read.state else {
                    nothing_in_progress(&read, 1)?;
                    return Ok(Some(None));
                };
                match state.stage {
                    Stage::Aborting => return Ok(Some(Some(state.nodes.clone()))),
                    Stage::Frozen => {}
                    stage => {
                        return Err(ControlPlaneError::Invalid(format!(
                            "an operation in stage {} is in progress",
                            stage.name()
                        )));
                    }
                }
                let aborting = UpgradeState {
                    stage: Stage::Aborting,
                    ..state.clone()
                };
                Ok(self
                    .put_state(&aborting, *rev, 0)
                    .await?
                    .then_some(Some(state.nodes.clone())))
            })
            .await?
        else {
            return Ok(true);
        };
        self.delete_layout2(0).await?;
        self.unfreeze_layout1(&nodes).await?;
        self.retrying(|| async {
            let read = self.read().await?;
            match &read.state {
                None => Ok(Some(())),
                Some((state, rev)) if state.stage == Stage::Aborting => {
                    Ok(self.delete_state(*rev, 0).await?.then_some(()))
                }
                Some(_) => Err(ControlPlaneError::Invalid(
                    "the upgrade record changed during the abort".to_owned(),
                )),
            }
        })
        .await?;
        Ok(false)
    }

    /// Deletes every layout-2 key while `admin/layout` has revision
    /// `layout_rev` (0: absent) and the state record is unchanged.
    async fn delete_layout2(&self, layout_rev: u64) -> ControlPlaneResult<()> {
        self.retrying(|| async {
            let read = self.read().await?;
            if read.l2.is_empty() {
                return Ok(Some(()));
            }
            let mut success: Vec<Json> = LAYOUT2_RANGES
                .iter()
                .map(|name| self.delete_prefix(name))
                .collect();
            success.push(json!({"request_delete_range": {"key": self.b64(codec::MEMBERS_NAME)}}));
            let request = json!({
                "compare": [
                    self.cmp(LAYOUT_KEY, layout_rev),
                    self.cmp(UPGRADE_NAME, read.state_rev()),
                ],
                "success": success,
            });
            Ok(self.txn(&request).await?.then_some(()))
        })
        .await
    }

    /// Step 9: after the observation period, deletes the layout-1 keys and
    /// the role `knotrel-write`. `backup_digest` is [`layout1_digest`] of
    /// the second verified backup; it must equal the live one. Returns
    /// `true`, changing nothing and checking no digest, when layout 2 is in
    /// force with no upgrade recorded: a finalization already finished
    /// (or the cluster was set up on layout 2).
    pub(crate) async fn finalize(&self, backup_digest: &str) -> ControlPlaneResult<bool> {
        let Some(layout_rev) = self
            .retrying(|| async {
                let read = self.read().await?;
                if read.version()? != 2 {
                    return Err(ControlPlaneError::Invalid(
                        "the cluster is not on layout 2".to_owned(),
                    ));
                }
                let Some((state, rev)) = &read.state else {
                    nothing_in_progress(&read, 2)?;
                    return Ok(Some(None));
                };
                match state.stage {
                    Stage::Finalizing => return Ok(Some(Some(read.layout_rev()))),
                    Stage::Live => {}
                    stage => {
                        return Err(ControlPlaneError::Invalid(format!(
                            "an operation in stage {} is in progress",
                            stage.name()
                        )));
                    }
                }
                if read.layout1_digest != backup_digest {
                    return Err(ControlPlaneError::Invalid(format!(
                        "the backup digest {backup_digest} does not match the live layout-1 \
                         digest {}: take and verify a new backup",
                        read.layout1_digest
                    )));
                }
                let finalizing = UpgradeState {
                    stage: Stage::Finalizing,
                    ..state.clone()
                };
                Ok(self
                    .put_state(&finalizing, *rev, read.layout_rev())
                    .await?
                    .then_some(Some(read.layout_rev())))
            })
            .await?
        else {
            return Ok(true);
        };
        let batch = self.store.max_txn_ops.saturating_sub(2).max(1);
        for families in LAYOUT1_FAMILIES.chunks(batch) {
            self.retrying(|| async {
                let read = self.read().await?;
                let request = json!({
                    "compare": [
                        self.cmp(LAYOUT_KEY, layout_rev),
                        self.cmp(UPGRADE_NAME, read.state_rev()),
                    ],
                    "success": families.iter().map(|name| self.delete_prefix(name)).collect::<Vec<_>>(),
                });
                Ok(self.txn(&request).await?.then_some(()))
            })
            .await?;
        }
        self.until_applied(
            "/v3/auth/role/delete",
            &json!({"role": WRITE_ROLE}),
            &["role name not found"],
        )
        .await?;
        self.retrying(|| async {
            let read = self.read().await?;
            match &read.state {
                None => Ok(Some(())),
                Some((state, rev)) if state.stage == Stage::Finalizing => {
                    Ok(self.delete_state(*rev, layout_rev).await?.then_some(()))
                }
                Some(_) => Err(ControlPlaneError::Invalid(
                    "the upgrade record changed during the finalization".to_owned(),
                )),
            }
        })
        .await?;
        Ok(false)
    }

    // ----- Rollback -------------------------------------------------------------

    /// Rolls layout 2 back to layout 1 before finalization: see the module
    /// documentation. Every node must be stopped. Run it again after any
    /// interruption. On layout 1 with no upgrade recorded it changes
    /// nothing and returns [`RolledBack::already`] `true`: a rollback
    /// already finished, or none was needed.
    pub(crate) async fn rollback(&self) -> ControlPlaneResult<RolledBack> {
        // Enter the stage, recording the provisioned nodes.
        let Some((nodes, switched)) = self
            .retrying(|| async {
                let read = self.read().await?;
                let version = read.version()?;
                let Some((state, rev)) = &read.state else {
                    if version == 1 {
                        nothing_in_progress(&read, 1)?;
                        return Ok(Some(None));
                    }
                    return Err(ControlPlaneError::Invalid(
                        "no upgrade to roll back: layout 2 is in force with no upgrade recorded \
                         (finalized, or set up on layout 2)"
                            .to_owned(),
                    ));
                };
                match (version, state.stage) {
                    (_, Stage::RollingBack) => {
                        return Ok(Some(Some((state.nodes.clone(), version == 1))));
                    }
                    (2, Stage::Live | Stage::Switched) => {}
                    (_, stage) => {
                        return Err(ControlPlaneError::Invalid(format!(
                            "cannot roll back in stage {} on layout {version}",
                            stage.name()
                        )));
                    }
                }
                if !read.leased.is_empty() {
                    return Err(refusal(
                        "nodes are running: stop every node first (keys held by a lease)",
                        &read.leased,
                    ));
                }
                // Refused here, before the freeze, while the nodes can still
                // start again and finish what stops the rollback.
                self.rollback_source().await?;
                let members = match read.l2.get(codec::MEMBERS_NAME) {
                    Some((bytes, _)) => {
                        codec::decode_members(&self.etcd_key(codec::MEMBERS_NAME), bytes)?
                    }
                    None => state.nodes.clone(),
                };
                let rolling = UpgradeState {
                    stage: Stage::RollingBack,
                    layout_id: state.layout_id,
                    nodes: members.clone(),
                };
                Ok(self
                    .put_state(&rolling, *rev, read.layout_rev())
                    .await?
                    .then_some(Some((members, false))))
            })
            .await?
        else {
            return Ok(RolledBack {
                already: true,
                ..RolledBack::default()
            });
        };
        let set: BTreeSet<ClusterNodeId> = nodes.iter().cloned().collect();
        let mut result = RolledBack::default();
        if !switched {
            self.freeze_layout2(&nodes).await?;
        }
        let read = self.read().await?;
        if !read.leased.is_empty() {
            return Err(refusal(
                "nodes are running: stop every node first (keys held by a lease)",
                &read.leased,
            ));
        }
        let quiet_since = Instant::now();
        if read.version()? == 2 {
            result = self.rewrite_layout1(&set).await?;
        } else {
            // Switched back already: layout 1 was verified before the switch.
            let manifest = read.layout1_manifest(&set)?;
            result.manifest_digest = manifest.digest();
            result.graphs = manifest.graphs.len();
        }
        self.delete_layout2(0).await?;
        self.wait_quiet(quiet_since).await;
        self.restore_layout1(&nodes).await?;
        self.retrying(|| async {
            let read = self.read().await?;
            match &read.state {
                None => Ok(Some(())),
                Some((state, rev)) if state.stage == Stage::RollingBack => {
                    Ok(self.delete_state(*rev, 0).await?.then_some(()))
                }
                Some(_) => Err(ControlPlaneError::Invalid(
                    "the upgrade record changed during the rollback".to_owned(),
                )),
            }
        })
        .await?;
        Ok(result)
    }

    /// The rollback's rewrite: layout 1 from layout 2's logical view,
    /// verified, then `admin/layout` deleted.
    /// The layout-2 logical view a rollback writes back to layout 1, and
    /// the graphs it drops; refused while operations are in flight or a
    /// graph is contested. Writes nothing.
    async fn rollback_source(&self) -> ControlPlaneResult<(Logical, Vec<GraphId>)> {
        let (logical, contested, dropped) = self
            .retrying(|| async {
                self.store
                    .whole(|plane| {
                        let reader = Reader::untracked(&plane.kv, &plane.ring);
                        let mut contested = Vec::new();
                        let mut dropped = Vec::new();
                        for g in reader.all_graphs() {
                            match reader.current(&g) {
                                Current::Contested => contested.push(g),
                                Current::Absent
                                    if plane.kv.users().iter().any(|x| {
                                        plane.kv.get(&graph_key(x, &g)).is_some_and(|entry| {
                                            !matches!(&entry.value, Value::Record(record)
                                                if record.phase == Phase::Tombstone)
                                        })
                                    }) =>
                                {
                                    dropped.push(g);
                                }
                                _ => {}
                            }
                        }
                        (layout2::materialize(plane), contested, dropped)
                    })
                    .await
                    .map(|(_, found)| Some(found))
            })
            .await?;
        let mut problems = Vec::new();
        if !contested.is_empty() {
            problems.push(format!("contested graphs {contested:?}"));
        }
        // Layout 1 holds no replica set (ADR 0056 decision 8).
        let replicated: Vec<&GraphId> = logical
            .graphs
            .iter()
            .filter(|(_, entry)| entry.value.replica_set.is_some())
            .map(|(g, _)| g)
            .collect();
        if !replicated.is_empty() {
            problems.push(format!("replicated graphs {replicated:?}"));
        }
        for (what, count) in [
            ("claims", logical.claims.len()),
            ("migrations", logical.migrations.len()),
            ("registrations", logical.nodes.len()),
            ("drains", logical.drains.len()),
            ("moves", logical.moves.len()),
        ] {
            if count > 0 {
                problems.push(format!("{count} {what}"));
            }
        }
        if !problems.is_empty() {
            return Err(refusal(
                "layout 2 cannot be rolled back while operations are in flight",
                &problems,
            ));
        }
        Ok((logical, dropped))
    }

    async fn rewrite_layout1(
        &self,
        nodes: &BTreeSet<ClusterNodeId>,
    ) -> ControlPlaneResult<RolledBack> {
        let (logical, dropped) = self.rollback_source().await?;
        let manifest = Manifest::of_logical(&logical);
        let layout = self.store.etcd.layout.clone();
        let target = layout1_target(&manifest, &layout);
        let batch = self.store.max_txn_ops.saturating_sub(2).max(1);
        self.retrying(|| async {
            let read = self.read().await?;
            let layout_rev = read.layout_rev();
            if read.version()? != 2 {
                return Err(ControlPlaneError::Invalid(
                    "admin/layout changed during the rollback".to_owned(),
                ));
            }
            let mut ops = Vec::new();
            for (key, value) in &target {
                if read.l1_data.get(key) != Some(value) {
                    ops.push(json!({"request_put": {
                        "key": base64_encode(key.as_bytes()),
                        "value": base64_encode(value),
                    }}));
                }
            }
            for key in read.l1_data.keys() {
                if !target.contains_key(key) {
                    ops.push(
                        json!({"request_delete_range": {"key": base64_encode(key.as_bytes())}}),
                    );
                }
            }
            for chunk in ops.chunks(batch) {
                let request = json!({
                    "compare": [
                        self.cmp(LAYOUT_KEY, layout_rev),
                        self.cmp(UPGRADE_NAME, read.state_rev()),
                    ],
                    "success": chunk,
                });
                if !self.txn(&request).await? {
                    return Ok(None);
                }
            }
            Ok(Some(()))
        })
        .await?;
        // Verify layout 1 against layout 2's manifest, then switch.
        self.retrying(|| async {
            let read = self.read().await?;
            let found = read.layout1_manifest(nodes)?;
            if found != manifest {
                return Err(refusal(
                    "layout 1 as rewritten does not match layout 2 (run the rollback again, \
                     or restore the backup)",
                    &manifest.differences(&found),
                ));
            }
            if read.version()? == 1 {
                return Ok(Some(()));
            }
            let request = json!({
                "compare": [
                    self.cmp(LAYOUT_KEY, read.layout_rev()),
                    self.cmp(UPGRADE_NAME, read.state_rev()),
                ],
                "success": [{"request_delete_range": {"key": self.b64(LAYOUT_KEY)}}],
            });
            Ok(self.txn(&request).await?.then_some(()))
        })
        .await?;
        Ok(RolledBack {
            manifest_digest: manifest.digest(),
            graphs: manifest.graphs.len(),
            dropped,
            already: false,
        })
    }
}

/// A random, non-zero layout identifier (ADR 0045 decision 4, field 2).
fn new_layout_id() -> ControlPlaneResult<u64> {
    let random = SystemRandom::new();
    loop {
        let mut bytes = [0; 8];
        random.fill(&mut bytes).map_err(|_| {
            ControlPlaneError::Unavailable("the system random source failed".to_owned())
        })?;
        let id = u64::from_be_bytes(bytes);
        if id != 0 {
            return Ok(id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(name: &str) -> ClusterNodeId {
        ClusterNodeId::new(name).unwrap()
    }

    fn entry(g: &str, owner: &str, epoch: u64, tenant: &TenantId) -> CatalogEntry {
        CatalogEntry {
            graph: GraphId::new(g).unwrap(),
            tenant: tenant.clone(),
            record: format!("record of {g}"),
            owner: node(owner),
            epoch: Epoch::new(epoch),
            state: GraphState::Active,
            created_at_ms: 5,
            replica_set: None,
        }
    }

    #[test]
    fn the_state_record_round_trips_and_refuses_unknown_values() {
        for stage in [
            Stage::Frozen,
            Stage::Switched,
            Stage::Live,
            Stage::Finalizing,
            Stage::RollingBack,
            Stage::Aborting,
        ] {
            let state = UpgradeState {
                stage,
                layout_id: u64::MAX,
                nodes: vec![node("a"), node("b")],
            };
            assert_eq!(decode_state("k", &encode_state(&state)).unwrap(), state);
        }
        for bad in [
            &b"x"[..],
            br#"{"v":2,"kind":"upgrade"}"#,
            br#"{"v":1,"kind":"upgrade","stage":"odd","layout_id":"1","nodes":[]}"#,
            br#"{"v":1,"kind":"upgrade","stage":"live","nodes":[]}"#,
            br#"{"v":1,"kind":"upgrade","stage":"live","layout_id":"1","nodes":["bad id"]}"#,
        ] {
            assert!(decode_state("k", bad).is_err());
        }
    }

    #[test]
    fn a_stale_token_is_retried_and_a_refusal_is_final() {
        let status = |code, message: &str| Failure::Status {
            code,
            message: message.to_owned(),
        };
        let stale = status(3, "etcdserver: revision of auth store is old");
        assert!(matches!(
            Upgrade::write_error(stale),
            ControlPlaneError::Unavailable(_)
        ));
        assert!(matches!(
            Upgrade::write_error(status(16, "etcdserver: invalid auth token")),
            ControlPlaneError::Unavailable(_)
        ));
        assert!(matches!(
            Upgrade::write_error(status(7, "etcdserver: permission denied")),
            ControlPlaneError::Invalid(_)
        ));
        assert!(matches!(
            Upgrade::write_error(status(3, "etcdserver: too many operations in txn request")),
            ControlPlaneError::Invalid(_)
        ));
    }

    #[test]
    fn the_manifest_digest_covers_every_field() {
        let t = TenantId::named("acme").unwrap();
        let mut manifest = Manifest::default();
        manifest
            .graphs
            .insert(GraphId::new("g").unwrap(), entry("g", "a", 3, &t));
        manifest.tenants.insert(
            t.clone(),
            TenantManifest {
                graphs: 1,
                creations: Vec::new(),
            },
        );
        let digest = manifest.digest();
        assert_eq!(digest.len(), 64);
        let mut changed = manifest.clone();
        changed.graphs.values_mut().next().unwrap().epoch = Epoch::new(4);
        assert_ne!(changed.digest(), digest);
        let mut changed = manifest.clone();
        changed.graphs.values_mut().next().unwrap().owner = node("b");
        assert_ne!(changed.digest(), digest);
        let mut changed = manifest.clone();
        changed.tenants.values_mut().next().unwrap().graphs = 2;
        assert_ne!(changed.digest(), digest);
        assert_eq!(manifest.differences(&manifest), Vec::<String>::new());
        assert_eq!(manifest.differences(&changed).len(), 1);
    }

    /// The upgraded store, on the model's store, reads back as the
    /// manifest: owners, epochs, tenants and reservations.
    #[test]
    fn the_target_reads_back_as_the_manifest_on_the_model() {
        use crate::layout2::kv::Kv as ModelKv;
        use crate::layout2::ops::Plane;
        use crate::layout2::values::Keyring;
        use crate::model::Reservation;

        let local = TenantId::local_default();
        let acme = TenantId::named("acme").unwrap();
        let mut manifest = Manifest::default();
        for (g, owner, epoch, tenant) in [
            ("g1", "a", 1, &local),
            ("g2", "b", 7, &local),
            ("g3", "a", 2, &acme),
        ] {
            manifest
                .graphs
                .insert(GraphId::new(g).unwrap(), entry(g, owner, epoch, tenant));
        }
        let loading = manifest
            .graphs
            .get_mut(&GraphId::new("g3").unwrap())
            .unwrap();
        loading.state = GraphState::Loading;
        let creation = |g: &str, t: &TenantId| CreationEntry {
            tenant: t.clone(),
            key: crate::ids::CreationKey::new(format!("k-{g}")).unwrap(),
            digest: crate::ids::RequestDigest::new([3; 32]).unwrap(),
            graph: GraphId::new(g).unwrap(),
            created_at_ms: 9,
        };
        manifest.tenants.insert(
            local.clone(),
            TenantManifest {
                graphs: 2,
                creations: vec![creation("g2", &local), creation("gone", &local)],
            },
        );
        manifest.tenants.insert(
            acme.clone(),
            TenantManifest {
                graphs: 1,
                creations: Vec::new(),
            },
        );
        manifest
            .tenants
            .insert(TenantId::named("empty").unwrap(), TenantManifest::default());
        manifest.reservations.insert(
            node("a"),
            vec![Reservation {
                graph: GraphId::new("g3").unwrap(),
                tenant: acme.clone(),
                bytes: 10,
                created_at_ms: 9,
            }],
        );
        let nodes: Vec<NodeKey> = ["c", "a", "b"]
            .iter()
            .map(|name| NodeKey {
                node: node(name),
                public_key: vec![u8::try_from(name.len()).unwrap(); 32],
            })
            .collect();
        let target = layout2_target(&manifest, &nodes);
        let mut kv = ModelKv::default();
        for x in ["a", "b", "c"] {
            kv.add_user(node(x));
        }
        for (name, bytes) in &target {
            if name == codec::MEMBERS_NAME || name.starts_with("admin/keys/") {
                continue;
            }
            let (value, _) = codec::decode(name, bytes);
            kv.seed(name.clone(), value);
        }
        let plane = Plane::for_snapshot(kv, Keyring::default(), None, 0);
        let logical = layout2::materialize(&plane);
        assert_eq!(Manifest::of_logical(&logical), manifest);
        assert!(logical.claims.is_empty() && logical.nodes.is_empty());
    }
}
