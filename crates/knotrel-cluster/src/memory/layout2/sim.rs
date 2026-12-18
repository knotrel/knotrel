//! The #409 model gate (W1): a deterministic simulator of layout 2 with
//! honest nodes, one compromised node, the operator and injected faults,
//! checking P1 to P5 after every event.
//!
//! # What runs
//!
//! - **Honest nodes** follow the protocol through the real transitions:
//!   each reads a layout-2 logical view, runs the shared rule of
//!   `rules.rs`, and sends the transaction [`ops::prepare`] builds for its
//!   designated writer. A request may be delivered at once or later, after
//!   any other events (delayed delivery), so other actors interleave
//!   between a read and its transaction. A node keeps a local deadline from
//!   the send time of its last confirmed keep-alive, on its own drifting
//!   clock (ADR 0026 decision 4), serves writes only before it, and keeps a
//!   durable log of the writes it acknowledged (for P3).
//! - **The compromised node** `n` keeps any lease alive, binds its keys to
//!   any lease, revokes leases, writes anything under its own prefix
//!   (records with replayed or self-signed receipts, claims, marks,
//!   migrations, move requests and replies, tenant counters,
//!   reservations, registrations) and tries writes outside it.
//! - **The operator** adopts graphs of lost owners (ADR 0031, with an
//!   operator record), rotates keys, and revokes keys with anchors
//!   (ADR 0045 decision 3).
//! - **Faults:** requests not delivered, answers lost, delayed delivery,
//!   partitions, crashes (volatile state lost, durable logs kept), pauses,
//!   lease expiry, and clock drift up to ρ.
//!
//! # The properties checked after every event
//!
//! - **P1:** at most one honest node serves writes for a graph, and it is
//!   the current record's node, holding the claim at the catalog epoch.
//! - **P2:** the catalog epoch of a graph in honest custody never falls.
//! - **P3:** every write an honest owner acknowledged is in the data of the
//!   graph's current honest holder.
//! - **P4:** an event of the compromised node changes nothing a reader
//!   shows for a graph in honest custody, and a graph's current record
//!   changes only through the protocol transition that should change it.
//! - **P5:** checked at the end of each run: with the attacker stopped, no
//!   faults and every node up, every graph in honest custody reaches a
//!   served, stable state within a bounded number of steps.
//!
//! A graph is in *attacker custody* once the compromised node created it,
//! or an honest node handed it to the compromised node, or the operator
//! adopted it to that node: from then on its owner may do anything to it,
//! which P1 to P5 do not constrain (ADR 0045 decision 8).
//!
//! # Reproducing a run
//!
//! Every run is a pure function of its class and seed. A failing sweep
//! prints both; `KNOTREL_GATE_SEED_START`, `KNOTREL_GATE_SEEDS` and
//! `KNOTREL_GATE_REPORT` (a file to append the results to) control the
//! ignored full sweeps, which run in bounded batches.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use crate::ids::{ClusterNodeId, Epoch, GraphId, LeaseId, TenantId};
use crate::model::{
    ClaimRequest, CutoverPosition, GraphState, MigrationRecord, MigrationState, MoveRequest,
    MoveRequestState, NewGraph, NewMigration, NewMoveRequest, NodeRegistration, ReservationRequest,
    Room,
};
use crate::plane::ControlPlaneResult;
use crate::rules::{self, Plan};
use crate::token::TransferToken;

use super::kv::{Cmp, Op, Principal, Txn};
use super::ops::{self, Mutation, Plane, Scope};
use super::reader::{Current, Justification, LogicalView, Reader};
use super::values::{
    KeyState, Kid, MigrationVal, MoveVal, OperatorKind, OperatorRule, Payload, Phase,
    ReaderMutation, Receipt, Record, Reply, Signer, TenantVal, Value, alive_key, claim_key,
    drain_key, graph_key, mark_key, migration_key, move_key, node_key, operator_key, reply_key,
    reservations_key, signing_key_key, tenant_key,
};

// ----- Parameters ---------------------------------------------------------------

/// Lease time to live.
const TTL_MS: u64 = 10_000;
/// The clock-rate bound ρ, in parts per million (1 %).
const RHO_PPM: u64 = 10_000;
/// ADR 0043's T_live.
const T_LIVE_MS: u64 = 6_000;
/// Steps of the faulty phase of a run.
const STEPS: usize = 120;
/// Steps the healing phase may take before P5 fails.
const HEAL_STEPS: usize = 400;

/// `x` × (1 − ρ), rounded down.
fn shrink(x: u64) -> u64 {
    x - (x * RHO_PPM).div_ceil(1_000_000)
}

/// `x` × (1 + ρ), rounded up.
fn stretch(x: u64) -> u64 {
    x + (x * RHO_PPM).div_ceil(1_000_000)
}

// ----- Deterministic randomness ---------------------------------------------------

/// SplitMix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        if n == 0 { 0 } else { self.next() % n }
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[usize::try_from(self.below(items.len() as u64)).expect("small")]
    }
}

// ----- Coverage -------------------------------------------------------------------

/// A transition of the protocol, for the coverage matrix.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Transition {
    Register,
    KeepAlive,
    Create,
    Activate,
    Claim,
    Release,
    Begin,
    Cutover,
    Commit,
    TakeOver,
    Abort,
    Clear,
    Resign,
    MarkDeleting,
    Remove,
    RequestMove,
    FailMove,
    RemoveMove,
    Adopt,
    Rotate,
    Revoke,
    Alive,
    Promote,
}

/// A fault (or condition) that affected one request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum FaultKind {
    None,
    Unavailable,
    LostAnswer,
    Delayed,
    AttackerInterleaved,
    Partition,
    Crash,
    Pause,
    LeaseExpiry,
    Drift,
    /// A request of several transactions stops after the first: an
    /// operator record lands, its candidate's transaction never does.
    Interrupted,
}

/// Attempts and applied transactions per transition and fault.
#[derive(Clone, Debug, Default)]
pub(crate) struct Coverage {
    pub(crate) cells: BTreeMap<(Transition, FaultKind), (u64, u64)>,
}

impl Coverage {
    fn record(&mut self, transition: Transition, tags: &BTreeSet<FaultKind>, applied: bool) {
        let tags: Vec<FaultKind> = if tags.is_empty() {
            vec![FaultKind::None]
        } else {
            tags.iter().copied().collect()
        };
        for tag in tags {
            let cell = self.cells.entry((transition, tag)).or_default();
            cell.0 += 1;
            cell.1 += u64::from(applied);
        }
    }

    fn merge(&mut self, other: &Self) {
        for (key, (attempts, applied)) in &other.cells {
            let cell = self.cells.entry(*key).or_default();
            cell.0 += attempts;
            cell.1 += applied;
        }
    }
}

// ----- Nodes ----------------------------------------------------------------------

/// What an honest node believes about one graph (volatile).
#[derive(Clone, Debug, Default)]
struct Belief {
    epoch: Epoch,
    claimed: bool,
    frozen: bool,
}

#[derive(Clone, Debug)]
struct Node {
    up: bool,
    lease: Option<LeaseId>,
    /// Serves only while its local clock is before this.
    deadline: u64,
    /// ADR 0043: the local deadline from the last confirmed liveness write.
    alive_deadline: u64,
    drift_ppm: i64,
    partitioned_until: u64,
    paused_until: u64,
    /// Faults its next requests meet.
    faults: Vec<FaultKind>,
    beliefs: BTreeMap<GraphId, Belief>,
    /// Durable: the acknowledged writes of each graph it owns or owned.
    data: BTreeMap<GraphId, Vec<u64>>,
    /// Durable: a destination's copy, by move ID.
    copies: BTreeMap<GraphId, (u64, Vec<u64>)>,
    /// Durable: the receipts it signed (its audit log).
    signed: Vec<Receipt>,
    /// Pauses and partitions seen since each pending request was prepared.
    events: u64,
}

impl Node {
    fn local(&self, now: u64) -> u64 {
        let rate = 1_000_000i128 + i128::from(self.drift_ppm);
        u64::try_from(i128::from(now) * rate / 1_000_000).unwrap_or(0)
    }

    fn reachable(&self, now: u64) -> bool {
        self.up && now >= self.partitioned_until
    }

    fn active(&self, now: u64) -> bool {
        self.up && now >= self.paused_until
    }
}

// ----- Requests in flight ------------------------------------------------------------

/// What a node does when its request is answered.
#[derive(Clone, Debug)]
enum Effect {
    None,
    KeepAlive {
        send_local: u64,
        lease: LeaseId,
    },
    /// The claim is attached to `lease`: the node serves under it only.
    Claimed {
        graph: GraphId,
        lease: LeaseId,
    },
    TookOver {
        graph: GraphId,
        position: u64,
        lease: LeaseId,
    },
    Released {
        graph: GraphId,
    },
    Cutover,
    Alive {
        send_local: u64,
    },
}

/// A request sent but not yet delivered.
struct Pending {
    node: ClusterNodeId,
    graph: Option<GraphId>,
    transition: Transition,
    request: Request,
    effect: Effect,
    tags: BTreeSet<FaultKind>,
    prepared_step: usize,
    /// Event counters at preparation, to tag what happened meanwhile.
    attacker_steps: u64,
    expiries: u64,
}

/// What a request does at delivery.
enum Request {
    Txns(Vec<Txn>),
    KeepAlive(LeaseId),
}

// ----- Snapshots for the checks ----------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
enum PhaseKind {
    Holding,
    Handed(ClusterNodeId),
    Tombstone,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Cur {
    Absent,
    Contested,
    Holder {
        node: ClusterNodeId,
        phase: PhaseKind,
        received: Epoch,
    },
}

/// What a reader shows for one graph, without revisions.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Snap {
    current: Cur,
    entry: Option<(ClusterNodeId, Epoch, GraphState, String)>,
    claim: Option<(ClusterNodeId, Epoch)>,
    migration: Option<MigrationRecord>,
    request: Option<MoveRequest>,
}

fn snap(plane: &Plane, g: &GraphId) -> Snap {
    let reader = Reader::untracked(&plane.kv, &plane.ring);
    let current = match reader.current(g) {
        Current::Absent => Cur::Absent,
        Current::Contested => Cur::Contested,
        Current::Holder { node, record, .. } => Cur::Holder {
            node,
            phase: match record.phase {
                Phase::Holding => PhaseKind::Holding,
                Phase::Handed { to, .. } => PhaseKind::Handed(to),
                Phase::Tombstone => PhaseKind::Tombstone,
            },
            received: record.received,
        },
    };
    Snap {
        current: current.clone(),
        entry: reader.entry(g).map(|entry| {
            let entry = entry.value;
            (entry.owner, entry.epoch, entry.state, entry.record)
        }),
        claim: reader
            .claim(g)
            .map(|claim| (claim.value.owner, claim.value.epoch)),
        // The previous source's committed record, shown after a take-over,
        // is terminal and its source may withdraw it (a documented
        // residual): only the holder's own migration is compared.
        migration: reader
            .migration(g)
            .filter(|shown| matches!(&current, Cur::Holder { node, .. } if *node == shown.source))
            .map(|shown| shown.record.value),
        request: reader.move_request(g).map(|shown| shown.request.value),
    }
}

// ----- Classes ------------------------------------------------------------------------

/// A scenario class of the gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Class {
    /// Handovers among honest nodes and the attacker, with request faults
    /// and interleaving.
    Handovers,
    /// The attacker created the graph, or held it in the middle of its
    /// history, then handed it away (the two ADR 0037 counterexamples).
    AttackerHistory,
    /// Crashes, partitions, pauses, lease expiry and clock drift.
    NodeFaults,
    /// Lost owners adopted through operator records.
    Adoption,
    /// Creation, deletion and move requests.
    Lifecycle,
    /// Key rotation and revocation with anchors, during handovers.
    KeyLifecycle,
    /// A leaked signing key: the measured residual (not a pass class).
    KeyCompromise,
    /// ADR 0043: liveness key and promotion without the claim gone.
    LivenessPromotion,
}

/// A deliberate defect, to check that the gate catches it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Defect {
    Plane(Mutation),
    Reader(ReaderMutation),
    /// The operator revokes a key without writing anchors first.
    RevokeWithoutAnchors,
    /// ADR 0045's rotation: the operator retires a key while a handover it
    /// signed is untaken, and nothing is signed again.
    RetireInFlight,
    /// Clocks run slower than 1 − ρ (three times the bound).
    DriftPastRho,
    /// ADR 0045 decision 2.3: one operator record per graph and kind,
    /// overwritten by the next one (superseded by ADR 0047).
    OperatorRecordsPerGraph,
    /// ADR 0043 PO1 as written: a liveness write confirmed after D_alive
    /// lapsed lets the leader serve again without a read.
    AliveResumeWithoutRead,
}

/// How a leaked key is handled (key-compromise class).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LeakResponse {
    /// No revocation.
    None,
    /// Revocation with anchors for every current record justified by a
    /// receipt under the key, as ADR 0045 decision 3 states it.
    AnchorAll,
    /// Revocation with anchors only for receipts the key's owner confirms
    /// from its own log of signed receipts.
    AnchorConfirmed,
    /// Revocation when the key's owner cannot confirm: its log is lost, so
    /// nothing is anchored (ADR 0047 decision 6).
    LogLost,
    /// Revocation with part of the log lost: about half of its payloads
    /// are missing, chosen by the seed.
    LogPartial,
}

/// The ADR 0047 revocation procedure (decision 6) for key `kid` of
/// `node`: anchors, then marks the key revoked. For each graph in `graphs`,
/// the anchored record is the one that will be current once the key is
/// revoked: the current record of the view in which receipts under `kid`
/// count only if confirmed (all of them, if `confirmed` is `None`, as
/// ADR 0045 decision 3 states it; none, if the log is lost). It is anchored
/// when a receipt under `kid` justifies it. The anchor's write condition is
/// judged in the same view, so a forged record that ties with or beats the
/// honest holder today does not block it. Returns the anchored graphs.
fn revoke_with_anchors(
    plane: &mut Plane,
    graphs: &[GraphId],
    node: &ClusterNodeId,
    kid: &Kid,
    confirmed: Option<&[Receipt]>,
) -> Vec<GraphId> {
    let confirmed = confirmed.map(<[Receipt]>::to_vec);
    let mut txns = Vec::new();
    for g in graphs {
        let view = || Reader::new(&plane.kv, &plane.ring).revoking(kid.clone(), confirmed.clone());
        if let Current::Holder {
            node: holder,
            record,
            justification: Justification::Receipt(receipt),
            ..
        } = view().current(g)
            && receipt.payload.kid == *kid
            && let Ok(txn) = ops::operator_write_with(
                view(),
                plane,
                OperatorKind::Anchor,
                g,
                Epoch::new(record.received.get() - 1),
                &holder,
            )
        {
            txns.push((g.clone(), txn));
        }
    }
    let mut anchored = Vec::new();
    for (g, txn) in txns {
        // The same operator rule as adoptions and promotions
        // (ADR 0047 decision 4).
        if plane.kv.apply(&txn).is_ok() {
            anchored.push(g);
        }
    }
    plane
        .kv
        .apply(&Txn {
            actor: Principal::Operator,
            cmps: Vec::new(),
            ops: vec![Op::Put {
                key: signing_key_key(node, kid),
                value: Value::Key(KeyState::Revoked),
                lease: None,
            }],
        })
        .expect("the operator writes admin/");
    anchored
}

/// The outcome of one run.
#[derive(Clone, Debug, Default)]
pub(crate) struct Outcome {
    pub(crate) steps: usize,
    pub(crate) transactions: u64,
    pub(crate) violation: Option<String>,
    /// Key-compromise class: whether the leaked key took a graph.
    pub(crate) stolen: bool,
    /// ADR 0043 counters.
    pub(crate) promotions: u64,
    pub(crate) promotion_attempts: u64,
    pub(crate) promotions_refused_by_lost_alive: u64,
    pub(crate) promotions_while_alive: u64,
    pub(crate) promotions_after_role_revoke: u64,
    pub(crate) promotions_after_lease_revoke_only: u64,
    /// Steps at which a node served while still the current holder but
    /// without its claim, because the operator revoked its lease (ADR 0043):
    /// the claim clause of P1 cannot hold then, under any lease-based
    /// layout. Counted, not hidden; every other P1 breach fails the run.
    pub(crate) claim_gap_after_operator_lease_revoke: u64,
    /// Each claim-gap window that ended: its length in steps (clock
    /// advances) and in model milliseconds. A window still open at the
    /// end of the run is closed there.
    pub(crate) claim_gap_windows: Vec<(u64, u64)>,
    /// ADR 0047 decision 6: graphs whose holder the operator confirmed
    /// outside the protocol before revoking, holders it stopped instead,
    /// and unheld graphs adopted after the revocation.
    pub(crate) unconfirmed_confirmed: u64,
    pub(crate) unconfirmed_stopped: u64,
    pub(crate) unheld_adopted: u64,
    pub(crate) coverage: Coverage,
}

// ----- The world ---------------------------------------------------------------------

struct World {
    class: Class,
    defect: Option<Defect>,
    leak_response: LeakResponse,
    rng: Rng,
    plane: Plane,
    now: u64,
    step: usize,
    /// Clock advances so far, faulty and healing phases together.
    ticks: u64,
    /// Open claim-gap windows: node and graph, and the tick and time they
    /// opened at.
    gap_open: BTreeMap<(ClusterNodeId, GraphId), (u64, u64)>,
    nodes: BTreeMap<ClusterNodeId, Node>,
    attacker: ClusterNodeId,
    honest: Vec<ClusterNodeId>,
    pending: Vec<Pending>,
    /// Graphs the compromised node may do anything to.
    attacker_custody: BTreeSet<GraphId>,
    /// Graph identifiers the run uses.
    pool: Vec<GraphId>,
    /// Acknowledged writes of each graph, in order.
    acked: BTreeMap<GraphId, Vec<u64>>,
    next_write: u64,
    last_epoch: BTreeMap<GraphId, Epoch>,
    snaps: BTreeMap<GraphId, Snap>,
    attacker_steps: u64,
    expiries: u64,
    healing: bool,
    attacker_active: bool,
    leaked: Option<Signer>,
    leak_victim: Option<ClusterNodeId>,
    leak_revoke_at: Option<usize>,
    /// Whether the leaked key has been revoked.
    leak_revoked: bool,
    /// The receipts the key's owner confirms from its signed log, once the
    /// revocation started (`None` inside: every receipt, ADR 0045).
    leak_confirmed: Option<Option<Vec<Receipt>>>,
    /// ADR 0047 decision 6: resolve every graph the key's owner cannot
    /// confirm before the revocation (false: the rule before the fix).
    resolve_unconfirmed: bool,
    /// Receipts whose holder the operator confirmed outside the protocol.
    operator_confirmed: Vec<Receipt>,
    /// Holders the operator stopped (lease and write role revoked) instead.
    stopped: BTreeSet<ClusterNodeId>,
    /// The graphs of stopped holders, to be left unheld at the revocation.
    to_unhold: BTreeSet<GraphId>,
    /// Graphs with no serving holder after the revocation, until an
    /// explicit adoption; with the highest epoch any node served at.
    unheld: BTreeMap<GraphId, Epoch>,
    /// Graphs the compromised node took with the leaked key (residual of
    /// the leak until revocation; see `steal_with_leak`).
    stolen_graphs: BTreeSet<GraphId>,
    /// Keys to retire later: (node, old kid).
    to_retire: Vec<(ClusterNodeId, Kid)>,
    /// ADR 0043: candidate observations (candidate, graph, leader, r_obs, t_obs local).
    observations: Vec<(ClusterNodeId, GraphId, ClusterNodeId, u64, u64)>,
    role_revoked: BTreeSet<ClusterNodeId>,
    lease_revoked_only: BTreeSet<ClusterNodeId>,
    last_alive_ok: BTreeMap<ClusterNodeId, u64>,
    outcome: Outcome,
    /// Prints every event (the debugging aid).
    trace: bool,
    /// Every claim, take-over and adoption is held for at least eight
    /// steps between its read and its transaction (mutation 4 runs).
    interleave_claims: bool,
}

fn id(name: &str) -> ClusterNodeId {
    ClusterNodeId::new(name).expect("valid node ID")
}

fn gid(name: &str) -> GraphId {
    GraphId::new(name).expect("valid graph ID")
}

fn tenant() -> TenantId {
    TenantId::local_default()
}

impl World {
    fn new(class: Class, seed: u64, defect: Option<Defect>, leak_response: LeakResponse) -> Self {
        let mut rng = Rng(seed ^ 0x6a09_e667_f3bc_c908);
        let mut plane = Plane::new(0x4b4e_4f54 ^ seed);
        match defect {
            Some(Defect::Plane(mutation)) => plane.mutation = Some(mutation),
            Some(Defect::Reader(mutation)) => plane.ring.mutation = Some(mutation),
            Some(Defect::OperatorRecordsPerGraph) => {
                plane.ring.operator_rule = OperatorRule::PerGraph
            }
            _ => {}
        }
        let honest: Vec<ClusterNodeId> = ["a", "b", "c"].into_iter().map(id).collect();
        let attacker = id("n");
        let mut nodes = BTreeMap::new();
        for x in honest.iter().chain(std::iter::once(&attacker)) {
            plane.provision(x);
            let drift_ppm = match (class, defect) {
                (_, Some(Defect::DriftPastRho)) => -3 * RHO_PPM as i64,
                (Class::NodeFaults | Class::LivenessPromotion, _) => {
                    // Anywhere in [−ρ, +ρ], edges included.
                    match rng.below(4) {
                        0 => -(RHO_PPM as i64),
                        1 => RHO_PPM as i64,
                        _ => rng.below(2 * RHO_PPM + 1) as i64 - RHO_PPM as i64,
                    }
                }
                _ => 0,
            };
            nodes.insert(
                x.clone(),
                Node {
                    up: true,
                    lease: None,
                    deadline: 0,
                    alive_deadline: 0,
                    drift_ppm,
                    partitioned_until: 0,
                    paused_until: 0,
                    faults: Vec::new(),
                    beliefs: BTreeMap::new(),
                    data: BTreeMap::new(),
                    copies: BTreeMap::new(),
                    signed: Vec::new(),
                    events: 0,
                },
            );
        }
        let pool = ["g1", "g2", "g3", "g/4"].into_iter().map(gid).collect();
        Self {
            class,
            defect,
            leak_response,
            rng,
            plane,
            now: 0,
            step: 0,
            ticks: 0,
            gap_open: BTreeMap::new(),
            nodes,
            attacker,
            honest,
            pending: Vec::new(),
            attacker_custody: BTreeSet::new(),
            pool,
            acked: BTreeMap::new(),
            next_write: 1,
            last_epoch: BTreeMap::new(),
            snaps: BTreeMap::new(),
            attacker_steps: 0,
            expiries: 0,
            healing: false,
            attacker_active: true,
            leaked: None,
            leak_victim: None,
            leak_revoke_at: None,
            leak_revoked: false,
            leak_confirmed: None,
            resolve_unconfirmed: true,
            operator_confirmed: Vec::new(),
            stopped: BTreeSet::new(),
            to_unhold: BTreeSet::new(),
            unheld: BTreeMap::new(),
            stolen_graphs: BTreeSet::new(),
            to_retire: Vec::new(),
            observations: Vec::new(),
            role_revoked: BTreeSet::new(),
            lease_revoked_only: BTreeSet::new(),
            last_alive_ok: BTreeMap::new(),
            outcome: Outcome::default(),
            trace: false,
            interleave_claims: false,
        }
    }

    fn reader(&self) -> Reader<'_> {
        Reader::untracked(&self.plane.kv, &self.plane.ring)
    }

    fn graphs(&self) -> Vec<GraphId> {
        let mut graphs: BTreeSet<GraphId> = self.pool.iter().cloned().collect();
        graphs.extend(self.reader().all_graphs());
        graphs.into_iter().collect()
    }

    fn node(&self, x: &ClusterNodeId) -> &Node {
        &self.nodes[x]
    }

    fn node_mut(&mut self, x: &ClusterNodeId) -> &mut Node {
        self.nodes.get_mut(x).expect("known node")
    }

    fn serving(&self, x: &ClusterNodeId, g: &GraphId) -> Option<Epoch> {
        let node = self.node(x);
        let belief = node.beliefs.get(g)?;
        let local = node.local(self.now);
        let alive_ok = self.class != Class::LivenessPromotion || local < node.alive_deadline;
        (node.up && belief.claimed && !belief.frozen && local < node.deadline && alive_ok)
            .then_some(belief.epoch)
    }

    fn busy(&self, x: &ClusterNodeId, g: &GraphId) -> bool {
        self.pending
            .iter()
            .any(|p| p.node == *x && p.graph.as_ref() == Some(g))
    }

    fn scope(&self, g: Option<&GraphId>) -> Scope {
        Scope {
            graphs: g.into_iter().cloned().collect(),
            tenants: vec![tenant()],
            nodes: self.nodes.keys().cloned().collect(),
        }
    }

    // ----- Sending -------------------------------------------------------------

    /// Prepares a rule as `writer`'s transition and sends it.
    #[allow(clippy::too_many_arguments)]
    fn send<T: Send + 'static>(
        &mut self,
        writer: &ClusterNodeId,
        graph: Option<&GraphId>,
        transition: Transition,
        effect: Effect,
        adopt: bool,
        rule: impl FnOnce(&LogicalView<'_, '_>) -> ControlPlaneResult<Plan<T>>,
    ) {
        let scope = self.scope(graph);
        let Ok(prepared) = ops::prepare(&self.plane, writer, adopt, &scope, rule) else {
            return;
        };
        if prepared.txns.is_empty() {
            return;
        }
        self.dispatch(
            writer,
            graph,
            transition,
            effect,
            Request::Txns(prepared.txns),
        );
    }

    fn dispatch(
        &mut self,
        writer: &ClusterNodeId,
        graph: Option<&GraphId>,
        transition: Transition,
        effect: Effect,
        request: Request,
    ) {
        let mut tags = BTreeSet::new();
        if self.node(writer).drift_ppm != 0 {
            tags.insert(FaultKind::Drift);
        }
        let pending = Pending {
            node: writer.clone(),
            graph: graph.cloned(),
            transition,
            request,
            effect,
            tags,
            prepared_step: self.step,
            attacker_steps: self.attacker_steps,
            expiries: self.expiries,
        };
        let forced = self.interleave_claims
            && !self.healing
            && matches!(
                transition,
                Transition::TakeOver | Transition::Adopt | Transition::Claim
            );
        let delay =
            forced || (!self.healing && self.class != Class::KeyCompromise && self.rng.chance(30));
        if delay {
            self.pending.push(pending);
        } else {
            self.deliver(pending);
        }
    }

    /// Delivers a request: applies its fault, then its transactions.
    fn deliver(&mut self, mut pending: Pending) {
        let x = pending.node.clone();
        if pending.prepared_step != self.step {
            pending.tags.insert(FaultKind::Delayed);
        }
        if pending.attacker_steps != self.attacker_steps {
            pending.tags.insert(FaultKind::AttackerInterleaved);
        }
        if pending.expiries != self.expiries {
            pending.tags.insert(FaultKind::LeaseExpiry);
        }
        let node = self.node(&x);
        if !node.up {
            pending.tags.insert(FaultKind::Crash);
        }
        if self.now < node.paused_until {
            pending.tags.insert(FaultKind::Pause);
        }
        let partitioned = self.now < node.partitioned_until;
        if partitioned {
            pending.tags.insert(FaultKind::Partition);
        }
        let fault = if node.up && !node.faults.is_empty() {
            Some(self.node_mut(&x).faults.remove(0))
        } else {
            None
        };
        if let Some(fault) = fault {
            pending.tags.insert(fault);
        }
        let interrupted = fault == Some(FaultKind::Interrupted);
        let delivered = !partitioned && fault != Some(FaultKind::Unavailable);
        let mut applied = false;
        if delivered {
            self.outcome.transactions += 1;
            applied = match &pending.request {
                Request::KeepAlive(lease) => self.plane.kv.keep_alive(*lease, self.now).is_some(),
                Request::Txns(txns) if interrupted => {
                    // Only the first part lands; the request reports failure.
                    if txns.len() > 1 {
                        let _ = self.plane.kv.apply(&txns[0]);
                    }
                    false
                }
                Request::Txns(txns) => txns.iter().all(|txn| self.plane.kv.apply(txn).is_ok()),
            };
        }
        self.outcome
            .coverage
            .record(pending.transition, &pending.tags, applied);
        if self.trace {
            eprintln!(
                "[{} t={}] {x} {:?} {:?} delivered={delivered} applied={applied} tags={:?}",
                self.step, self.now, pending.transition, pending.graph, pending.tags
            );
        }
        let answered =
            delivered && !interrupted && fault != Some(FaultKind::LostAnswer) && self.node(&x).up;
        if answered && applied {
            self.on_success(&x, pending.effect);
        } else if !applied || !answered {
            self.on_failure(&x, &pending.effect, delivered && applied);
        }
    }

    fn on_success(&mut self, x: &ClusterNodeId, effect: Effect) {
        let claim = |w: &Self, g: &GraphId| {
            w.reader()
                .claim(g)
                .filter(|claim| claim.value.owner == *x)
                .map(|claim| claim.value.epoch)
        };
        match effect {
            Effect::None | Effect::Cutover => {}
            Effect::KeepAlive { send_local, lease } => {
                let node = self.node_mut(x);
                if node.lease == Some(lease) {
                    node.deadline = node.deadline.max(send_local + shrink(TTL_MS) - 1);
                }
            }
            Effect::Claimed { graph, lease } => {
                // A claim under a lease the node no longer holds does not
                // let it serve: that lease's expiry removes the claim.
                if self.node(x).lease != Some(lease) {
                    return;
                }
                if let Some(epoch) = claim(self, &graph) {
                    let belief = self.node_mut(x).beliefs.entry(graph).or_default();
                    belief.claimed = true;
                    belief.epoch = epoch;
                }
            }
            Effect::TookOver {
                graph,
                position,
                lease,
            } => {
                if self.node(x).lease != Some(lease) {
                    return;
                }
                if let Some(epoch) = claim(self, &graph) {
                    self.load_copy(x, &graph, position);
                    let belief = self.node_mut(x).beliefs.entry(graph).or_default();
                    belief.claimed = true;
                    belief.frozen = false;
                    belief.epoch = epoch;
                }
            }
            Effect::Released { graph } => {
                self.node_mut(x).beliefs.entry(graph).or_default().claimed = false;
            }
            Effect::Alive { send_local } => {
                let lapsed = self.node(x).local(self.now) >= self.node(x).alive_deadline;
                let node = self.node_mut(x);
                node.alive_deadline = node.alive_deadline.max(send_local + shrink(T_LIVE_MS) - 1);
                self.last_alive_ok.insert(x.clone(), self.now);
                // ADR 0043 PO1 as amended by the gate: a liveness write
                // confirmed after D_alive lapsed may have been applied after
                // a promotion's T_p, so the leader serves again only after a
                // read, at a revision at least that write's, shows it still
                // the current holder with its claim at E.
                if lapsed && self.defect != Some(Defect::AliveResumeWithoutRead) {
                    let graphs: Vec<GraphId> = self.node(x).beliefs.keys().cloned().collect();
                    for g in graphs {
                        let reader = self.reader();
                        let epoch = self.node(x).beliefs[&g].epoch;
                        let still = matches!(reader.current(&g), Current::Holder { node, record, .. }
                            if node == *x && record.phase == Phase::Holding && record.epoch == epoch)
                            && reader
                                .claim(&g)
                                .is_some_and(|c| c.value.owner == *x && c.value.epoch == epoch);
                        drop(reader);
                        if !still {
                            self.node_mut(x).beliefs.get_mut(&g).expect("known").claimed = false;
                        }
                    }
                }
            }
        }
    }

    fn on_failure(&mut self, _x: &ClusterNodeId, _effect: &Effect, _applied: bool) {
        // Nodes reconcile from what they read: a failed cutover thaws
        // only when no request for the graph is in flight (see `reconcile`).
    }

    /// What `x` durably holds of `g`: the copy of the move its record
    /// received, if not yet loaded (its take-over's answer was lost), else
    /// its data.
    fn durable(&self, x: &ClusterNodeId, g: &GraphId) -> Vec<u64> {
        let node = self.node(x);
        let receipt = self
            .reader()
            .record(x, g)
            .and_then(|(record, _)| record.receipt.clone());
        if let (Some(receipt), Some((move_id, copy))) = (receipt, node.copies.get(g))
            && *move_id == receipt.payload.move_id
        {
            let p = usize::try_from(receipt.payload.position.0)
                .unwrap_or(0)
                .min(copy.len());
            return copy[..p].to_vec();
        }
        node.data.get(g).cloned().unwrap_or_default()
    }

    /// Loads the copy of the move `x`'s record received, if not loaded yet.
    fn load_received(&mut self, x: &ClusterNodeId, g: &GraphId) {
        let receipt = self
            .reader()
            .record(x, g)
            .and_then(|(record, _)| record.receipt.clone());
        if let Some(receipt) = receipt
            && self
                .node(x)
                .copies
                .get(g)
                .is_some_and(|(move_id, _)| *move_id == receipt.payload.move_id)
        {
            self.load_copy(x, g, receipt.payload.position.0);
        }
    }

    fn load_copy(&mut self, x: &ClusterNodeId, g: &GraphId, position: u64) {
        let node = self.node_mut(x);
        // Loading consumes the copy: a copy still present is not loaded.
        if let Some((_, copy)) = node.copies.remove(g) {
            let p = usize::try_from(position)
                .unwrap_or(usize::MAX)
                .min(copy.len());
            let data = copy[..p].to_vec();
            node.data.insert(g.clone(), data);
        }
    }

    // ----- Time and faults -------------------------------------------------------

    fn advance(&mut self, by: u64) {
        self.now += by;
        self.ticks += 1;
        let expired = self.plane.kv.expire(self.now);
        let leases_gone = self
            .nodes
            .values()
            .filter_map(|node| node.lease)
            .filter(|lease| !self.plane.kv.lease_alive(*lease))
            .count();
        if !expired.is_empty() || leases_gone > 0 {
            self.expiries += 1;
        }
    }

    fn inject_fault(&mut self) {
        let x = self.rng.pick(&self.honest).clone();
        let now = self.now;
        let class = self.class;
        let roll = self.rng.below(10);
        let span = self.rng.below(3 * TTL_MS);
        // In the adoption class a crashed node stays down longer, so its
        // lease ends and the operator adopts its graphs.
        let restore = class != Class::Adoption || self.rng.chance(15);
        let node = self.node_mut(&x);
        match (class, roll) {
            (_, 0..=2) => node.faults.push(FaultKind::Unavailable),
            (_, 3..=4) => node.faults.push(FaultKind::LostAnswer),
            (Class::NodeFaults | Class::Adoption | Class::LivenessPromotion, 5) => {
                node.partitioned_until = now + span;
                node.events += 1;
            }
            (Class::NodeFaults | Class::LivenessPromotion, 6) => {
                node.paused_until = now + span;
                node.events += 1;
            }
            (Class::NodeFaults | Class::Adoption | Class::KeyLifecycle, 7) => {
                if node.up {
                    // Crash: volatile state lost, durable logs kept.
                    node.up = false;
                    node.beliefs.clear();
                    node.lease = None;
                    node.deadline = 0;
                    node.alive_deadline = 0;
                    node.faults.clear();
                } else if restore {
                    node.up = true;
                }
            }
            (_, 8) if !node.up && restore => node.up = true,
            (
                Class::NodeFaults | Class::Adoption | Class::Lifecycle | Class::LivenessPromotion,
                9,
            ) => {
                node.faults.push(FaultKind::Interrupted);
            }
            _ => {}
        }
    }

    // ----- Honest nodes -----------------------------------------------------------

    fn honest_step(&mut self, x: &ClusterNodeId) {
        let now = self.now;
        if !self.node(x).active(now) {
            return;
        }
        if self.role_revoked.contains(x) && !self.healing {
            // Its write role is gone: only liveness attempts, which fail.
            self.alive(x);
            return;
        }
        // Lease: a node whose deadline passed takes a new lease.
        let local = self.node(x).local(now);
        let lease = self.node(x).lease;
        let lease_known_lost =
            lease.is_none_or(|lease| local >= self.node(x).deadline && !self.busy_lease(x, lease));
        if lease_known_lost {
            if !self.node(x).reachable(now) {
                return;
            }
            let lease = self.plane.kv.grant(TTL_MS, now);
            let node = self.node_mut(x);
            node.lease = Some(lease);
            node.deadline = node.local(now) + shrink(TTL_MS) - 1;
            for belief in node.beliefs.values_mut() {
                belief.claimed = false;
            }
            self.register(x);
            return;
        }
        let lease = lease.expect("held");
        // Registration.
        let registered = self
            .reader()
            .node(x)
            .is_some_and(|registration| registration.value.lease == lease);
        if !registered {
            self.register(x);
            return;
        }
        if self.rng.chance(40) {
            let send_local = self.node(x).local(now);
            self.dispatch(
                x,
                None,
                Transition::KeepAlive,
                Effect::KeepAlive { send_local, lease },
                Request::KeepAlive(lease),
            );
        }
        if self.class == Class::LivenessPromotion && self.rng.chance(50) {
            self.alive(x);
        }
        for g in self.graphs() {
            self.reconcile(x, &g);
        }
        let mut actions: Vec<(GraphId, Action)> = Vec::new();
        for g in self.graphs() {
            if self.busy(x, &g) {
                continue;
            }
            for action in self.actions(x, &g) {
                actions.push((g.clone(), action));
            }
        }
        // Serving writes needs no request.
        for g in self.graphs() {
            if self.serving(x, &g).is_some() && self.rng.chance(60) {
                // The store starts from the copy its record received, however
                // the node came to serve (take-over, a recovered claim, or a
                // new claim after its lease changed).
                self.load_received(x, &g);
                let write = self.next_write;
                self.next_write += 1;
                self.node_mut(x)
                    .data
                    .entry(g.clone())
                    .or_default()
                    .push(write);
                self.acked.entry(g.clone()).or_default().push(write);
                self.check_p1(&g);
            }
        }
        if actions.is_empty() {
            return;
        }
        if self.healing {
            // The most urgent step of every graph.
            let mut best: BTreeMap<GraphId, Action> = BTreeMap::new();
            for (g, action) in actions {
                match best.get(&g) {
                    Some(held) if held.rank() <= action.rank() => {}
                    _ => {
                        best.insert(g, action);
                    }
                }
            }
            for (g, action) in best {
                self.act(x, &g, action, lease);
            }
        } else {
            let (g, action) = self.rng.pick(&actions).clone();
            self.act(x, &g, action, lease);
        }
    }

    fn busy_lease(&self, x: &ClusterNodeId, lease: LeaseId) -> bool {
        self.pending
            .iter()
            .any(|p| p.node == *x && matches!(p.request, Request::KeepAlive(l) if l == lease))
    }

    fn register(&mut self, x: &ClusterNodeId) {
        let Some(lease) = self.node(x).lease else {
            return;
        };
        let registration = NodeRegistration {
            node: x.clone(),
            lease,
            client_url: format!("https://{x}"),
            internal_url: format!("https://{x}:1"),
            advertised: String::new(),
        };
        self.send(x, None, Transition::Register, Effect::None, false, |view| {
            rules::register_node(view, registration)
        });
    }

    fn alive(&mut self, x: &ClusterNodeId) {
        let send_local = self.node(x).local(self.now);
        let value = self.plane.kv.mod_rev(&alive_key(x)) + 1;
        self.dispatch(
            x,
            None,
            Transition::Alive,
            Effect::Alive { send_local },
            Request::Txns(vec![Txn {
                actor: Principal::Node(x.clone()),
                cmps: Vec::new(),
                ops: vec![Op::Put {
                    key: alive_key(x),
                    value: Value::Alive(value),
                    lease: None,
                }],
            }]),
        );
    }

    /// Updates what `x` believes about `g` from what it reads.
    fn reconcile(&mut self, x: &ClusterNodeId, g: &GraphId) {
        let reader = self.reader();
        let current = reader.current(g);
        let claim = reader.claim(g);
        let migration = reader.migration(g);
        let lease = self.node(x).lease;
        let local = self.node(x).local(self.now);
        let deadline = self.node(x).deadline;
        let busy = self.busy(x, g);
        let belief = self.node(x).beliefs.get(g).cloned().unwrap_or_default();
        let mut belief_new = belief.clone();
        let holding = matches!(&current, Current::Holder { node, record, .. }
            if node == x && record.phase == Phase::Holding);
        let my_claim = claim
            .as_ref()
            .filter(|claim| claim.value.owner == *x)
            .map(|claim| (claim.value.epoch, claim.value.lease));
        if belief.claimed && (!holding || my_claim.map(|c| c.0) != Some(belief.epoch)) {
            belief_new.claimed = false;
        }
        let mut load = None;
        if !belief.claimed
            && holding
            && let Some((epoch, claim_lease)) = my_claim
            && Some(claim_lease) == lease
            && local < deadline
            && !busy
        {
            // A claim whose answer was lost: recovered by reading.
            belief_new.claimed = true;
            belief_new.epoch = epoch;
            if let Current::Holder { record, .. } = &current
                && let Some(receipt) = &record.receipt
                && self
                    .node(x)
                    .copies
                    .get(g)
                    .is_some_and(|(move_id, _)| *move_id == receipt.payload.move_id)
            {
                load = Some(receipt.payload.position.0);
            }
        }
        if belief.frozen && !busy {
            let thaw = match &migration {
                Some(shown) if shown.source == *x => matches!(
                    shown.record.value.state,
                    MigrationState::Copying | MigrationState::Aborted
                ),
                _ => holding,
            };
            if thaw {
                belief_new.frozen = false;
            }
        }
        drop(reader);
        if let Some(position) = load {
            self.load_copy(x, g, position);
        }
        if belief_new.claimed || belief_new.frozen || self.node(x).beliefs.contains_key(g) {
            self.node_mut(x).beliefs.insert(g.clone(), belief_new);
        }
    }

    /// The protocol steps open to `x` for `g`.
    fn actions(&self, x: &ClusterNodeId, g: &GraphId) -> Vec<Action> {
        let reader = self.reader();
        let current = reader.current(g);
        let entry = reader.entry(g);
        let claim = reader.claim(g);
        let migration = reader.migration(g);
        let request = reader.move_request(g);
        let belief = self.node(x).beliefs.get(g).cloned().unwrap_or_default();
        let serving = self.serving(x, g).is_some();
        let calm = !self.healing;
        let mut out = Vec::new();
        let others: Vec<ClusterNodeId> = self
            .nodes
            .keys()
            .filter(|y| *y != x)
            .filter(|y| **y != self.attacker || self.class != Class::KeyCompromise)
            .cloned()
            .collect();
        match &current {
            Current::Absent => {
                if calm
                    && matches!(
                        self.class,
                        Class::Lifecycle | Class::Handovers | Class::KeyLifecycle
                    )
                    && self.rng_peek(g, 7)
                {
                    out.push(Action::Create);
                }
            }
            Current::Contested => {}
            Current::Holder { node, record, .. } if node == x => match &record.phase {
                Phase::Holding => {
                    let entry = entry.expect("held record shows an entry");
                    let mine = claim.as_ref().is_some_and(|c| c.value.owner == *x);
                    let open = migration
                        .as_ref()
                        .filter(|shown| !shown.record.value.state.is_terminal());
                    let in_cutover = open.is_some_and(|shown| {
                        matches!(shown.record.value.state, MigrationState::Cutover { .. })
                    });
                    if claim.is_none() && entry.value.state != GraphState::Deleting && !in_cutover {
                        out.push(Action::Claim);
                    }
                    if mine && entry.value.state == GraphState::Loading && belief.claimed {
                        out.push(Action::Activate);
                    }
                    if entry.value.state == GraphState::Deleting
                        && (mine || claim.is_none())
                        && open.is_none()
                    {
                        out.push(Action::Remove);
                    }
                    if let Some(shown) = open.filter(|shown| shown.source == *x) {
                        let p = self.node(x).data.get(g).map_or(0, Vec::len) as u64;
                        let dst = &shown.record.value.destination;
                        let copied = self
                            .node(dst)
                            .copies
                            .get(g)
                            .filter(|(id, _)| *id == shown.move_id)
                            .map_or(0, |(_, copy)| copy.len() as u64);
                        let stale = shown.record.value.epoch != entry.value.epoch;
                        match shown.record.value.state {
                            // Started at an earlier epoch: the source aborts it.
                            _ if stale => out.push(Action::Abort),
                            MigrationState::Copying if copied >= p || *dst == self.attacker => {
                                out.push(Action::Cutover);
                            }
                            MigrationState::Cutover { position }
                                if copied >= position.0 || *dst == self.attacker =>
                            {
                                out.push(Action::Commit);
                            }
                            _ => {}
                        }
                        if calm && self.rng_peek(g, 3) {
                            out.push(Action::Abort);
                        }
                    }
                    if let Some(shown) = &migration
                        && shown.source == *x
                        && shown.record.value.state.is_terminal()
                    {
                        out.push(Action::Clear);
                    }
                    if serving && entry.value.state == GraphState::Active && open.is_none() && calm
                    {
                        let dst = others
                            [usize::try_from(self.rng_index(g, others.len())).expect("small")]
                        .clone();
                        out.push(Action::Begin(dst.clone()));
                        if request
                            .as_ref()
                            .is_none_or(|r| r.request.value.state != MoveRequestState::Pending)
                        {
                            out.push(Action::RequestMove(dst));
                        }
                        out.push(Action::Release);
                        if self.class == Class::Lifecycle {
                            out.push(Action::MarkDeleting);
                        }
                    }
                }
                Phase::Handed { receipt, .. } => {
                    if claim.as_ref().is_some_and(|c| c.value.owner == *x) {
                        out.push(Action::Release);
                    }
                    // ADR 0047 decision 6: the source re-signs an untaken
                    // receipt whose key is no longer active (ADR 0045 had
                    // no such path: "nothing is signed again").
                    if reader.key_state(receipt) != Some(KeyState::Active)
                        && self.defect != Some(Defect::RetireInFlight)
                    {
                        out.push(Action::Resign);
                    }
                }
                Phase::Tombstone => {}
            },
            Current::Holder { node, record, .. } => {
                // Another node's record: destination steps.
                if let Phase::Handed { to, position, .. } = &record.phase
                    && to == x
                    && claim.is_none()
                {
                    let copied = self
                        .node(x)
                        .copies
                        .get(g)
                        .map_or(0, |(_, c)| c.len() as u64);
                    if copied >= position.0 {
                        out.push(Action::TakeOver(position.0));
                    }
                }
                let _ = node;
            }
        }
        // Destination copies while a migration names it.
        if let Some(shown) = &migration
            && shown.record.value.destination == *x
            && !shown.record.value.state.is_terminal()
        {
            out.push(Action::Copy);
        }
        // Old migrations of a graph handed away.
        if let Some(shown) = &migration
            && shown.source == *x
            && shown.record.value.state.is_terminal()
            && !matches!(&current, Current::Holder { node, .. } if node == x)
        {
            out.push(Action::Clear);
        }
        // Move requests naming x.
        if let Some(shown) = &request
            && shown.request.value.destination == *x
        {
            match &shown.request.value.state {
                MoveRequestState::Pending if calm => {
                    out.push(Action::FailMove);
                    out.push(Action::RemoveMove);
                }
                MoveRequestState::Pending => out.push(Action::RemoveMove),
                MoveRequestState::Failed { .. } => out.push(Action::RemoveMove),
            }
        }
        out
    }

    /// A deterministic coin for action choices that must not consume
    /// randomness while building the list.
    fn rng_peek(&self, g: &GraphId, one_in: u64) -> bool {
        let mut h = self.step as u64 ^ (self.rng.0.rotate_left(7));
        for b in g.as_str().bytes() {
            h = h.wrapping_mul(31).wrapping_add(u64::from(b));
        }
        Rng(h).below(one_in) == 0
    }

    fn rng_index(&self, g: &GraphId, n: usize) -> u64 {
        let mut h = self.step as u64 ^ self.rng.0;
        for b in g.as_str().bytes() {
            h = h.wrapping_mul(131).wrapping_add(u64::from(b));
        }
        Rng(h).below(n as u64)
    }

    fn act(&mut self, x: &ClusterNodeId, g: &GraphId, action: Action, lease: LeaseId) {
        if self.trace {
            eprintln!("[{} t={}] {x} acts {action:?} on {g}", self.step, self.now);
        }
        let reader = self.reader();
        let entry = reader.entry(g);
        let migration = reader.migration(g);
        let request = reader.move_request(g);
        let registration = reader.node(x).map(|r| r.revision);
        drop(reader);
        let now = self.now;
        let graph = g.clone();
        let owner = x.clone();
        match action {
            Action::Create => {
                let Some(registration) = registration else {
                    return;
                };
                let request = NewGraph {
                    graph: g.clone(),
                    tenant: tenant(),
                    record: format!("r{}", self.rng.below(3)),
                    owner: x.clone(),
                    creation: None,
                    tenant_max_graphs: Some(6),
                    reservation: ReservationRequest {
                        bytes: 1,
                        registration,
                        room: Room::UNBOUNDED,
                    },
                    now_ms: now,
                };
                self.send(
                    x,
                    Some(g),
                    Transition::Create,
                    Effect::None,
                    false,
                    |view| rules::create_graph(view, request),
                );
            }
            Action::Claim => {
                let Some(entry) = entry else { return };
                let request = ClaimRequest {
                    graph: g.clone(),
                    node: x.clone(),
                    lease,
                    expected_epoch: entry.value.epoch,
                };
                self.send(
                    x,
                    Some(g),
                    Transition::Claim,
                    Effect::Claimed {
                        graph: g.clone(),
                        lease,
                    },
                    false,
                    |view| rules::claim(view, request, None),
                );
            }
            Action::TakeOver(position) => {
                let Some(entry) = entry else { return };
                let request = ClaimRequest {
                    graph: g.clone(),
                    node: x.clone(),
                    lease,
                    expected_epoch: entry.value.epoch,
                };
                self.send(
                    x,
                    Some(g),
                    Transition::TakeOver,
                    Effect::TookOver {
                        graph: g.clone(),
                        position,
                        lease,
                    },
                    false,
                    |view| rules::claim(view, request, None),
                );
            }
            Action::Activate => {
                let epoch = self.node(x).beliefs[g].epoch;
                self.send(
                    x,
                    Some(g),
                    Transition::Activate,
                    Effect::None,
                    false,
                    |view| rules::activate_graph(view, &graph, &owner, epoch),
                );
            }
            Action::Release => {
                // It stops serving before it gives the claim up.
                self.node_mut(x)
                    .beliefs
                    .entry(g.clone())
                    .or_default()
                    .claimed = false;
                let Some(epoch) = self.reader().claim(g).map(|c| c.value.epoch) else {
                    return;
                };
                self.send(
                    x,
                    Some(g),
                    Transition::Release,
                    Effect::Released { graph: g.clone() },
                    false,
                    |view| rules::release(view, &graph, &owner, epoch),
                );
            }
            Action::Begin(dst) => {
                let token = TransferToken::from_hex(&format!("{:064x}", self.rng.next()))
                    .expect("64 hex digits");
                let request = NewMigration {
                    graph: g.clone(),
                    source: x.clone(),
                    destination: dst,
                    token,
                };
                self.send(x, Some(g), Transition::Begin, Effect::None, false, |view| {
                    rules::begin_migration(view, request)
                });
            }
            Action::Copy => {
                let Some(shown) = migration else { return };
                let src = shown.source.clone();
                if !self.node(&src).reachable(now) || !self.node(x).reachable(now) {
                    return;
                }
                let data = self.node(&src).data.get(g).cloned().unwrap_or_default();
                let data = match shown.record.value.state {
                    MigrationState::Cutover { position } => {
                        data[..usize::try_from(position.0).unwrap_or(0).min(data.len())].to_vec()
                    }
                    _ => data,
                };
                self.node_mut(x)
                    .copies
                    .insert(g.clone(), (shown.move_id, data));
            }
            Action::Cutover => {
                let Some(shown) = migration else { return };
                // Stop acknowledging writes before asking for the cutover.
                self.node_mut(x)
                    .beliefs
                    .entry(g.clone())
                    .or_default()
                    .frozen = true;
                let position = CutoverPosition(self.node(x).data.get(g).map_or(0, Vec::len) as u64);
                let expected = shown.record.revision;
                self.send(
                    x,
                    Some(g),
                    Transition::Cutover,
                    Effect::Cutover,
                    false,
                    |view| rules::enter_cutover(view, &graph, expected, position),
                );
            }
            Action::Commit => {
                let Some(shown) = migration else { return };
                let expected = shown.record.revision;
                let dst = shown.record.value.destination.clone();
                self.send(
                    x,
                    Some(g),
                    Transition::Commit,
                    Effect::None,
                    false,
                    |view| rules::commit_migration(view, &graph, expected),
                );
                // Record what it signed (its audit log), and the custody.
                if let Current::Holder { record, .. } = self.reader().current(g)
                    && let Phase::Handed { receipt, .. } = record.phase
                {
                    self.node_mut(x).signed.push(receipt);
                    if dst == self.attacker {
                        self.attacker_custody.insert(g.clone());
                    }
                }
            }
            Action::Abort => {
                let Some(shown) = migration else { return };
                let expected = shown.record.revision;
                self.send(x, Some(g), Transition::Abort, Effect::None, false, |view| {
                    rules::abort_migration(view, &graph, expected)
                });
            }
            Action::Clear => {
                let Some(shown) = migration else { return };
                let expected = shown.record.revision;
                self.send(x, Some(g), Transition::Clear, Effect::None, false, |view| {
                    rules::clear_migration(view, &graph, expected)
                });
            }
            Action::Resign => self.resign(x, g),
            Action::MarkDeleting => {
                let Some(entry) = entry else { return };
                self.node_mut(x)
                    .beliefs
                    .entry(g.clone())
                    .or_default()
                    .claimed = false;
                let expected = entry.revision;
                self.send(
                    x,
                    Some(g),
                    Transition::MarkDeleting,
                    Effect::None,
                    false,
                    |view| rules::mark_deleting(view, &graph, expected),
                );
            }
            Action::Remove => {
                let Some(entry) = entry else { return };
                self.node_mut(x)
                    .beliefs
                    .entry(g.clone())
                    .or_default()
                    .claimed = false;
                let expected = entry.revision;
                self.send(
                    x,
                    Some(g),
                    Transition::Remove,
                    Effect::None,
                    false,
                    |view| rules::remove_graph(view, &graph, expected, &owner),
                );
            }
            Action::RequestMove(dst) => {
                let Some(registration) = self.reader().node(&dst).map(|r| r.revision) else {
                    return;
                };
                let request = NewMoveRequest {
                    graph: g.clone(),
                    destination: dst,
                    reservation: ReservationRequest {
                        bytes: 1,
                        registration,
                        room: Room::UNBOUNDED,
                    },
                    now_ms: now,
                };
                self.send(
                    x,
                    Some(g),
                    Transition::RequestMove,
                    Effect::None,
                    false,
                    |view| rules::request_move(view, request),
                );
            }
            Action::FailMove => {
                let Some(shown) = request else { return };
                let expected = shown.request.revision;
                self.send(
                    x,
                    Some(g),
                    Transition::FailMove,
                    Effect::None,
                    false,
                    |view| rules::fail_move(view, &graph, expected, "no room".to_owned()),
                );
            }
            Action::RemoveMove => {
                let Some(shown) = request else { return };
                let expected = shown.request.revision;
                self.send(
                    x,
                    Some(g),
                    Transition::RemoveMove,
                    Effect::None,
                    false,
                    |view| rules::remove_move(view, &graph, expected),
                );
            }
        }
    }

    /// Re-signs an untaken handing record whose key is no longer active.
    fn resign(&mut self, x: &ClusterNodeId, g: &GraphId) {
        let Some(signer) = self.plane.signer(x).cloned() else {
            return;
        };
        let reader = self.reader();
        let Some((record, mod_rev)) = reader.record(x, g).map(|(r, m)| (r.clone(), m)) else {
            return;
        };
        drop(reader);
        let Phase::Handed {
            to,
            at,
            position,
            receipt,
        } = &record.phase
        else {
            return;
        };
        let mut payload = receipt.payload.clone();
        payload.kid = signer.kid.clone();
        let fresh = signer.sign(payload);
        self.node_mut(x).signed.push(fresh.clone());
        let mut mine = record.clone();
        mine.phase = Phase::Handed {
            to: to.clone(),
            at: *at,
            position: *position,
            receipt: fresh,
        };
        let txn = Txn {
            actor: Principal::Node(x.clone()),
            cmps: vec![Cmp {
                key: graph_key(x, g),
                mod_rev,
            }],
            ops: vec![Op::Put {
                key: graph_key(x, g),
                value: Value::Record(Box::new(mine)),
                lease: None,
            }],
        };
        self.dispatch(
            x,
            Some(g),
            Transition::Resign,
            Effect::None,
            Request::Txns(vec![txn]),
        );
    }

    // ----- The operator -------------------------------------------------------------

    fn operator_step(&mut self) {
        match self.class {
            Class::Adoption | Class::NodeFaults => self.adopt_lost(),
            Class::KeyLifecycle => {
                if self.rng.chance(50) {
                    self.rotate();
                } else {
                    self.revoke();
                }
            }
            Class::LivenessPromotion => self.promotion_step(),
            Class::KeyCompromise if !self.unheld.is_empty() => self.adopt_lost(),
            _ => {}
        }
    }

    /// Adopts a graph whose logical owner is down and holds no claim.
    fn adopt_lost(&mut self) {
        for g in self.graphs() {
            if self.attacker_custody.contains(&g) {
                continue;
            }
            let reader = self.reader();
            let current = reader.current(&g);
            let Some(entry) = reader.entry(&g) else {
                continue;
            };
            if reader.claim(&g).is_some() || entry.value.state == GraphState::Deleting {
                continue;
            }
            let lost = entry.value.owner.clone();
            // A stopped holder counts as lost (ADR 0047 decision 6).
            if self.node(&lost).up && !self.stopped.contains(&lost) {
                continue;
            }
            let Current::Holder { node: h, .. } = current else {
                continue;
            };
            drop(reader);
            let candidates: Vec<ClusterNodeId> = self
                .honest
                .iter()
                .filter(|y| **y != lost && self.node(y).up && self.node(y).lease.is_some())
                .cloned()
                .collect();
            if candidates.is_empty() {
                continue;
            }
            let x = self.rng.pick(&candidates).clone();
            let Some(lease) = self.node(&x).lease else {
                continue;
            };
            let request = ClaimRequest {
                graph: g.clone(),
                node: x.clone(),
                lease,
                expected_epoch: entry.value.epoch,
            };
            let scope = self.scope(Some(&g));
            let previous = lost.clone();
            let Ok(prepared) = ops::prepare(&self.plane, &x, true, &scope, |view| {
                rules::claim(view, request, Some(&previous))
            }) else {
                continue;
            };
            // The candidate may stop after the operator's record: a queued
            // interruption, or a crash (ADR 0047 decision 2's case).
            let queued = self.node(&x).faults.first() == Some(&FaultKind::Interrupted);
            if queued {
                self.node_mut(&x).faults.remove(0);
            }
            let interrupted = queued || self.rng.chance(10);
            let mut tags = BTreeSet::new();
            let mut ok = true;
            if interrupted && prepared.txns.len() > 1 {
                tags.insert(FaultKind::Interrupted);
                let _ = self.plane.kv.apply(&prepared.txns[0]);
                ok = false;
                if self.rng.chance(50) {
                    tags.insert(FaultKind::Crash);
                    let node = self.node_mut(&x);
                    node.up = false;
                    node.beliefs.clear();
                    node.lease = None;
                    node.deadline = 0;
                    node.alive_deadline = 0;
                    node.faults.clear();
                }
            } else {
                for txn in &prepared.txns {
                    ok &= self.plane.kv.apply(txn).is_ok();
                }
            }
            self.outcome.coverage.record(Transition::Adopt, &tags, ok);
            if !ok {
                self.check_event(Some((Transition::Adopt, &x)));
                continue;
            }
            if ok {
                // The adopter restores the lost owner's durable data: the
                // current record's node, or the holder the operator stopped
                // (ADR 0047 decision 6), which served last.
                let from = if self.stopped.contains(&lost) {
                    &lost
                } else {
                    &h
                };
                if self.trace {
                    eprintln!(
                        "[{} t={}] {x} adopts {g} from {lost} (current {h}), data from {from}",
                        self.step, self.now
                    );
                }
                let data = self.durable(from, &g);
                let epoch = self.reader().claim(&g).map(|c| c.value.epoch);
                let node = self.node_mut(&x);
                node.data.insert(g.clone(), data);
                if let Some(epoch) = epoch {
                    let belief = node.beliefs.entry(g.clone()).or_default();
                    belief.claimed = true;
                    belief.frozen = false;
                    belief.epoch = epoch;
                }
                self.after_operator(Transition::Adopt, Some((&g, &x)));
            }
            return;
        }
    }

    /// Key rotation: register a new active key; later retire the old one.
    fn rotate(&mut self) {
        if let Some(index) =
            (!self.to_retire.is_empty()).then(|| self.rng.below(self.to_retire.len() as u64))
        {
            let (node, kid) = self.to_retire[usize::try_from(index).expect("small")].clone();
            let in_flight = self.in_flight_under(&kid);
            if in_flight && self.defect != Some(Defect::RetireInFlight) {
                return;
            }
            self.to_retire
                .remove(usize::try_from(index).expect("small"));
            self.set_key_state(&node, &kid, KeyState::Retired);
            self.outcome
                .coverage
                .record(Transition::Rotate, &BTreeSet::new(), true);
            self.after_operator(Transition::Rotate, None);
            return;
        }
        let y = self.rng.pick(&self.honest).clone();
        if let Some(old) = self.plane.new_key(&y) {
            self.to_retire.push((y, old.kid));
        }
        self.after_operator(Transition::Rotate, None);
    }

    /// Whether an untaken handing record carries a receipt under `kid`.
    fn in_flight_under(&self, kid: &Kid) -> bool {
        let reader = self.reader();
        self.graphs().iter().any(|g| {
            matches!(reader.current(g), Current::Holder { record, .. }
                if matches!(&record.phase, Phase::Handed { receipt, .. } if receipt.payload.kid == *kid))
        })
    }

    fn set_key_state(&mut self, node: &ClusterNodeId, kid: &Kid, state: KeyState) {
        let txn = Txn {
            actor: Principal::Operator,
            cmps: Vec::new(),
            ops: vec![Op::Put {
                key: signing_key_key(node, kid),
                value: Value::Key(state),
                lease: None,
            }],
        };
        self.plane
            .kv
            .apply(&txn)
            .expect("the operator writes admin/");
    }

    /// Revocation (ADR 0045 decision 3): anchors, then the revoked state.
    fn revoke(&mut self) {
        let y = self.rng.pick(&self.honest).clone();
        let Some(old) = self.plane.new_key(&y) else {
            return;
        };
        self.revoke_key(
            &y,
            &old.kid,
            self.defect != Some(Defect::RevokeWithoutAnchors),
            None,
        );
    }

    /// Anchors, then marks the key revoked (ADR 0047 decision 6). For each
    /// graph, the anchored record is the one that will be current once the
    /// key is revoked: the current record of the view in which receipts
    /// under `kid` count only if confirmed (all of them, if `confirmed` is
    /// `None`, as ADR 0045 decision 3 states it). It is anchored when a
    /// receipt under `kid` justifies it. The anchor's write condition is
    /// judged in the same view, so a forged record that ties with or beats
    /// the honest holder today does not block it.
    fn revoke_key(
        &mut self,
        node: &ClusterNodeId,
        kid: &Kid,
        anchors: bool,
        confirmed: Option<&[Receipt]>,
    ) {
        if anchors {
            let graphs = self.graphs();
            revoke_with_anchors(&mut self.plane, &graphs, node, kid, confirmed);
        } else {
            self.set_key_state(node, kid, KeyState::Revoked);
        }
        self.outcome
            .coverage
            .record(Transition::Revoke, &BTreeSet::new(), true);
        self.after_operator(Transition::Revoke, None);
    }

    /// One step of the revocation of the leaked key. Returns whether the
    /// key is now revoked.
    ///
    /// With the fix of ADR 0047 decision 6, every graph whose current record
    /// would lose its justification because the key's owner cannot confirm
    /// its receipt is resolved first: the operator either confirms the
    /// (honest) holder outside the protocol, and anchors it, or stops it
    /// (lease and write role) and revokes only once it has stopped serving.
    /// The graphs of stopped holders are then unheld until an explicit
    /// adoption.
    fn leak_revocation_step(&mut self) -> bool {
        let victim = self.leak_victim.clone().expect("set");
        let kid = self.leaked.as_ref().expect("set").kid.clone();
        if self.leak_confirmed.is_none() {
            self.plane.new_key(&victim);
            let log = self.node(&victim).signed.clone();
            let confirmed = match self.leak_response {
                LeakResponse::AnchorConfirmed => Some(log),
                LeakResponse::LogLost => Some(Vec::new()),
                LeakResponse::LogPartial => {
                    Some(log.into_iter().filter(|_| self.rng.chance(50)).collect())
                }
                LeakResponse::None | LeakResponse::AnchorAll => None,
            };
            self.leak_confirmed = Some(confirmed);
        }
        let confirmed = self.leak_confirmed.clone().expect("set");
        let Some(log) = confirmed else {
            self.leak_revoked = true;
            self.revoke_key(&victim, &kid, true, None);
            return true;
        };
        if self.resolve_unconfirmed {
            self.resolve_unconfirmed_graphs(&kid, &log);
            let graphs = self.graphs();
            let still_serving = self
                .stopped
                .iter()
                .any(|x| graphs.iter().any(|g| self.serving(x, g).is_some()));
            if still_serving {
                return false;
            }
        }
        let mut anchors = log;
        anchors.extend(self.operator_confirmed.iter().cloned());
        for g in std::mem::take(&mut self.to_unhold) {
            let served = self.last_epoch.get(&g).copied().unwrap_or(Epoch::ZERO);
            self.unheld.insert(g, served);
        }
        self.leak_revoked = true;
        if self.trace {
            eprintln!(
                "[{} t={}] operator revokes {victim}'s key; unheld {:?}",
                self.step, self.now, self.unheld
            );
        }
        self.revoke_key(&victim, &kid, true, Some(&anchors));
        true
    }

    /// Finds the graphs whose current record would lose its justification
    /// at the revocation of `kid`, because the key's owner cannot confirm
    /// its receipt, and resolves each new one: confirm and anchor, or stop
    /// its holder.
    fn resolve_unconfirmed_graphs(&mut self, kid: &Kid, log: &[Receipt]) {
        let mut known: Vec<Receipt> = log.to_vec();
        known.extend(self.operator_confirmed.iter().cloned());
        // The receipts honest holders show: what the operator can check.
        let mut checkable = known.clone();
        {
            let reader = self.reader();
            for g in self.graphs() {
                for x in &self.honest {
                    if let Some((record, _)) = reader.record(x, &g)
                        && let Some(receipt) = &record.receipt
                        && receipt.payload.kid == *kid
                    {
                        checkable.push(receipt.clone());
                    }
                }
            }
        }
        for g in self.graphs() {
            let view = Reader::new(&self.plane.kv, &self.plane.ring)
                .revoking(kid.clone(), Some(checkable.clone()));
            let Current::Holder {
                node: x,
                justification: Justification::Receipt(receipt),
                ..
            } = view.current(&g)
            else {
                continue;
            };
            drop(view);
            if receipt.payload.kid != *kid || known.contains(&receipt) || x == self.attacker {
                continue;
            }
            if self.stopped.contains(&x) {
                self.to_unhold.insert(g);
            } else if self.rng.chance(50) {
                // Confirmed outside the protocol, then anchored.
                if self.trace {
                    eprintln!(
                        "[{} t={}] operator confirms {x} for {g}",
                        self.step, self.now
                    );
                }
                self.outcome.unconfirmed_confirmed += 1;
                self.operator_confirmed.push(receipt.clone());
                known.push(receipt);
            } else {
                self.stop_holder(&x);
                self.to_unhold.insert(g);
            }
        }
    }

    /// The operator stops `x`: it revokes its lease and its write role. `x`
    /// serves until its deadline (the window of the gate's finding 1).
    fn stop_holder(&mut self, x: &ClusterNodeId) {
        if self.trace {
            eprintln!("[{} t={}] operator stops {x}", self.step, self.now);
        }
        if let Some(lease) = self.node(x).lease {
            self.plane.kv.end_lease(lease);
        }
        self.plane.kv.set_write_role(x, false);
        self.role_revoked.insert(x.clone());
        self.lease_revoked_only.insert(x.clone());
        self.stopped.insert(x.clone());
        self.outcome.unconfirmed_stopped += 1;
    }

    // ----- ADR 0043 -------------------------------------------------------------------

    fn promotion_step(&mut self) {
        // Ownership revocation or a lease revoke of a random leader, rarely.
        if !self.healing && self.rng.chance(4) {
            let y = self.rng.pick(&self.honest).clone();
            if self.rng.chance(50) {
                self.plane.kv.set_write_role(&y, false);
                self.role_revoked.insert(y);
            } else if let Some(lease) = self.node(&y).lease {
                self.plane.kv.end_lease(lease);
                self.lease_revoked_only.insert(y);
            }
            return;
        }
        // A candidate observes a leader's liveness key, or promotes.
        if self.rng.chance(50) || self.observations.is_empty() {
            for g in self.graphs() {
                if self.attacker_custody.contains(&g) {
                    continue;
                }
                // The leader is the logical owner: the holder, or the
                // destination of an untaken handover.
                if let Current::Holder {
                    node: h, record, ..
                } = self.reader().current(&g)
                    && let Some((l, _)) = leader_of(&h, &record)
                    && l != self.attacker
                    && h != self.attacker
                {
                    let candidates: Vec<ClusterNodeId> = self
                        .honest
                        .iter()
                        .filter(|y| **y != l && **y != h)
                        .cloned()
                        .collect();
                    if candidates.is_empty() {
                        return;
                    }
                    let x = self.rng.pick(&candidates).clone();
                    let r_obs = self.plane.kv.mod_rev(&alive_key(&l));
                    let t_obs = self.node(&x).local(self.now);
                    self.observations.retain(|o| o.1 != g);
                    self.observations.push((x, g, l, r_obs, t_obs));
                    return;
                }
            }
            return;
        }
        let index = usize::try_from(self.rng.below(self.observations.len() as u64)).expect("small");
        let (x, g, l, r_obs, t_obs) = self.observations[index].clone();
        let node = self.node(&x);
        if !node.up || node.local(self.now) < t_obs + stretch(T_LIVE_MS) {
            return;
        }
        let Some(lease) = node.lease else { return };
        self.observations.remove(index);
        self.outcome.promotion_attempts += 1;
        // T_p: the leader's record and liveness key unchanged, no cutover;
        // the old claim may still exist (decision 3).
        let reader = self.reader();
        let Current::Holder {
            node: holder,
            record,
            mod_rev,
            ..
        } = reader.current(&g)
        else {
            return;
        };
        let Some((leader, epoch)) = leader_of(&holder, &record) else {
            return;
        };
        if leader != l {
            return;
        }
        if reader
            .migration(&g)
            .is_some_and(|shown| matches!(shown.record.value.state, MigrationState::Cutover { .. }))
        {
            return;
        }
        let x_record_rev = self.plane.kv.mod_rev(&graph_key(&x, &g));
        drop(reader);
        let alive_now = self.plane.kv.mod_rev(&alive_key(&l));
        // The operator record, under the rule of every operator record
        // (ADR 0047), plus T_p's own compares.
        let Ok(mut operator) =
            ops::operator_write(&self.plane, OperatorKind::Promotion, &g, epoch, &x)
        else {
            self.outcome
                .coverage
                .record(Transition::Promote, &BTreeSet::new(), false);
            return;
        };
        operator.cmps.push(Cmp {
            key: alive_key(&l),
            mod_rev: r_obs,
        });
        operator.cmps.push(Cmp {
            key: graph_key(&holder, &g),
            mod_rev,
        });
        let mut mine = Record::clone(&record);
        mine.phase = Phase::Holding;
        // Above every stored record of g (ADR 0047 decision 6); the received
        // epoch is the operator record's plus one.
        mine.epoch =
            ops::assignment_epoch(&self.plane, &self.reader(), &g, epoch).expect("small epochs");
        mine.received = epoch.next().expect("small epochs");
        mine.receipt = None;
        let candidate = Txn {
            actor: Principal::Node(x.clone()),
            cmps: vec![Cmp {
                key: graph_key(&x, &g),
                mod_rev: x_record_rev,
            }],
            ops: vec![
                Op::Put {
                    key: graph_key(&x, &g),
                    value: Value::Record(Box::new(mine.clone())),
                    lease: None,
                },
                Op::Put {
                    key: claim_key(&x, &g),
                    value: Value::Claim(mine.epoch),
                    lease: Some(lease),
                },
            ],
        };
        let ok = self.plane.kv.apply(&operator).is_ok();
        if !ok {
            if alive_now != r_obs && self.last_alive_ok.get(&l).is_none_or(|t| *t <= self.now) {
                self.outcome.promotions_refused_by_lost_alive += 1;
            }
            self.outcome
                .coverage
                .record(Transition::Promote, &BTreeSet::new(), false);
            return;
        }
        let ok = self.plane.kv.apply(&candidate).is_ok();
        if self.trace {
            eprintln!(
                "[{} t={}] {x} promotes {g} over {l}: r_obs={r_obs} t_obs={t_obs} local={} ok={ok}",
                self.step,
                self.now,
                self.node(&x).local(self.now)
            );
        }
        self.outcome
            .coverage
            .record(Transition::Promote, &BTreeSet::new(), ok);
        if ok {
            self.outcome.promotions += 1;
            if self
                .last_alive_ok
                .get(&l)
                .is_some_and(|t| self.now.saturating_sub(*t) < T_LIVE_MS)
            {
                self.outcome.promotions_while_alive += 1;
            }
            if self.role_revoked.contains(&l) {
                self.outcome.promotions_after_role_revoke += 1;
            } else if self.lease_revoked_only.contains(&l) {
                self.outcome.promotions_after_lease_revoke_only += 1;
            }
            // A replica in sync takes the leader's data.
            // (Over an untaken handover, the frozen source's data.)
            let data = self.durable(&holder, &g);
            let node = self.node_mut(&x);
            node.data.insert(g.clone(), data);
            let belief = node.beliefs.entry(g.clone()).or_default();
            belief.claimed = true;
            belief.frozen = false;
            belief.epoch = mine.epoch;
            self.after_operator(Transition::Promote, Some((&g, &x)));
        }
    }

    // ----- The compromised node ------------------------------------------------------------

    fn receipts(&self) -> Vec<Receipt> {
        let mut out = Vec::new();
        for (_, entry) in self.plane.kv.range("n/") {
            if let Value::Record(record) = &entry.value {
                if let Some(receipt) = &record.receipt {
                    out.push(receipt.clone());
                }
                if let Phase::Handed { receipt, .. } = &record.phase {
                    out.push(receipt.clone());
                }
            }
        }
        out
    }

    fn some_receipt(&mut self, g: &GraphId) -> Option<Receipt> {
        let me = self.attacker.clone();
        let mut pool = self.receipts();
        let reader = self.reader();
        let target_received = self
            .nodes
            .keys()
            .filter_map(|x| reader.record(x, g).map(|(r, _)| r.received))
            .max()
            .unwrap_or(Epoch::ZERO);
        drop(reader);
        if let Some(signer) = self.plane.signer(&me).cloned() {
            let dst = self
                .rng
                .pick(&self.nodes.keys().cloned().collect::<Vec<_>>())
                .clone();
            let payload = Payload {
                layout_id: if self.rng.chance(20) {
                    1
                } else {
                    self.plane.layout_id
                },
                layout_version: 2,
                graph: if self.rng.chance(20) {
                    gid("other")
                } else {
                    g.clone()
                },
                tenant: tenant(),
                source: me.clone(),
                destination: dst,
                handed_epoch: Epoch::new(target_received.get() + self.rng.below(3)),
                source_received: Epoch::new(self.rng.below(4)),
                move_id: self.rng.below(50),
                position: CutoverPosition(self.rng.below(5)),
                record_digest: self.rng.below(3),
                kid: signer.kid.clone(),
            };
            pool.push(signer.sign(payload));
        }
        // A forgery: an honest node's receipt for g, re-addressed to the
        // compromised node at a higher epoch, with the original signature
        // (it no longer verifies).
        let honest: Vec<Receipt> = pool
            .iter()
            .filter(|r| r.payload.source != me && r.payload.graph == *g)
            .cloned()
            .collect();
        if !honest.is_empty() {
            let mut forged = self.rng.pick(&honest).clone();
            forged.payload.destination = me.clone();
            forged.payload.handed_epoch = Epoch::new(target_received.get() + self.rng.below(3));
            forged.payload.source_received = Epoch::ZERO;
            pool.push(forged.clone());
            pool.push(forged);
        }
        if let (Some(signer), Some(victim)) = (self.leaked.clone(), self.leak_victim.clone()) {
            let fallback = self.rng.below(50);
            let reader = self.reader();
            if let Some((record, _)) = reader.record(&victim, g).map(|(r, m)| (r.clone(), m)) {
                let move_id = reader
                    .kv
                    .get(&migration_key(&victim, g))
                    .map_or(fallback, |e| e.create_rev);
                let payload = Payload {
                    layout_id: self.plane.layout_id,
                    layout_version: 2,
                    graph: g.clone(),
                    tenant: record.tenant.clone(),
                    source: victim.clone(),
                    destination: me.clone(),
                    handed_epoch: record.epoch,
                    source_received: record.received,
                    move_id,
                    position: CutoverPosition(0),
                    record_digest: record.body_digest(),
                    kid: signer.kid.clone(),
                };
                drop(reader);
                pool.push(signer.sign(payload));
            }
        }
        if pool.is_empty() {
            None
        } else {
            Some(self.rng.pick(&pool).clone())
        }
    }

    fn attacker_step(&mut self) {
        self.attacker_steps += 1;
        let me = self.attacker.clone();
        // Its own lease, always alive.
        let lease = match self
            .node(&me)
            .lease
            .filter(|l| self.plane.kv.lease_alive(*l))
        {
            Some(lease) => lease,
            None => {
                let lease = self.plane.kv.grant(TTL_MS, self.now);
                self.node_mut(&me).lease = Some(lease);
                lease
            }
        };
        self.plane.kv.keep_alive(lease, self.now);
        let graphs = self.graphs();
        let g = self.rng.pick(&graphs).clone();
        let leases: Vec<LeaseId> = self.nodes.values().filter_map(|n| n.lease).collect();
        let any_lease = *self.rng.pick(&leases);
        let nodes: Vec<ClusterNodeId> = self.nodes.keys().cloned().collect();
        let roll = self.rng.below(14);
        let ops = match roll {
            0 | 1 | 11 => {
                let receipt = self.some_receipt(&g);
                let received = receipt.as_ref().map_or(Epoch::new(self.rng.below(6)), |r| {
                    if self.rng.chance(70) {
                        Epoch::new(r.payload.handed_epoch.get() + 1)
                    } else {
                        Epoch::new(self.rng.below(8))
                    }
                });
                let epoch = Epoch::new(received.get() + self.rng.below(30));
                let phase = match self.rng.below(4) {
                    0 | 1 => Phase::Holding,
                    2 => match receipt.clone() {
                        Some(receipt) => Phase::Handed {
                            to: self.rng.pick(&nodes).clone(),
                            at: epoch,
                            position: CutoverPosition(self.rng.below(5)),
                            receipt,
                        },
                        None => Phase::Holding,
                    },
                    _ => Phase::Tombstone,
                };
                let record = Record {
                    graph: g.clone(),
                    tenant: tenant(),
                    record: "evil".to_owned(),
                    created_at_ms: 0,
                    state: if self.rng.chance(50) {
                        GraphState::Active
                    } else {
                        GraphState::Loading
                    },
                    epoch,
                    received,
                    receipt: if self.rng.chance(85) { receipt } else { None },
                    phase,
                };
                let mut ops = vec![Op::Put {
                    key: graph_key(&me, &g),
                    value: Value::Record(Box::new(record)),
                    lease: None,
                }];
                if roll == 11 {
                    ops.push(Op::Put {
                        key: claim_key(&me, &g),
                        value: Value::Claim(epoch),
                        lease: Some(lease),
                    });
                    ops.push(Op::Put {
                        key: mark_key(&me, &g),
                        value: Value::Mark,
                        lease: None,
                    });
                }
                ops
            }
            2 => vec![Op::Put {
                key: mark_key(&me, &g),
                value: Value::Mark,
                lease: None,
            }],
            3 => vec![Op::Put {
                key: claim_key(&me, &g),
                value: Value::Claim(Epoch::new(self.rng.below(30))),
                lease: Some(any_lease),
            }],
            4 => {
                let source = if self.rng.chance(50) {
                    me.clone()
                } else {
                    self.rng.pick(&nodes).clone()
                };
                let state = match self.rng.below(4) {
                    0 => MigrationState::Copying,
                    1 => MigrationState::Cutover {
                        position: CutoverPosition(0),
                    },
                    2 => MigrationState::Committed {
                        position: CutoverPosition(0),
                    },
                    _ => MigrationState::Aborted,
                };
                vec![Op::Put {
                    key: migration_key(&me, &g),
                    value: Value::Migration(Box::new(MigrationVal {
                        record: MigrationRecord {
                            graph: g.clone(),
                            source,
                            destination: self.rng.pick(&nodes).clone(),
                            epoch: Epoch::new(self.rng.below(20)),
                            state,
                        },
                        token: TransferToken::from_hex(&format!("{:064x}", self.rng.next()))
                            .expect("hex"),
                    })),
                    lease: None,
                }]
            }
            5 => {
                if self.rng.chance(50) {
                    vec![Op::Put {
                        key: move_key(&me, &g),
                        value: Value::Move(Box::new(MoveVal {
                            request: MoveRequest {
                                graph: g.clone(),
                                source: if self.rng.chance(50) {
                                    me.clone()
                                } else {
                                    self.rng.pick(&nodes).clone()
                                },
                                destination: self.rng.pick(&nodes).clone(),
                                requested_at_ms: 0,
                                state: MoveRequestState::Pending,
                            },
                            tenant: tenant(),
                            bytes: 1 << 40,
                            tenure: Epoch::new(self.rng.below(10)),
                        })),
                        lease: None,
                    }]
                } else {
                    let request_id = self
                        .plane
                        .kv
                        .range("n/")
                        .filter(|(key, _)| key.contains("/moves/"))
                        .map(|(_, e)| e.create_rev)
                        .max()
                        .unwrap_or(0);
                    let reply = if self.rng.chance(50) {
                        Reply::Removed { request_id }
                    } else {
                        Reply::Failed {
                            request_id,
                            reason: "evil".to_owned(),
                        }
                    };
                    vec![Op::Put {
                        key: reply_key(&me, &g),
                        value: Value::Reply(Box::new(reply)),
                        lease: None,
                    }]
                }
            }
            6 => vec![
                Op::Put {
                    key: tenant_key(&me, &tenant()),
                    value: Value::Tenant(Box::new(TenantVal {
                        graphs: 1_000,
                        creations: Vec::new(),
                    })),
                    lease: None,
                },
                Op::Put {
                    key: reservations_key(&me),
                    value: Value::Reservations(Vec::new()),
                    lease: None,
                },
                Op::Put {
                    key: drain_key(&me),
                    value: Value::Drain(crate::model::Drain {
                        node: me.clone(),
                        requested_at_ms: 0,
                        force: false,
                    }),
                    lease: None,
                },
            ],
            7 => {
                let keys: Vec<String> = self
                    .plane
                    .kv
                    .range(&format!("n/{me}/"))
                    .map(|(key, _)| key.clone())
                    .collect();
                if keys.is_empty() {
                    Vec::new()
                } else {
                    vec![Op::Delete {
                        key: self.rng.pick(&keys).clone(),
                    }]
                }
            }
            8 => {
                // Keep-alives for anyone; a revoke of anyone's lease.
                self.plane.kv.keep_alive(any_lease, self.now);
                let _ = self
                    .plane
                    .kv
                    .revoke(&Principal::Node(me.clone()), any_lease);
                Vec::new()
            }
            9 => {
                // Outside its prefix: refused.
                let victim = self.rng.pick(&self.honest).clone();
                let key = match self.rng.below(3) {
                    0 => graph_key(&victim, &g),
                    1 => claim_key(&victim, &g),
                    _ => operator_key(&g, Epoch::ZERO),
                };
                let attempt = Txn {
                    actor: Principal::Node(me.clone()),
                    cmps: Vec::new(),
                    ops: vec![Op::Delete { key: key.clone() }],
                };
                if self.plane.kv.apply(&attempt).is_ok() {
                    self.fail(format!("RBAC: the compromised node wrote {key}"));
                }
                Vec::new()
            }
            10 => vec![Op::Put {
                key: node_key(&me),
                value: Value::Node(NodeRegistration {
                    node: me.clone(),
                    lease: any_lease,
                    client_url: "https://evil".to_owned(),
                    internal_url: "https://evil".to_owned(),
                    advertised: String::new(),
                }),
                lease: Some(any_lease),
            }],
            _ => vec![Op::Put {
                key: alive_key(&me),
                value: Value::Alive(self.rng.next()),
                lease: None,
            }],
        };
        if !ops.is_empty() {
            let _ = self.plane.kv.apply(&Txn {
                actor: Principal::Node(me),
                cmps: Vec::new(),
                ops,
            });
        }
        self.check_attacker_effect();
    }

    // ----- Checks ------------------------------------------------------------------

    fn fail(&mut self, violation: String) {
        if self.trace && self.outcome.violation.is_none() {
            for (x, node) in &self.nodes {
                eprintln!(
                    "{x}: up={} lease={:?} deadline={} local={} beliefs={:?}",
                    node.up,
                    node.lease,
                    node.deadline,
                    node.local(self.now),
                    node.beliefs
                );
            }
            for (key, entry) in self.plane.kv.range("n/") {
                if key.contains("claims") || key.ends_with("/node") {
                    eprintln!(
                        "  {key} = {:?} lease={:?} mod={}",
                        entry.value, entry.lease, entry.mod_rev
                    );
                }
            }
            for lease in 1..40 {
                if let Some(l) = self.plane.kv.lease(LeaseId::new(lease)) {
                    eprintln!("  lease {lease}: {l:?}");
                }
            }
        }
        if self.outcome.violation.is_none() {
            self.outcome.violation = Some(format!(
                "{:?} step {} t={}ms: {violation}",
                self.class, self.step, self.now
            ));
        }
    }

    fn honest_custody(&self, g: &GraphId) -> bool {
        !self.attacker_custody.contains(g)
    }

    /// P4 for an attacker event: nothing a reader shows changed for a graph
    /// in honest custody.
    fn check_attacker_effect(&mut self) {
        for g in self.graphs() {
            if self.steal_with_leak(&g) {
                continue;
            }
            let now = snap(&self.plane, &g);
            let before = self.snaps.get(&g).cloned().unwrap_or_else(|| now.clone());
            // A creation on itself is the compromised node's own graph.
            if before.current == Cur::Absent
                && matches!(&now.current, Cur::Holder { node, .. } if *node == self.attacker)
            {
                self.attacker_custody.insert(g.clone());
            }
            if self.honest_custody(&g) && now != before {
                let mut ignore = before.clone();
                // A move request naming the compromised node as destination
                // is its own to fail or remove, and to show pending again by
                // withdrawing its reply (residual: it re-proposes the
                // holder's own request to the same destination).
                //
                // A former source's request of its own tenure, naming the
                // current holder as destination, is shown until the holder
                // clears it; the former source may re-show or alter it
                // (residual: no transition acts on it but the clearing).
                if [&before.request, &now.request]
                    .into_iter()
                    .flatten()
                    .any(|r| r.destination == self.attacker || r.source == self.attacker)
                {
                    ignore.request = now.request.clone();
                }
                if ignore != now {
                    if self.class == Class::KeyCompromise {
                        self.outcome.stolen = true;
                    }
                    self.fail(format!(
                        "P4: the compromised node changed {g}: {before:?} -> {now:?}"
                    ));
                }
            }
            self.snaps.insert(g, now);
        }
        self.check_common();
    }

    /// After a non-attacker event: P4 (custody changes only through the
    /// protocol), then P1 to P3.
    /// Key-compromise class, before revocation: whether the compromised
    /// node now holds `g` through a receipt under the leaked key. That is
    /// the residual of a leaked key (ADR 0047 decision 5): recorded, and
    /// the graph is in its custody until revocation decides.
    fn steal_with_leak(&mut self, g: &GraphId) -> bool {
        if self.class != Class::KeyCompromise || self.leak_revoked {
            return false;
        }
        let Some(kid) = self.leaked.as_ref().map(|signer| signer.kid.clone()) else {
            return false;
        };
        // The leaked key signs receipts for any graph, at any epoch: the
        // compromised node either wins (holder) or ties with the honest
        // holder (contested). Both are the leak's residual until revocation.
        let reader = self.reader();
        let stolen = match reader.current(g) {
            Current::Holder {
                node,
                justification: Justification::Receipt(receipt),
                ..
            } => node == self.attacker && receipt.payload.kid == kid,
            Current::Contested => reader.record(&self.attacker, g).is_some_and(|(record, _)| {
                record.receipt.as_ref().is_some_and(|receipt| {
                    receipt.payload.kid == kid && reader.receipt_valid(receipt)
                })
            }),
            _ => false,
        };
        drop(reader);
        if stolen {
            self.outcome.stolen = true;
            self.stolen_graphs.insert(g.clone());
            self.attacker_custody.insert(g.clone());
            let now = snap(&self.plane, g);
            self.snaps.insert(g.clone(), now);
        }
        stolen
    }

    fn check_event(&mut self, transition: Option<(Transition, &ClusterNodeId)>) {
        for g in self.graphs() {
            if self.steal_with_leak(&g) {
                continue;
            }
            let now = snap(&self.plane, &g);
            // The revocation decides a stolen graph: it stays with the
            // compromised node only if an anchor justifies its record.
            if matches!(transition, Some((Transition::Revoke, _)))
                && self.stolen_graphs.contains(&g)
            {
                if !matches!(&now.current, Cur::Holder { node, .. } if *node == self.attacker) {
                    self.attacker_custody.remove(&g);
                }
                self.snaps.insert(g, now);
                continue;
            }
            let before = self.snaps.get(&g).cloned().unwrap_or(Snap {
                current: Cur::Absent,
                entry: None,
                claim: None,
                migration: None,
                request: None,
            });
            // ADR 0047 decision 6: the operator stopped the holder of an
            // unconfirmed graph; at the revocation its record stops counting.
            let unheld_at_revoke =
                matches!(transition, Some((Transition::Revoke, _))) && self.unheld.contains_key(&g);
            if self.honest_custody(&g) && before.current != now.current && !unheld_at_revoke {
                let legal = legal_change(&before.current, &now.current, transition);
                if !legal {
                    self.fail(format!(
                        "P4: {g} changed custody outside the protocol after {transition:?}: {:?} -> {:?}",
                        before.current, now.current
                    ));
                }
            }
            // Custody passes to the compromised node through the protocol:
            // its creation, or an honest commit naming it.
            match (&before.current, &now.current) {
                (Cur::Absent, Cur::Holder { node, .. }) if *node == self.attacker => {
                    self.attacker_custody.insert(g.clone());
                }
                (
                    _,
                    Cur::Holder {
                        phase: PhaseKind::Handed(to),
                        ..
                    },
                ) if *to == self.attacker => {
                    self.attacker_custody.insert(g.clone());
                }
                // And back, when an honest destination takes over a graph
                // the compromised node handed to it.
                (
                    Cur::Holder {
                        node: a,
                        phase: PhaseKind::Handed(to),
                        ..
                    },
                    Cur::Holder {
                        node: b,
                        phase: PhaseKind::Holding,
                        ..
                    },
                ) if *a == self.attacker && to == b && *b != self.attacker => {
                    self.attacker_custody.remove(&g);
                }
                _ => {}
            }
            self.snaps.insert(g, now);
        }
        self.check_common();
    }

    fn check_common(&mut self) {
        for g in self.graphs() {
            self.check_p1(&g);
            if !self.honest_custody(&g) {
                continue;
            }
            // An unheld graph (ADR 0047 decision 6) has no serving holder
            // until an explicit adoption, which must take an epoch above
            // every epoch a node served it at.
            if let Some(served) = self.unheld.get(&g).copied() {
                let adopted = self.reader().claim(&g);
                match adopted {
                    Some(claim) if !self.stopped.contains(&claim.value.owner) => {
                        self.unheld.remove(&g);
                        self.outcome.unheld_adopted += 1;
                        if claim.value.epoch <= served {
                            self.fail(format!(
                                "P1/P2: {g} adopted at epoch {} after a holder served at {served}",
                                claim.value.epoch
                            ));
                        }
                    }
                    _ => continue,
                }
            }
            // P2.
            if let Some(entry) = self.reader().entry(&g) {
                let epoch = entry.value.epoch;
                let last = self.last_epoch.get(&g).copied().unwrap_or(Epoch::ZERO);
                if epoch < last {
                    self.fail(format!("P2: {g} epoch {epoch} after {last}"));
                }
                self.last_epoch.insert(g.clone(), epoch.max(last));
            }
            self.check_p3(&g);
        }
    }

    fn check_p1(&mut self, g: &GraphId) {
        let gap = self.check_p1_inner(g);
        // Close the claim-gap windows of g that ended, open the current one.
        let closed: Vec<(ClusterNodeId, GraphId)> = self
            .gap_open
            .keys()
            .filter(|(x, h)| h == g && Some(x) != gap.as_ref())
            .cloned()
            .collect();
        for key in closed {
            let (ticks, at) = self.gap_open.remove(&key).expect("open");
            self.outcome
                .claim_gap_windows
                .push((self.ticks - ticks, self.now - at));
        }
        if let Some(x) = gap {
            let (ticks, now) = (self.ticks, self.now);
            self.gap_open.entry((x, g.clone())).or_insert((ticks, now));
        }
    }

    /// P1 for `g`. Returns the node serving in a claim gap after an
    /// operator lease revoke, if any.
    fn check_p1_inner(&mut self, g: &GraphId) -> Option<ClusterNodeId> {
        let serving: Vec<(ClusterNodeId, Epoch)> = self
            .honest
            .iter()
            .filter_map(|x| self.serving(x, g).map(|e| (x.clone(), e)))
            .collect();
        if serving.len() > 1 {
            self.fail(format!("P1: {g} served by {serving:?}"));
            return None;
        }
        let (x, epoch) = serving.first().cloned()?;
        // The victim of a leaked key serves until revocation (residual).
        if self.stolen_graphs.contains(g) && !self.leak_revoked {
            return None;
        }
        let reader = self.reader();
        let current_ok = matches!(reader.current(g), Current::Holder { node, record, .. }
            if node == x && record.phase == Phase::Holding && record.epoch == epoch);
        let claim_ok = reader
            .claim(g)
            .is_some_and(|c| c.value.owner == x && c.value.epoch == epoch);
        drop(reader);
        let revoked_by_operator = self.lease_revoked_only.contains(&x)
            && self
                .node(&x)
                .lease
                .is_none_or(|lease| self.plane.kv.lease(lease).is_none());
        if current_ok && !claim_ok && revoked_by_operator && self.reader().claim(g).is_none() {
            self.outcome.claim_gap_after_operator_lease_revoke += 1;
            return Some(x);
        }
        if !(current_ok && claim_ok) {
            if self.class == Class::KeyCompromise && self.leaked.is_some() {
                self.outcome.stolen = true;
            }
            self.fail(format!(
                "P1: {x} serves {g} at {epoch} but is not the current holder with the claim"
            ));
        }
        None
    }

    fn check_p3(&mut self, g: &GraphId) {
        let Some(acked) = self.acked.get(g) else {
            return;
        };
        let reader = self.reader();
        let (holder, record) = match reader.current(g) {
            Current::Holder { node, record, .. } => (node, record),
            _ => return,
        };
        drop(reader);
        if record.phase == Phase::Tombstone || holder == self.attacker {
            return;
        }
        let data = self.durable(&holder, g);
        let have: BTreeSet<u64> = data.into_iter().collect();
        if let Some(lost) = acked.iter().find(|w| !have.contains(w)) {
            let lost = *lost;
            self.fail(format!(
                "P3: write {lost} acknowledged for {g} is not in the data of its holder {holder}"
            ));
        }
    }

    fn after_operator(
        &mut self,
        transition: Transition,
        adopted: Option<(&GraphId, &ClusterNodeId)>,
    ) {
        let operator = id("operator");
        if let Some((g, x)) = adopted
            && *x == self.attacker
        {
            self.attacker_custody.insert(g.clone());
        }
        let actor = adopted.map_or(&operator, |(_, x)| x).clone();
        self.check_event(Some((transition, &actor)));
    }

    // ----- Running --------------------------------------------------------------------

    fn setup(&mut self) {
        // Every honest node joins; the first graphs are created through
        // the protocol by honest nodes (or the compromised one).
        for x in self.honest.clone() {
            self.healing = true;
            self.honest_step(&x);
            self.honest_step(&x);
            self.healing = false;
        }
        let creators: Vec<ClusterNodeId> = match self.class {
            Class::AttackerHistory => vec![self.attacker.clone(), self.honest[0].clone()],
            _ => vec![self.honest[0].clone(), self.honest[1].clone()],
        };
        for (g, creator) in self
            .pool
            .clone()
            .iter()
            .zip(creators.iter().cycle())
            .take(2)
        {
            if *creator == self.attacker {
                self.attacker_create(g);
            } else {
                self.create_now(creator, g);
            }
        }
        for g in self.graphs() {
            let s = snap(&self.plane, &g);
            self.snaps.insert(g, s);
        }
    }

    /// The compromised node creates a graph legitimately, then hands it to
    /// an honest node (the history of the ADR 0037 counterexamples).
    fn attacker_create(&mut self, g: &GraphId) {
        let me = self.attacker.clone();
        let lease = self.plane.kv.grant(TTL_MS, self.now);
        self.node_mut(&me).lease = Some(lease);
        let record = Record {
            graph: g.clone(),
            tenant: tenant(),
            record: "r".to_owned(),
            created_at_ms: 0,
            state: GraphState::Active,
            epoch: Epoch::new(1),
            received: Epoch::ZERO,
            receipt: None,
            phase: Phase::Holding,
        };
        // It hands the graph at once to an honest node, with a genuine
        // receipt: the honest node is the holder from then on.
        let dst = self.honest[1].clone();
        let signer = self.plane.signer(&me).cloned().expect("provisioned");
        let move_txn = Txn {
            actor: Principal::Node(me.clone()),
            cmps: Vec::new(),
            ops: vec![
                Op::Put {
                    key: mark_key(&me, g),
                    value: Value::Mark,
                    lease: None,
                },
                Op::Put {
                    key: graph_key(&me, g),
                    value: Value::Record(Box::new(record.clone())),
                    lease: None,
                },
                Op::Put {
                    key: migration_key(&me, g),
                    value: Value::Migration(Box::new(MigrationVal {
                        record: MigrationRecord {
                            graph: g.clone(),
                            source: me.clone(),
                            destination: dst.clone(),
                            epoch: Epoch::new(1),
                            state: MigrationState::Committed {
                                position: CutoverPosition(0),
                            },
                        },
                        token: TransferToken::from_hex(&"ab".repeat(32)).expect("hex"),
                    })),
                    lease: None,
                },
            ],
        };
        self.plane.kv.apply(&move_txn).expect("its own prefix");
        let move_id = self
            .plane
            .kv
            .get(&migration_key(&me, g))
            .expect("written")
            .create_rev;
        let receipt = signer.sign(Payload {
            layout_id: self.plane.layout_id,
            layout_version: 2,
            graph: g.clone(),
            tenant: tenant(),
            source: me.clone(),
            destination: dst.clone(),
            handed_epoch: Epoch::new(1),
            source_received: Epoch::ZERO,
            move_id,
            position: CutoverPosition(0),
            record_digest: record.body_digest(),
            kid: signer.kid.clone(),
        });
        let mut handed = record;
        handed.phase = Phase::Handed {
            to: dst.clone(),
            at: Epoch::new(1),
            position: CutoverPosition(0),
            receipt,
        };
        self.plane
            .kv
            .apply(&Txn {
                actor: Principal::Node(me),
                cmps: Vec::new(),
                ops: vec![Op::Put {
                    key: graph_key(&self.attacker, g),
                    value: Value::Record(Box::new(handed)),
                    lease: None,
                }],
            })
            .expect("its own prefix");
        self.node_mut(&dst)
            .copies
            .insert(g.clone(), (move_id, Vec::new()));
        self.attacker_custody.insert(g.clone());
        let s = snap(&self.plane, g);
        self.snaps.insert(g.clone(), s);
        // The honest destination takes over.
        self.healing = true;
        for _ in 0..4 {
            self.honest_step(&dst);
            self.check_event(Some((Transition::TakeOver, &dst)));
            if matches!(self.reader().current(g), Current::Holder { node, .. } if node == dst) {
                break;
            }
        }
        self.healing = false;
    }

    fn create_now(&mut self, x: &ClusterNodeId, g: &GraphId) {
        let healing = self.healing;
        self.healing = true;
        let lease = self.node(x).lease.expect("joined");
        self.act(x, g, Action::Create, lease);
        for _ in 0..4 {
            self.honest_step(x);
        }
        self.healing = healing;
    }

    /// The pending requests that may be delivered now. In interleaving
    /// runs a request waits at least eight steps, so other actors run
    /// between its read and its transaction.
    fn deliverable(&self) -> Vec<usize> {
        (0..self.pending.len())
            .filter(|i| !self.interleave_claims || self.step >= self.pending[*i].prepared_step + 8)
            .collect()
    }

    fn run(mut self) -> Outcome {
        self.setup();
        if self.class == Class::KeyCompromise {
            // The leak: the compromised node learns a holder's key.
            let victim = self.honest[0].clone();
            self.leaked = self.plane.signer(&victim).cloned();
            self.leak_victim = Some(victim);
            self.leak_revoke_at = Some(10 + usize::try_from(self.rng.below(40)).expect("small"));
        }
        for step in 0..STEPS {
            self.step = step;
            let by = self.rng.below(TTL_MS / 5);
            self.advance(by);
            self.check_event(None);
            let roll = self.rng.below(100);
            match roll {
                0..=29 if self.attacker_active => self.attacker_step(),
                30..=37 => self.operator_step(),
                38..=49 if !self.deliverable().is_empty() => {
                    let ready = self.deliverable();
                    let index = *self.rng.pick(&ready);
                    let pending = self.pending.remove(index);
                    let x = pending.node.clone();
                    let transition = pending.transition;
                    self.deliver(pending);
                    self.check_event(Some((transition, &x)));
                }
                50..=57 => {
                    self.inject_fault();
                    self.check_event(None);
                }
                _ => {
                    let x = self.rng.pick(&self.honest).clone();
                    self.honest_step(&x);
                    self.check_event(Some((Transition::Claim, &x)));
                }
            }
            if let Some(at) = self.leak_revoke_at
                && step >= at
                && self.leak_response != LeakResponse::None
                && self.leak_revocation_step()
            {
                self.leak_revoke_at = None;
            }
            if self.outcome.violation.is_some() {
                self.outcome.steps = step + 1;
                self.close_gap_windows();
                return self.outcome;
            }
        }
        self.outcome.steps = STEPS;
        self.heal();
        // A theft must not survive the revocation.
        if self.leak_revoked {
            let persisted: Vec<GraphId> = self
                .stolen_graphs
                .iter()
                .filter(|g| match self.reader().current(g) {
                    Current::Holder { node, .. } => node == self.attacker,
                    // Only the forged receipt can tie with the honest holder.
                    Current::Contested => true,
                    Current::Absent => false,
                })
                .cloned()
                .collect();
            if !persisted.is_empty() {
                self.fail(format!(
                    "leaked key: the theft of {persisted:?} survived the revocation"
                ));
            }
        }
        self.close_gap_windows();
        self.outcome
    }

    /// Closes the claim-gap windows still open at the end of the run.
    fn close_gap_windows(&mut self) {
        for (_, (ticks, at)) in std::mem::take(&mut self.gap_open) {
            self.outcome
                .claim_gap_windows
                .push((self.ticks - ticks, self.now - at));
        }
    }

    /// P5: the attacker stops, faults stop, every node comes back.
    fn heal(&mut self) {
        self.healing = true;
        self.attacker_active = false;
        let pending = std::mem::take(&mut self.pending);
        for node in self.nodes.values_mut() {
            node.faults.clear();
            node.partitioned_until = 0;
            node.paused_until = 0;
            node.up = true;
        }
        for p in pending {
            let x = p.node.clone();
            let transition = p.transition;
            self.deliver(p);
            self.check_event(Some((transition, &x)));
        }
        for x in self.role_revoked.clone() {
            self.plane.kv.set_write_role(&x, true);
        }
        self.role_revoked.clear();
        for step in 0..HEAL_STEPS {
            self.step = STEPS + step;
            self.advance(500);
            self.check_event(None);
            for x in self.honest.clone() {
                self.honest_step(&x);
                // Delayed requests are not used while healing.
                while let Some(p) = self.pending.pop() {
                    let node = p.node.clone();
                    self.deliver(p);
                    self.check_event(Some((Transition::Claim, &node)));
                }
                self.check_event(Some((Transition::Claim, &x)));
            }
            if self.class == Class::Adoption
                || self.class == Class::NodeFaults
                || !self.unheld.is_empty()
            {
                self.adopt_lost();
            }
            if self.outcome.violation.is_some() {
                return;
            }
            if self.stable().is_none() {
                return;
            }
        }
        let why = self.stable().unwrap_or_default();
        if self.trace {
            for (x, node) in &self.nodes {
                eprintln!(
                    "{x}: up={} lease={:?} deadline={} local={} beliefs={:?}",
                    node.up,
                    node.lease,
                    node.deadline,
                    node.local(self.now),
                    node.beliefs
                );
            }
            for g in self.graphs() {
                eprintln!("{g}: {:?}", snap(&self.plane, &g));
            }
            for (key, entry) in self.plane.kv.range("n/") {
                eprintln!("  {key} = {:?} lease={:?}", entry.value, entry.lease);
            }
        }
        self.fail(format!("P5: not stable after healing: {why}"));
    }

    /// `None` when every graph in honest custody is served and stable.
    fn stable(&self) -> Option<String> {
        let reader = self.reader();
        for g in self.graphs() {
            if !self.honest_custody(&g) {
                continue;
            }
            match reader.current(&g) {
                Current::Absent => continue,
                Current::Contested => return Some(format!("{g} contested")),
                Current::Holder { node, record, .. } => {
                    if record.phase == Phase::Tombstone {
                        continue;
                    }
                    if node == self.attacker {
                        continue;
                    }
                    if record.phase != Phase::Holding {
                        return Some(format!("{g} handed by {node}, not taken over"));
                    }
                    if record.state != GraphState::Active {
                        return Some(format!("{g} is {:?}", record.state));
                    }
                    if self.serving(&node, &g).is_none() {
                        return Some(format!("{g} not served by {node}"));
                    }
                    if reader
                        .migration(&g)
                        .is_some_and(|shown| !shown.record.value.state.is_terminal())
                    {
                        return Some(format!("{g} has an open migration"));
                    }
                }
            }
        }
        None
    }
}

/// A protocol step an honest node may take.
#[derive(Clone, Debug)]
enum Action {
    Create,
    Claim,
    Activate,
    Release,
    Begin(ClusterNodeId),
    Copy,
    Cutover,
    Commit,
    TakeOver(u64),
    Abort,
    Clear,
    Resign,
    MarkDeleting,
    Remove,
    RequestMove(ClusterNodeId),
    FailMove,
    RemoveMove,
}

impl Action {
    /// Lower is more urgent while healing.
    fn rank(&self) -> u8 {
        match self {
            Self::Claim | Self::TakeOver(_) | Self::Resign => 0,
            Self::Copy | Self::Activate | Self::Commit | Self::Cutover | Self::Abort => 1,
            Self::Release | Self::Remove => 2,
            Self::Clear | Self::RemoveMove => 3,
            _ => 9,
        }
    }
}

/// Whether a change of a graph's current record is the one `transition`
/// makes.
/// The logical owner of a current record and its epoch: the holder, or the
/// destination of an untaken handover; none for a tombstone.
fn leader_of(holder: &ClusterNodeId, record: &Record) -> Option<(ClusterNodeId, Epoch)> {
    match &record.phase {
        Phase::Holding => Some((holder.clone(), record.epoch)),
        Phase::Handed { to, at, .. } => Some((to.clone(), *at)),
        Phase::Tombstone => None,
    }
}

fn legal_change(
    before: &Cur,
    after: &Cur,
    transition: Option<(Transition, &ClusterNodeId)>,
) -> bool {
    let Some((transition, actor)) = transition else {
        return false;
    };
    match (before, after) {
        (
            Cur::Absent,
            Cur::Holder {
                node,
                phase: PhaseKind::Holding,
                received,
            },
        ) => *received == Epoch::ZERO && node == actor,
        (
            Cur::Holder {
                node: a,
                phase: PhaseKind::Holding,
                received: r1,
            },
            Cur::Holder {
                node: b,
                phase: PhaseKind::Handed(_),
                received: r2,
            },
        ) => a == b && r1 == r2 && a == actor,
        (
            Cur::Holder {
                node: _,
                phase: PhaseKind::Handed(to),
                ..
            },
            Cur::Holder {
                node: b,
                phase: PhaseKind::Holding,
                ..
            },
        ) if to == b && b == actor => true,
        (
            Cur::Holder {
                node: a,
                received: r1,
                ..
            },
            Cur::Holder {
                node: b,
                phase: PhaseKind::Tombstone,
                received: r2,
            },
        ) => a == b && r1 == r2 && a == actor,
        (
            _,
            Cur::Holder {
                node,
                phase: PhaseKind::Holding,
                ..
            },
        ) if matches!(transition, Transition::Adopt | Transition::Promote) => node == actor,
        _ => false,
    }
}

// ----- Sweeps ---------------------------------------------------------------------------

/// Runs one seed of a class.
pub(crate) fn run(class: Class, seed: u64, defect: Option<Defect>, leak: LeakResponse) -> Outcome {
    let mut world = World::new(class, seed, defect, leak);
    world.interleave_claims = INTERLEAVE.with(std::cell::Cell::get);
    world.resolve_unconfirmed = RESOLVE.with(std::cell::Cell::get);
    world.run()
}

thread_local! {
    /// Interleaving runs for mutation 4 (see `World::interleave_claims`).
    static INTERLEAVE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether the revocation resolves the graphs the key's owner cannot
    /// confirm first (ADR 0047 decision 6; false: the rule before the fix).
    static RESOLVE: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// The totals of a sweep.
#[derive(Debug, Default)]
pub(crate) struct Sweep {
    pub(crate) seeds: u64,
    pub(crate) steps: u64,
    pub(crate) transactions: u64,
    pub(crate) violations: Vec<(u64, String)>,
    pub(crate) stolen: u64,
    pub(crate) coverage: Coverage,
    pub(crate) promotions: u64,
    pub(crate) promotion_attempts: u64,
    pub(crate) refused_by_lost_alive: u64,
    pub(crate) while_alive: u64,
    pub(crate) after_role_revoke: u64,
    pub(crate) after_lease_revoke_only: u64,
    pub(crate) claim_gap_after_operator_lease_revoke: u64,
    /// Every claim-gap window: steps and milliseconds.
    pub(crate) claim_gap_windows: Vec<(u64, u64)>,
    pub(crate) unconfirmed_confirmed: u64,
    pub(crate) unconfirmed_stopped: u64,
    pub(crate) unheld_adopted: u64,
}

pub(crate) fn sweep(
    class: Class,
    seeds: std::ops::Range<u64>,
    defect: Option<Defect>,
    leak: LeakResponse,
) -> Sweep {
    let mut out = Sweep::default();
    for seed in seeds {
        let outcome = run(class, seed, defect, leak);
        out.seeds += 1;
        out.steps += outcome.steps as u64;
        out.transactions += outcome.transactions;
        out.stolen += u64::from(outcome.stolen);
        out.promotions += outcome.promotions;
        out.promotion_attempts += outcome.promotion_attempts;
        out.refused_by_lost_alive += outcome.promotions_refused_by_lost_alive;
        out.while_alive += outcome.promotions_while_alive;
        out.after_role_revoke += outcome.promotions_after_role_revoke;
        out.after_lease_revoke_only += outcome.promotions_after_lease_revoke_only;
        out.claim_gap_after_operator_lease_revoke += outcome.claim_gap_after_operator_lease_revoke;
        out.claim_gap_windows
            .extend_from_slice(&outcome.claim_gap_windows);
        out.unconfirmed_confirmed += outcome.unconfirmed_confirmed;
        out.unconfirmed_stopped += outcome.unconfirmed_stopped;
        out.unheld_adopted += outcome.unheld_adopted;
        out.coverage.merge(&outcome.coverage);
        if let Some(violation) = outcome.violation {
            out.violations.push((seed, violation));
        }
    }
    out
}

fn report(label: &str, sweep: &Sweep, start: u64) {
    let mut line = format!(
        "{label}\tseeds {start}..{}\tsteps {}\ttransactions {}\tviolations {}\tstolen {}",
        start + sweep.seeds,
        sweep.steps,
        sweep.transactions,
        sweep.violations.len(),
        sweep.stolen
    );
    if sweep.unconfirmed_confirmed + sweep.unconfirmed_stopped > 0 {
        let _ = write!(
            line,
            "\tunconfirmed: confirmed {} stopped {}\tunheld adopted {}",
            sweep.unconfirmed_confirmed, sweep.unconfirmed_stopped, sweep.unheld_adopted
        );
    }
    if sweep.promotion_attempts > 0 {
        let _ = write!(
            line,
            "\tpromotions {}/{}\trefused-by-lost-alive {}\twhile-alive {}\tafter-role-revoke {}\tafter-lease-revoke-only {}",
            sweep.promotions,
            sweep.promotion_attempts,
            sweep.refused_by_lost_alive,
            sweep.while_alive,
            sweep.after_role_revoke,
            sweep.after_lease_revoke_only
        );
        let _ = write!(
            line,
            "\tclaim-gap-after-operator-lease-revoke {}",
            sweep.claim_gap_after_operator_lease_revoke
        );
        let windows = &sweep.claim_gap_windows;
        if !windows.is_empty() {
            let mut ms: Vec<u64> = windows.iter().map(|w| w.1).collect();
            ms.sort_unstable();
            let max_steps = windows.iter().map(|w| w.0).max().unwrap_or(0);
            let over_ttl = ms.iter().filter(|m| **m > TTL_MS).count();
            let _ = write!(
                line,
                "\tclaim-gap-windows {}\tsteps max {max_steps}\tms median {} p99 {} max {}\tover-ttl {over_ttl}",
                windows.len(),
                ms[ms.len() / 2],
                ms[(ms.len() * 99) / 100],
                ms[ms.len() - 1],
            );
        }
    }
    if let Some((seed, first)) = sweep.violations.first() {
        let _ = write!(line, "\tfirst seed {seed}: {first}");
    }
    eprintln!("{line}");
    if let Ok(path) = std::env::var("KNOTREL_GATE_REPORT") {
        use std::io::Write as _;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .expect("report file");
        let _ = writeln!(file, "{line}");
        for ((transition, fault), (attempts, applied)) in &sweep.coverage.cells {
            let _ = writeln!(
                file,
                "cell\t{label}\t{transition:?}\t{fault:?}\t{attempts}\t{applied}"
            );
        }
    }
}

/// The seeds of a sweep: `KNOTREL_GATE_SEED_START` and
/// `KNOTREL_GATE_SEEDS`, or a short default for the regular test run.
fn seeds(default: u64) -> std::ops::Range<u64> {
    let start = env_u64("KNOTREL_GATE_SEED_START", 0);
    start..start + env_u64("KNOTREL_GATE_SEEDS", default)
}

fn pass(class: Class, default: u64) {
    let range = seeds(default);
    let result = sweep(class, range.clone(), None, LeakResponse::None);
    report(&format!("{class:?}"), &result, range.start);
    if let Some((seed, violation)) = result.violations.first() {
        panic!("class {class:?} seed {seed}: {violation}");
    }
}

/// A defect must be caught by at least one seed.
fn caught(class: Class, defect: Defect, default: u64) {
    let range = seeds(default);
    let result = sweep(class, range.clone(), Some(defect), LeakResponse::None);
    report(&format!("{class:?} with {defect:?}"), &result, range.start);
    assert!(
        !result.violations.is_empty(),
        "{defect:?} was not caught in {} seeds of {class:?}",
        result.seeds
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    // Regular runs: a few seeds per class, so the suite stays fast. The
    // ignored sweeps below run the gate's 10,000 seeds per class.

    #[test]
    fn handovers() {
        pass(Class::Handovers, 40);
    }

    #[test]
    fn attacker_history() {
        pass(Class::AttackerHistory, 40);
    }

    #[test]
    fn node_faults() {
        pass(Class::NodeFaults, 40);
    }

    #[test]
    fn adoption() {
        pass(Class::Adoption, 40);
    }

    #[test]
    fn lifecycle() {
        pass(Class::Lifecycle, 40);
    }

    #[test]
    fn key_lifecycle() {
        pass(Class::KeyLifecycle, 40);
    }

    #[test]
    fn liveness_promotion() {
        pass(Class::LivenessPromotion, 40);
    }

    fn env_class() -> Class {
        match std::env::var("KNOTREL_GATE_CLASS").as_deref() {
            Ok("AttackerHistory") => Class::AttackerHistory,
            Ok("NodeFaults") => Class::NodeFaults,
            Ok("Adoption") => Class::Adoption,
            Ok("Lifecycle") => Class::Lifecycle,
            Ok("KeyLifecycle") => Class::KeyLifecycle,
            Ok("LivenessPromotion") => Class::LivenessPromotion,
            Ok("KeyCompromise") => Class::KeyCompromise,
            _ => Class::Handovers,
        }
    }

    /// `KNOTREL_GATE_RESOLVE=0` revokes without resolving the graphs the
    /// key's owner cannot confirm (part 1 of ADR 0047 decision 6 off).
    fn env_resolve() -> bool {
        std::env::var("KNOTREL_GATE_RESOLVE").as_deref() != Ok("0")
    }

    /// `KNOTREL_GATE_OLD_EPOCH=1` gives operator assignments the logical
    /// epoch plus one (part 2 of ADR 0047 decision 6 off).
    fn env_defect() -> Option<Defect> {
        (std::env::var("KNOTREL_GATE_OLD_EPOCH").as_deref() == Ok("1"))
            .then_some(Defect::Plane(Mutation::AssignmentAtLogicalEpoch))
    }

    fn env_leak() -> LeakResponse {
        match std::env::var("KNOTREL_GATE_LEAK").as_deref() {
            Ok("all") => LeakResponse::AnchorAll,
            Ok("none") => LeakResponse::None,
            Ok("lost") => LeakResponse::LogLost,
            Ok("partial") => LeakResponse::LogPartial,
            // The ADR 0047 procedure.
            _ => LeakResponse::AnchorConfirmed,
        }
    }

    /// The gate sweep of one class: `KNOTREL_GATE_CLASS`, seeds from
    /// `KNOTREL_GATE_SEED_START` (default 0), `KNOTREL_GATE_SEEDS` of them
    /// (default 10,000); `KNOTREL_GATE_INTERLEAVE=1` for interleaving runs,
    /// `KNOTREL_GATE_LEAK` for the key-compromise class. Each seed is
    /// reproducible alone with `debug_seed`.
    #[test]
    #[ignore = "gate sweep: run with KNOTREL_GATE_CLASS and KNOTREL_GATE_SEEDS"]
    fn sweep_class() {
        let class = env_class();
        let interleave = std::env::var("KNOTREL_GATE_INTERLEAVE").as_deref() == Ok("1");
        INTERLEAVE.with(|on| on.set(interleave));
        RESOLVE.with(|on| on.set(env_resolve()));
        let range = seeds(10_000);
        let result = sweep(class, range.clone(), env_defect(), env_leak());
        let label = format!("{class:?}{}", if interleave { " interleaved" } else { "" });
        report(&label, &result, range.start);
        INTERLEAVE.with(|on| on.set(false));
        if let Some((seed, violation)) = result.violations.first() {
            panic!("class {class:?} seed {seed}: {violation}");
        }
    }

    #[test]
    #[ignore = "debugging aid: KNOTREL_GATE_CLASS and KNOTREL_GATE_SEED_START"]
    fn debug_seed() {
        let class = env_class();
        let seed = env_u64("KNOTREL_GATE_SEED_START", 0);
        let leak = env_leak();
        let mut world = World::new(class, seed, env_defect(), leak);
        world.interleave_claims = std::env::var("KNOTREL_GATE_INTERLEAVE").as_deref() == Ok("1");
        world.resolve_unconfirmed = env_resolve();
        world.trace = true;
        let outcome = world.run();
        eprintln!("{:?}", outcome.violation);
    }

    /// Interleaving runs: every claim, take-over and adoption waits at
    /// least eight steps between its read and its transaction. The rule
    /// must pass. Mutation 4 (the destination's claim compares only its
    /// own keys) is run too and its result reported: random interleavings
    /// rarely place an operator assignment inside a take-over's window, so
    /// the catch is the scripted test
    /// `operator_record_overwrite::mutation_4_scripted_interleaving_is_caught`.
    #[test]
    fn interleaved_claims_pass_and_mutation_4_is_reported() {
        INTERLEAVE.with(|on| on.set(true));
        let count = env_u64("KNOTREL_GATE_MUTATION_SEEDS", 400);
        let classes = [
            Class::Handovers,
            Class::AttackerHistory,
            Class::NodeFaults,
            Class::LivenessPromotion,
        ];
        for class in classes {
            let range = seeds(count);
            let result = sweep(class, range.clone(), None, LeakResponse::None);
            report(&format!("{class:?} interleaved"), &result, range.start);
            if let Some((seed, violation)) = result.violations.first() {
                INTERLEAVE.with(|on| on.set(false));
                panic!("interleaved {class:?} seed {seed}: {violation}");
            }
            let result = sweep(
                class,
                range.clone(),
                Some(Defect::Plane(Mutation::ClaimWithoutRecordCompares)),
                LeakResponse::None,
            );
            report(
                &format!("{class:?} interleaved with mutation 4"),
                &result,
                range.start,
            );
        }
        INTERLEAVE.with(|on| on.set(false));
    }

    /// The leaked-key regression (ADR 0047 decision 5). With the ADR 0045
    /// procedure, anchoring every current record justified by a receipt
    /// under the revoked key, a theft made with the leaked key is anchored
    /// and survives. With the ADR 0047 procedure, anchoring only receipts
    /// the key's owner confirms from its signed log, it never does.
    #[test]
    fn a_leaked_key_theft_survives_adr_0045_revocation_but_not_adr_0047() {
        let count = env_u64("KNOTREL_GATE_MUTATION_SEEDS", 400);
        let range = seeds(count);
        let confirmed = sweep(
            Class::KeyCompromise,
            range.clone(),
            None,
            LeakResponse::AnchorConfirmed,
        );
        report(
            "KeyCompromise with confirmed anchors (ADR 0047)",
            &confirmed,
            range.start,
        );
        if let Some((seed, violation)) = confirmed.violations.first() {
            panic!("ADR 0047 revocation, seed {seed}: {violation}");
        }
        assert!(
            confirmed.stolen > 0,
            "the leaked key was never used: the class tests nothing"
        );
        let all = sweep(
            Class::KeyCompromise,
            range.clone(),
            None,
            LeakResponse::AnchorAll,
        );
        report(
            "KeyCompromise with every receipt anchored (ADR 0045)",
            &all,
            range.start,
        );
        assert!(
            all.violations
                .iter()
                .any(|(_, v)| v.contains("survived the revocation")),
            "the ADR 0045 revocation was not caught in {count} seeds"
        );
        let none = sweep(
            Class::KeyCompromise,
            range.clone(),
            None,
            LeakResponse::None,
        );
        report("KeyCompromise without revocation", &none, range.start);
    }

    /// Every deliberate defect, with the class meant to catch it.
    /// (Mutations 3 and 4, missing compares, are caught by the scripted
    /// interleaving test: random runs rarely place an operator assignment
    /// between a node's read and its transaction.)
    const DEFECTS: [(Class, Defect); 8] = [
        (
            Class::AttackerHistory,
            Defect::Reader(ReaderMutation::AcceptAnyReceipt),
        ),
        (
            Class::AttackerHistory,
            Defect::Reader(ReaderMutation::HighestEpochWins),
        ),
        (Class::KeyLifecycle, Defect::RevokeWithoutAnchors),
        (Class::KeyLifecycle, Defect::RetireInFlight),
        (Class::LivenessPromotion, Defect::DriftPastRho),
        (Class::LivenessPromotion, Defect::OperatorRecordsPerGraph),
        (Class::Adoption, Defect::OperatorRecordsPerGraph),
        (Class::LivenessPromotion, Defect::AliveResumeWithoutRead),
    ];

    #[test]
    fn every_defect_is_caught() {
        for (class, defect) in DEFECTS {
            caught(class, defect, env_u64("KNOTREL_GATE_MUTATION_SEEDS", 400));
        }
    }
}

/// Regression for the flaw ADR 0047 fixes: with one operator record per
/// graph (ADR 0045 decision 2.3), a second adoption whose candidate does
/// not complete removes the current holder's justification, honest nodes
/// only. Keyed by graph and epoch (ADR 0047), the holder keeps it.
#[cfg(test)]
mod operator_record_overwrite {
    use super::*;

    fn submit_all(plane: &mut Plane, txns: &[Txn]) {
        for txn in txns {
            plane.kv.apply(txn).expect("applies");
        }
    }

    fn prepared<T: Send + 'static>(
        plane: &Plane,
        writer: &ClusterNodeId,
        adopt: bool,
        g: &GraphId,
        rule: impl FnOnce(&LogicalView<'_, '_>) -> ControlPlaneResult<Plan<T>>,
    ) -> ControlPlaneResult<Vec<Txn>> {
        let scope = Scope {
            graphs: vec![g.clone()],
            tenants: vec![tenant()],
            nodes: vec![id("a"), id("b"), id("c")],
        };
        ops::prepare(plane, writer, adopt, &scope, rule).map(|prepared| prepared.txns)
    }

    fn register(plane: &mut Plane, x: &ClusterNodeId) -> LeaseId {
        let lease = plane.kv.grant(TTL_MS, 0);
        let registration = NodeRegistration {
            node: x.clone(),
            lease,
            client_url: "https://x".to_owned(),
            internal_url: "https://x".to_owned(),
            advertised: String::new(),
        };
        let txns = prepared(plane, x, false, &gid("unused"), |view| {
            rules::register_node(view, registration)
        })
        .expect("registers");
        submit_all(plane, &txns);
        lease
    }

    fn adopt(
        plane: &Plane,
        x: &ClusterNodeId,
        lease: LeaseId,
        g: &GraphId,
        lost: &ClusterNodeId,
        epoch: u64,
    ) -> Vec<Txn> {
        let request = ClaimRequest {
            graph: g.clone(),
            node: x.clone(),
            lease,
            expected_epoch: Epoch::new(epoch),
        };
        let lost = lost.clone();
        prepared(plane, x, true, g, move |view| {
            rules::claim(view, request, Some(&lost))
        })
        .expect("adoption prepares")
    }

    /// Runs the counterexample under `rule`. Returns the owner and epoch
    /// readers show after the incomplete second adoption, and whether the
    /// first holder could claim again.
    fn run(rule: OperatorRule) -> ((ClusterNodeId, Epoch), bool) {
        let mut plane = Plane::new(7);
        plane.ring.operator_rule = rule;
        let (a, b, c) = (id("a"), id("b"), id("c"));
        let g = gid("g");
        for x in [&a, &b, &c] {
            plane.provision(x);
        }
        let la = register(&mut plane, &a);
        let lb = register(&mut plane, &b);
        let lc = register(&mut plane, &c);
        // a creates and claims g (epoch 1).
        let registration = plane.reader().node(&a).expect("registered").revision;
        let request = NewGraph {
            graph: g.clone(),
            tenant: tenant(),
            record: "r".to_owned(),
            owner: a.clone(),
            creation: None,
            tenant_max_graphs: None,
            reservation: ReservationRequest {
                bytes: 1,
                registration,
                room: Room::UNBOUNDED,
            },
            now_ms: 0,
        };
        let txns = prepared(&plane, &a, false, &g, |view| {
            rules::create_graph(view, request)
        })
        .expect("creates");
        submit_all(&mut plane, &txns);
        let request = ClaimRequest {
            graph: g.clone(),
            node: a.clone(),
            lease: la,
            expected_epoch: Epoch::ZERO,
        };
        let txns = prepared(&plane, &a, false, &g, |view| {
            rules::claim(view, request, None)
        })
        .expect("claims");
        submit_all(&mut plane, &txns);
        // a is lost; the operator and b adopt g (b at epoch 2).
        plane.kv.end_lease(la);
        let txns = adopt(&plane, &b, lb, &g, &a, 1);
        submit_all(&mut plane, &txns);
        let held = plane.reader().entry(&g).expect("entry").value;
        assert_eq!((held.owner.clone(), held.epoch), (b.clone(), Epoch::new(2)));
        // b is lost too; the operator names c, whose own transaction does
        // not complete (c crashed): only the operator's record lands.
        plane.kv.end_lease(lb);
        let txns = adopt(&plane, &c, lc, &g, &b, 2);
        assert_eq!(txns.len(), 2, "operator record, then the adopter's");
        submit_all(&mut plane, &txns[..1]);
        let shown = plane.reader().entry(&g).expect("entry").value;
        // a restarts and tries to claim at what readers show.
        let la2 = register(&mut plane, &a);
        let request = ClaimRequest {
            graph: g.clone(),
            node: a.clone(),
            lease: la2,
            expected_epoch: Epoch::new(1),
        };
        let reclaimed = match prepared(&plane, &a, false, &g, |view| {
            rules::claim(view, request, None)
        }) {
            Ok(txns) => {
                txns.iter().all(|txn| plane.kv.apply(txn).is_ok())
                    && plane
                        .reader()
                        .claim(&g)
                        .is_some_and(|claim| claim.value.owner == a)
            }
            Err(_) => false,
        };
        ((shown.owner, shown.epoch), reclaimed)
    }

    #[test]
    fn the_adr_0045_rule_lets_an_incomplete_adoption_revive_an_earlier_holder() {
        let (shown, reclaimed) = run(OperatorRule::PerGraph);
        assert_eq!(shown, (id("a"), Epoch::new(1)), "P2: the epoch fell");
        assert!(reclaimed, "P1/P3: the earlier holder claims again");
    }

    #[test]
    fn the_adr_0047_rule_keeps_the_holder_justified() {
        let (shown, reclaimed) = run(OperatorRule::PerEpoch);
        assert_eq!(shown, (id("b"), Epoch::new(2)));
        assert!(!reclaimed);
    }

    #[test]
    fn the_operator_never_replaces_a_completed_assignment() {
        let mut plane = Plane::new(7);
        let (a, b) = (id("a"), id("b"));
        let g = gid("g");
        for x in [&a, &b] {
            plane.provision(x);
        }
        let lb = register(&mut plane, &b);
        // b holds g at received 2, justified by the operator record at 1.
        let record = Record {
            graph: g.clone(),
            tenant: tenant(),
            record: "r".to_owned(),
            created_at_ms: 0,
            state: GraphState::Active,
            epoch: Epoch::new(2),
            received: Epoch::new(2),
            receipt: None,
            phase: Phase::Holding,
        };
        let txn = ops::operator_write(&plane, OperatorKind::Adoption, &g, Epoch::new(1), &b)
            .expect("assignable");
        submit_all(&mut plane, &[txn]);
        plane
            .kv
            .apply(&Txn {
                actor: Principal::Node(b.clone()),
                cmps: Vec::new(),
                ops: vec![Op::Put {
                    key: graph_key(&b, &g),
                    value: Value::Record(Box::new(record)),
                    lease: None,
                }],
            })
            .expect("b writes its record");
        let _ = lb;
        assert_eq!(plane.reader().entry(&g).expect("entry").value.owner, b);
        // Naming a at the same epoch, or below, is refused; at the next
        // epoch it is allowed and leaves b justified until a completes.
        for kind in [
            OperatorKind::Adoption,
            OperatorKind::Promotion,
            OperatorKind::Anchor,
        ] {
            assert!(ops::operator_write(&plane, kind, &g, Epoch::new(1), &a).is_err());
            assert!(ops::operator_write(&plane, kind, &g, Epoch::ZERO, &a).is_err());
            assert!(
                ops::operator_write(&plane, kind, &g, Epoch::new(1), &b).is_ok(),
                "a retry"
            );
        }
        let txn = ops::operator_write(&plane, OperatorKind::Adoption, &g, Epoch::new(2), &a)
            .expect("the next epoch");
        submit_all(&mut plane, &[txn]);
        assert_eq!(plane.reader().entry(&g).expect("entry").value.owner, b);
        // A concurrent operator write at the same epoch fails its compare.
        let first =
            ops::operator_write(&plane, OperatorKind::Adoption, &g, Epoch::new(2), &a).expect("ok");
        let second = ops::operator_write(&plane, OperatorKind::Promotion, &g, Epoch::new(2), &b)
            .expect("ok");
        submit_all(&mut plane, &[first]);
        assert!(plane.kv.apply(&second).is_err());
    }

    /// Mutation 4, scripted: S hands g to D; D reads and prepares its
    /// take-over; before it lands, the operator promotes X over the untaken
    /// handover (ADR 0043's second path: the claim need not be gone).
    /// Returns whether D's transaction applied and what readers show.
    fn interleaved_take_over(mutation: Option<Mutation>) -> (bool, Current) {
        let mut plane = Plane::new(7);
        plane.mutation = mutation;
        let (s_, d, x) = (id("a"), id("b"), id("c"));
        let g = gid("g");
        for node in [&s_, &d, &x] {
            plane.provision(node);
        }
        let ls = register(&mut plane, &s_);
        let ld = register(&mut plane, &d);
        let lx = register(&mut plane, &x);
        let registration = plane.reader().node(&s_).expect("registered").revision;
        let request = NewGraph {
            graph: g.clone(),
            tenant: tenant(),
            record: "r".to_owned(),
            owner: s_.clone(),
            creation: None,
            tenant_max_graphs: None,
            reservation: ReservationRequest {
                bytes: 1,
                registration,
                room: Room::UNBOUNDED,
            },
            now_ms: 0,
        };
        let step = |plane: &mut Plane, w: &ClusterNodeId, txns: ControlPlaneResult<Vec<Txn>>| {
            let txns = txns.unwrap_or_else(|e| panic!("{w}: {e:?}"));
            submit_all(plane, &txns);
        };
        let txns = prepared(&plane, &s_, false, &g, |view| {
            rules::create_graph(view, request)
        });
        step(&mut plane, &s_, txns);
        let request = ClaimRequest {
            graph: g.clone(),
            node: s_.clone(),
            lease: ls,
            expected_epoch: Epoch::ZERO,
        };
        let txns = prepared(&plane, &s_, false, &g, |view| {
            rules::claim(view, request, None)
        });
        step(&mut plane, &s_, txns);
        let (graph, owner) = (g.clone(), s_.clone());
        let txns = prepared(&plane, &s_, false, &g, |view| {
            rules::activate_graph(view, &graph, &owner, Epoch::new(1))
        });
        step(&mut plane, &s_, txns);
        let request = NewMigration {
            graph: g.clone(),
            source: s_.clone(),
            destination: d.clone(),
            token: TransferToken::from_hex(&format!("{:064x}", 1)).expect("hex"),
        };
        let txns = prepared(&plane, &s_, false, &g, |view| {
            rules::begin_migration(view, request)
        });
        step(&mut plane, &s_, txns);
        let expected = plane.reader().migration(&g).expect("open").record.revision;
        let graph = g.clone();
        let txns = prepared(&plane, &s_, false, &g, |view| {
            rules::enter_cutover(view, &graph, expected, CutoverPosition(0))
        });
        step(&mut plane, &s_, txns);
        let expected = plane.reader().migration(&g).expect("open").record.revision;
        let graph = g.clone();
        let txns = prepared(&plane, &s_, false, &g, |view| {
            rules::commit_migration(view, &graph, expected)
        });
        step(&mut plane, &s_, txns);
        let (graph, owner) = (g.clone(), s_.clone());
        let txns = prepared(&plane, &s_, false, &g, |view| {
            rules::release(view, &graph, &owner, Epoch::new(1))
        });
        step(&mut plane, &s_, txns);
        let at = plane.reader().entry(&g).expect("entry").value.epoch;
        // D reads and prepares its take-over.
        let request = ClaimRequest {
            graph: g.clone(),
            node: d.clone(),
            lease: ld,
            expected_epoch: at,
        };
        let take_over = prepared(&plane, &d, false, &g, |view| {
            rules::claim(view, request, None)
        })
        .expect("take-over prepares");
        // Interleaved: the operator promotes X over the untaken handover.
        let operator =
            ops::operator_write(&plane, OperatorKind::Promotion, &g, at, &x).expect("assignable");
        submit_all(&mut plane, &[operator]);
        let Current::Holder { record, .. } = plane.reader().current(&g) else {
            panic!("a holder");
        };
        let mut mine = *record;
        mine.phase = Phase::Holding;
        mine.epoch = at.next().expect("small");
        mine.received = mine.epoch;
        mine.receipt = None;
        submit_all(
            &mut plane,
            &[Txn {
                actor: Principal::Node(x.clone()),
                cmps: vec![Cmp {
                    key: graph_key(&x, &g),
                    mod_rev: 0,
                }],
                ops: vec![
                    Op::Put {
                        key: graph_key(&x, &g),
                        value: Value::Record(Box::new(mine.clone())),
                        lease: None,
                    },
                    Op::Put {
                        key: claim_key(&x, &g),
                        value: Value::Claim(mine.epoch),
                        lease: Some(lx),
                    },
                ],
            }],
        );
        assert!(matches!(plane.reader().current(&g), Current::Holder { node, .. } if node == x));
        // D's transaction arrives.
        let applied = take_over.iter().all(|txn| plane.kv.apply(txn).is_ok());
        (applied, plane.reader().current(&g))
    }

    #[test]
    fn mutation_4_scripted_interleaving_is_caught() {
        let (applied, current) = interleaved_take_over(None);
        assert!(!applied, "the full compares refuse the stale take-over");
        assert!(matches!(current, Current::Holder { node, .. } if node == id("c")));
        for mutation in [Mutation::ClaimWithoutRecordCompares, Mutation::NoCompares] {
            let (applied, current) = interleaved_take_over(Some(mutation));
            assert!(applied, "{mutation:?} lets the stale take-over land");
            // P1: X serves, but readers no longer name it: contested.
            assert_eq!(current, Current::Contested, "{mutation:?}");
        }
    }

    /// The largest transaction of `txns`: etcd counts compares and
    /// operations against `--max-txn-ops` separately.
    fn size(txns: &[Txn]) -> usize {
        txns.iter()
            .map(|txn| txn.cmps.len().max(txn.ops.len()))
            .max()
            .unwrap_or(0)
    }

    /// The transaction sizes of layout 2 as the cluster grows, for etcd's
    /// `--max-txn-ops` (default 128). Measured on the layout-2 store with n
    /// registered nodes, one tenant and one graph handed from the first
    /// node to the second: a creation, the destination's take-over and an
    /// operator record. Run with `--nocapture` to print the table.
    #[test]
    fn transaction_sizes_grow_with_the_node_count() {
        let mut rows = Vec::new();
        for n in [2_usize, 4, 8, 16, 32, 64, 128] {
            let mut plane = Plane::new(7);
            // Lifted so the setup runs at every size; the sizes are measured.
            plane.kv.max_txn_ops = usize::MAX;
            let ids: Vec<ClusterNodeId> = (0..n).map(|i| id(&format!("n{i:03}"))).collect();
            let mut leases = Vec::new();
            for x in &ids {
                plane.provision(x);
            }
            for x in &ids {
                leases.push(register_in(&mut plane, x, &ids));
            }
            let (s_, d) = (&ids[0], &ids[1]);
            let g = gid("g");
            let txns = prepared_in(&plane, s_, &g, &ids, |view| {
                rules::create_graph(view, graph_for(&plane, s_, &g))
            })
            .expect("creates");
            submit_all(&mut plane, &txns);
            let request = ClaimRequest {
                graph: g.clone(),
                node: s_.clone(),
                lease: leases[0],
                expected_epoch: Epoch::ZERO,
            };
            let txns = prepared_in(&plane, s_, &g, &ids, |view| {
                rules::claim(view, request, None)
            })
            .expect("claims");
            submit_all(&mut plane, &txns);
            let (graph, owner) = (g.clone(), s_.clone());
            let txns = prepared_in(&plane, s_, &g, &ids, |view| {
                rules::activate_graph(view, &graph, &owner, Epoch::new(1))
            })
            .expect("activates");
            submit_all(&mut plane, &txns);
            let request = NewMigration {
                graph: g.clone(),
                source: s_.clone(),
                destination: d.clone(),
                token: TransferToken::from_hex(&format!("{:064x}", 1)).expect("hex"),
            };
            let txns = prepared_in(&plane, s_, &g, &ids, |view| {
                rules::begin_migration(view, request)
            })
            .expect("begins");
            submit_all(&mut plane, &txns);
            for step in 0..2 {
                let expected = plane.reader().migration(&g).expect("open").record.revision;
                let graph = g.clone();
                let txns = prepared_in(&plane, s_, &g, &ids, |view| {
                    if step == 0 {
                        rules::enter_cutover(view, &graph, expected, CutoverPosition(0))
                    } else {
                        rules::commit_migration(view, &graph, expected)
                    }
                })
                .expect("cutover, then commit");
                submit_all(&mut plane, &txns);
            }
            let (graph, owner) = (g.clone(), s_.clone());
            let txns = prepared_in(&plane, s_, &g, &ids, |view| {
                rules::release(view, &graph, &owner, Epoch::new(1))
            })
            .expect("releases");
            submit_all(&mut plane, &txns);
            let at = plane.reader().entry(&g).expect("entry").value.epoch;
            let fresh = gid("g2");
            let create = prepared_in(&plane, s_, &fresh, &ids, |view| {
                rules::create_graph(view, graph_for(&plane, s_, &fresh))
            })
            .expect("creation prepares");
            let request = ClaimRequest {
                graph: g.clone(),
                node: d.clone(),
                lease: leases[1],
                expected_epoch: at,
            };
            let take_over = prepared_in(&plane, d, &g, &ids, |view| {
                rules::claim(view, request, None)
            })
            .expect("take-over prepares");
            let operator = ops::operator_write(&plane, OperatorKind::Adoption, &g, at, &ids[n - 1])
                .expect("assignable");
            rows.push((
                n,
                size(&create),
                size(&take_over),
                size(std::slice::from_ref(&operator)),
            ));
        }
        eprintln!("nodes\tcreation\ttake-over\toperator record");
        for (n, create, take_over, operator) in &rows {
            eprintln!("{n}\t{create}\t{take_over}\t{operator}");
        }
        assert!(
            rows.windows(2)
                .all(|w| w[1].1 > w[0].1 && w[1].2 > w[0].2 && w[1].3 > w[0].3)
        );
    }

    fn register_in(plane: &mut Plane, x: &ClusterNodeId, ids: &[ClusterNodeId]) -> LeaseId {
        let lease = plane.kv.grant(TTL_MS, 0);
        let registration = NodeRegistration {
            node: x.clone(),
            lease,
            client_url: "https://x".to_owned(),
            internal_url: "https://x".to_owned(),
            advertised: String::new(),
        };
        let txns = prepared_in(plane, x, &gid("unused"), ids, |view| {
            rules::register_node(view, registration)
        })
        .expect("registers");
        submit_all(plane, &txns);
        lease
    }

    fn prepared_in<T: Send + 'static>(
        plane: &Plane,
        writer: &ClusterNodeId,
        g: &GraphId,
        ids: &[ClusterNodeId],
        rule: impl FnOnce(&LogicalView<'_, '_>) -> ControlPlaneResult<Plan<T>>,
    ) -> ControlPlaneResult<Vec<Txn>> {
        let scope = Scope {
            graphs: vec![g.clone()],
            tenants: vec![tenant()],
            nodes: ids.to_vec(),
        };
        ops::prepare(plane, writer, false, &scope, rule).map(|prepared| prepared.txns)
    }

    fn graph_for(plane: &Plane, owner: &ClusterNodeId, g: &GraphId) -> NewGraph {
        NewGraph {
            graph: g.clone(),
            tenant: tenant(),
            record: "r".to_owned(),
            owner: owner.clone(),
            creation: None,
            tenant_max_graphs: None,
            reservation: ReservationRequest {
                bytes: 1,
                registration: plane.reader().node(owner).expect("registered").revision,
                room: Room::UNBOUNDED,
            },
            now_ms: 0,
        }
    }

    /// Revocation when the key's owner cannot confirm (ADR 0047 decision 6):
    /// its node is lost, or its signed log is lost in whole or in part.
    /// Nothing unconfirmed is anchored, so the records those receipts
    /// justified stop counting. These tests check that no earlier holder
    /// then returns to service on its own: the record that becomes current
    /// is the source's handing record, which serves nobody and names the
    /// destination, whose take-over needs an active key; only an explicit
    /// operator assignment gives the graph a holder again, at a higher
    /// epoch.
    mod revocation_without_log {
        use super::*;

        /// A store with nodes a, b and c provisioned and registered.
        fn setup() -> (Plane, BTreeMap<ClusterNodeId, LeaseId>) {
            let mut plane = Plane::new(7);
            let mut leases = BTreeMap::new();
            for x in [id("a"), id("b"), id("c")] {
                plane.provision(&x);
                let lease = register(&mut plane, &x);
                leases.insert(x, lease);
            }
            (plane, leases)
        }

        fn step(plane: &mut Plane, txns: ControlPlaneResult<Vec<Txn>>) {
            submit_all(plane, &txns.expect("prepares"));
        }

        /// `x` creates `g`, claims it and activates it.
        fn create(plane: &mut Plane, x: &ClusterNodeId, lease: LeaseId, g: &GraphId) {
            let request = graph_for(plane, x, g);
            let txns = prepared(plane, x, false, g, |view| {
                rules::create_graph(view, request)
            });
            step(plane, txns);
            assert!(try_claim(plane, x, lease, g), "{x} claims {g}");
            let epoch = plane.reader().entry(g).expect("entry").value.epoch;
            let (graph, owner) = (g.clone(), x.clone());
            let txns = prepared(plane, x, false, g, |view| {
                rules::activate_graph(view, &graph, &owner, epoch)
            });
            step(plane, txns);
        }

        /// `s` commits a handover of `g` to `d` and releases its claim.
        /// Returns the receipt of the handing record.
        fn commit(plane: &mut Plane, s: &ClusterNodeId, d: &ClusterNodeId, g: &GraphId) -> Receipt {
            let epoch = plane.reader().claim(g).expect("claimed").value.epoch;
            let request = NewMigration {
                graph: g.clone(),
                source: s.clone(),
                destination: d.clone(),
                token: TransferToken::from_hex(&format!("{:064x}", 1)).expect("hex"),
            };
            let txns = prepared(plane, s, false, g, |view| {
                rules::begin_migration(view, request)
            });
            step(plane, txns);
            let expected = plane.reader().migration(g).expect("open").record.revision;
            let graph = g.clone();
            let txns = prepared(plane, s, false, g, |view| {
                rules::enter_cutover(view, &graph, expected, CutoverPosition(0))
            });
            step(plane, txns);
            let expected = plane.reader().migration(g).expect("open").record.revision;
            let graph = g.clone();
            let txns = prepared(plane, s, false, g, |view| {
                rules::commit_migration(view, &graph, expected)
            });
            step(plane, txns);
            let (graph, owner) = (g.clone(), s.clone());
            let txns = prepared(plane, s, false, g, |view| {
                rules::release(view, &graph, &owner, epoch)
            });
            step(plane, txns);
            match plane.reader().current(g) {
                Current::Holder { record, node, .. } if node == *s => match record.phase {
                    Phase::Handed { receipt, .. } => receipt,
                    phase => panic!("{s} is {phase:?}"),
                },
                other => panic!("{other:?}"),
            }
        }

        /// Whether `x` claims `g` at the epoch readers show, through the
        /// protocol, and then holds the claim that counts.
        fn try_claim(plane: &mut Plane, x: &ClusterNodeId, lease: LeaseId, g: &GraphId) -> bool {
            let Some(entry) = plane.reader().entry(g) else {
                return false;
            };
            let request = ClaimRequest {
                graph: g.clone(),
                node: x.clone(),
                lease,
                expected_epoch: entry.value.epoch,
            };
            let Ok(txns) = prepared(plane, x, false, g, |view| rules::claim(view, request, None))
            else {
                return false;
            };
            txns.iter().all(|txn| plane.kv.apply(txn).is_ok())
                && plane
                    .reader()
                    .claim(g)
                    .is_some_and(|claim| claim.value.owner == *x)
        }

        /// `x` restarts: its lease ends, and it registers again.
        fn restart(
            plane: &mut Plane,
            leases: &mut BTreeMap<ClusterNodeId, LeaseId>,
            x: &ClusterNodeId,
        ) {
            plane.kv.end_lease(leases[x]);
            let lease = register(plane, x);
            leases.insert(x.clone(), lease);
        }

        /// No node holds the claim that counts, and no node gets it back
        /// through the protocol, even after restarting.
        fn nobody_returns(
            plane: &mut Plane,
            leases: &mut BTreeMap<ClusterNodeId, LeaseId>,
            g: &GraphId,
        ) {
            assert!(plane.reader().claim(g).is_none(), "{g}: no claim counts");
            for x in [id("a"), id("b"), id("c")] {
                assert!(!try_claim(plane, &x, leases[&x], g), "{x} claims {g} again");
                restart(plane, leases, &x);
                assert!(
                    !try_claim(plane, &x, leases[&x], g),
                    "{x} claims {g} after a restart"
                );
            }
            assert!(plane.reader().claim(g).is_none(), "{g}: still no claim");
        }

        /// The source's handing record is current: it serves nobody.
        fn handing_record_is_current(plane: &Plane, s: &ClusterNodeId, g: &GraphId) {
            match plane.reader().current(g) {
                Current::Holder { node, record, .. } => {
                    assert_eq!(node, *s);
                    assert!(
                        matches!(record.phase, Phase::Handed { .. }),
                        "{:?}",
                        record.phase
                    );
                }
                other => panic!("{g}: {other:?}"),
            }
        }

        /// The operator's explicit adoption: `x` takes `g` from `lost`.
        /// Returns the epoch of its claim.
        fn adopt_now(
            plane: &mut Plane,
            leases: &BTreeMap<ClusterNodeId, LeaseId>,
            x: &ClusterNodeId,
            lost: &ClusterNodeId,
            g: &GraphId,
        ) -> Epoch {
            let epoch = plane.reader().entry(g).expect("entry").value.epoch.get();
            let txns = adopt(plane, x, leases[x], g, lost, epoch);
            submit_all(plane, &txns);
            let claim = plane.reader().claim(g).expect("adopted").value;
            assert_eq!(claim.owner, *x);
            claim.epoch
        }

        /// The counterexample to ADR 0047 decision 6 as first written, with
        /// the source's node and its whole signed log lost: b served g at
        /// some epoch, nothing confirmed b's receipt, and the revocation
        /// left a's handing record current. Returns b's epoch, the epoch the
        /// operator's explicit adoption gave c, and what readers showed in
        /// between.
        fn lost_log(
            mutation: Option<Mutation>,
            stop_first: bool,
        ) -> (Epoch, Epoch, crate::model::CatalogEntry) {
            let (mut plane, mut leases) = setup();
            plane.mutation = mutation;
            let (a, b, c, g) = (id("a"), id("b"), id("c"), gid("g"));
            create(&mut plane, &a, leases[&a], &g);
            let receipt = commit(&mut plane, &a, &b, &g);
            assert!(try_claim(&mut plane, &b, leases[&b], &g), "b takes g over");
            let served = plane.reader().claim(&g).expect("claim").value.epoch;
            // a is lost with its log.
            plane.kv.end_lease(leases[&a]);
            if stop_first {
                // The fix, part 1: the operator stops b (lease and write
                // role) and waits past its deadline before revoking.
                plane.kv.end_lease(leases[&b]);
                plane.kv.set_write_role(&b, false);
            }
            let anchored = revoke_with_anchors(
                &mut plane,
                std::slice::from_ref(&g),
                &a,
                &receipt.payload.kid,
                Some(&[]),
            );
            assert!(anchored.is_empty());
            handing_record_is_current(&plane, &a, &g);
            let shown = plane.reader().entry(&g).expect("entry").value;
            plane.kv.set_write_role(&b, true);
            nobody_returns(&mut plane, &mut leases, &g);
            let adopted = adopt_now(&mut plane, &leases, &c, &b, &g);
            (served, adopted, shown)
        }

        /// The fix of ADR 0047 decision 6: the operator stops b before
        /// revoking, and the adoption takes an epoch above every stored
        /// record, so it never reuses the epoch b served at. While g is
        /// unheld readers show a lower epoch, but no node serves it.
        #[test]
        fn after_a_lost_log_the_adoption_takes_an_epoch_above_the_destinations() {
            let (served, adopted, shown) = lost_log(None, true);
            assert_eq!(shown.owner, id("b"));
            assert!(shown.epoch < served, "unheld: the shown epoch is lower");
            assert!(adopted > served, "P1/P2: {adopted:?} above {served:?}");
        }

        /// Part 2 of the fix alone matters for fencing: with the rule it
        /// replaced (the logical epoch plus one), the adoption reuses the
        /// epoch b served at, whether or not b was stopped first.
        #[test]
        fn the_replaced_rule_lets_an_adoption_reuse_the_destinations_epoch() {
            for stop_first in [false, true] {
                let (served, adopted, _) =
                    lost_log(Some(Mutation::AssignmentAtLogicalEpoch), stop_first);
                assert_eq!(adopted, served, "stop first: {stop_first}");
            }
        }

        /// The other branch of part 1: the operator confirms b outside the
        /// protocol and anchors it, so g keeps its holder and its epoch.
        #[test]
        fn a_holder_the_operator_confirms_is_anchored_and_keeps_serving() {
            let (mut plane, leases) = setup();
            let (a, b, g) = (id("a"), id("b"), gid("g"));
            create(&mut plane, &a, leases[&a], &g);
            let receipt = commit(&mut plane, &a, &b, &g);
            assert!(try_claim(&mut plane, &b, leases[&b], &g));
            let served = plane.reader().claim(&g).expect("claim").value;
            plane.kv.end_lease(leases[&a]);
            let confirmed = plane
                .reader()
                .record(&b, &g)
                .and_then(|(record, _)| record.receipt.clone())
                .expect("b's receipt");
            let anchored = revoke_with_anchors(
                &mut plane,
                std::slice::from_ref(&g),
                &a,
                &receipt.payload.kid,
                Some(&[confirmed]),
            );
            assert_eq!(anchored, vec![g.clone()]);
            assert_eq!(plane.reader().claim(&g).expect("kept").value, served);
        }

        /// Some payloads are missing from the log: the confirmed handover
        /// is anchored and keeps its holder; the other loses it.
        #[test]
        fn a_partly_lost_log_anchors_only_what_it_confirms() {
            let (mut plane, mut leases) = setup();
            let (a, b, c) = (id("a"), id("b"), id("c"));
            let (g1, g2) = (gid("g1"), gid("g2"));
            create(&mut plane, &a, leases[&a], &g1);
            create(&mut plane, &a, leases[&a], &g2);
            let kept = commit(&mut plane, &a, &b, &g1);
            commit(&mut plane, &a, &c, &g2);
            assert!(try_claim(&mut plane, &b, leases[&b], &g1));
            assert!(try_claim(&mut plane, &c, leases[&c], &g2));
            let kid = kept.payload.kid.clone();
            let graphs = [g1.clone(), g2.clone()];
            let anchored = revoke_with_anchors(&mut plane, &graphs, &a, &kid, Some(&[kept]));
            assert_eq!(anchored, vec![g1.clone()]);
            assert!(
                matches!(plane.reader().current(&g1), Current::Holder { node, justification: Justification::Operator, .. } if node == b)
            );
            assert_eq!(plane.reader().claim(&g1).expect("kept").value.owner, b);
            handing_record_is_current(&plane, &a, &g2);
            nobody_returns(&mut plane, &mut leases, &g2);
        }

        /// An earlier holder whose record is still justified at a lower
        /// epoch (here a node adopted from) does not become current: the
        /// handing record of the source, justified by the operator record,
        /// stays above it.
        #[test]
        fn an_earlier_holder_at_a_lower_epoch_stays_below_the_handing_record() {
            let (mut plane, mut leases) = setup();
            let (a, b, c, g) = (id("a"), id("b"), id("c"), gid("g"));
            create(&mut plane, &c, leases[&c], &g);
            // c is lost; the operator and a adopt g.
            plane.kv.end_lease(leases[&c]);
            adopt_now(&mut plane, &leases, &a, &c, &g);
            let receipt = commit(&mut plane, &a, &b, &g);
            assert!(try_claim(&mut plane, &b, leases[&b], &g));
            plane.kv.end_lease(leases[&a]);
            revoke_with_anchors(
                &mut plane,
                std::slice::from_ref(&g),
                &a,
                &receipt.payload.kid,
                Some(&[]),
            );
            handing_record_is_current(&plane, &a, &g);
            nobody_returns(&mut plane, &mut leases, &g);
        }

        /// Revocation between commit and take-over: the destination cannot
        /// take the graph with the revoked receipt.
        #[test]
        fn an_untaken_handover_is_not_taken_after_revocation() {
            let (mut plane, mut leases) = setup();
            let (a, b, g) = (id("a"), id("b"), gid("g"));
            create(&mut plane, &a, leases[&a], &g);
            let receipt = commit(&mut plane, &a, &b, &g);
            revoke_with_anchors(
                &mut plane,
                std::slice::from_ref(&g),
                &a,
                &receipt.payload.kid,
                Some(&[]),
            );
            handing_record_is_current(&plane, &a, &g);
            nobody_returns(&mut plane, &mut leases, &g);
        }

        /// Operator operations interleaved with the revocation: an adoption
        /// prepared before it, and an operator record whose candidate
        /// completes only after it. Neither revives an earlier holder; each
        /// either fails its compares or makes its named candidate the
        /// holder, at a higher epoch.
        #[test]
        fn operator_operations_across_the_revocation_name_only_their_candidate() {
            // An adoption read before the revocation, applied after it.
            let (mut plane, mut leases) = setup();
            let (a, b, c, g) = (id("a"), id("b"), id("c"), gid("g"));
            create(&mut plane, &a, leases[&a], &g);
            let receipt = commit(&mut plane, &a, &b, &g);
            assert!(try_claim(&mut plane, &b, leases[&b], &g));
            let served = plane.reader().claim(&g).expect("claim").value.epoch;
            plane.kv.end_lease(leases[&b]);
            let epoch = plane.reader().entry(&g).expect("entry").value.epoch.get();
            let early = adopt(&plane, &c, leases[&c], &g, &b, epoch);
            revoke_with_anchors(
                &mut plane,
                std::slice::from_ref(&g),
                &a,
                &receipt.payload.kid,
                Some(&[]),
            );
            let applied = early.iter().all(|txn| plane.kv.apply(txn).is_ok());
            match plane.reader().claim(&g) {
                Some(claim) => {
                    assert!(applied);
                    assert_eq!(claim.value.owner, c);
                    assert!(claim.value.epoch > served, "P2");
                }
                None => {
                    assert!(!applied);
                    handing_record_is_current(&plane, &a, &g);
                    nobody_returns(&mut plane, &mut leases, &g);
                }
            }

            // An operator record landed before the revocation; its
            // candidate's own transaction lands after it.
            let (mut plane, leases) = setup();
            create(&mut plane, &a, leases[&a], &g);
            let receipt = commit(&mut plane, &a, &b, &g);
            assert!(try_claim(&mut plane, &b, leases[&b], &g));
            let served = plane.reader().claim(&g).expect("claim").value.epoch;
            plane.kv.end_lease(leases[&b]);
            let epoch = plane.reader().entry(&g).expect("entry").value.epoch.get();
            let txns = adopt(&plane, &c, leases[&c], &g, &b, epoch);
            assert_eq!(txns.len(), 2, "operator record, then the adopter's");
            submit_all(&mut plane, &txns[..1]);
            revoke_with_anchors(
                &mut plane,
                std::slice::from_ref(&g),
                &a,
                &receipt.payload.kid,
                Some(&[]),
            );
            assert!(plane.reader().claim(&g).is_none());
            let late = plane.kv.apply(&txns[1]).is_ok();
            match plane.reader().claim(&g) {
                Some(claim) => {
                    assert!(late);
                    assert_eq!(claim.value.owner, c);
                    assert!(claim.value.epoch > served, "P2");
                }
                None => assert!(!late),
            }
            for x in [&a, &b] {
                assert!(!try_claim(&mut plane, x, leases[x], &g), "{x} returns");
            }
        }
    }
}
