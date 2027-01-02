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

use super::kv::{Cmp, Op, Principal, Txn, TxnError};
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
/// The operator's and the adopter's transactions together, for an adoption.
fn combined(adopt: bool) -> ops::Adoption {
    if adopt {
        ops::Adoption::Combined
    } else {
        ops::Adoption::No
    }
}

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
    /// The operator tool's operator record of an adoption or a promotion,
    /// before its candidate's transaction.
    OperatorRecord,
    /// An administrative exclusion: the operator revokes a node's lease and
    /// write role (gate document, section 9.1).
    Exclude,
    /// The operator restores an excluded node's write role.
    Readmit,
    /// The cleanup of an operator record (ADR 0047 decision 5).
    Cleanup,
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
    /// A node acted between the operator tool's read and its write.
    NodeInterleaved,
    /// A second instance of the operator tool assigned the same graph from
    /// the same read.
    ConcurrentOperator,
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
    /// The exclusion without part (a): the node keeps its write role.
    ExclusionWithoutRoleRevoke,
    /// The exclusion without part (b): the node does not stop when it
    /// detects a revocation, only at its deadline.
    ExclusionWithoutDetection,
    /// The exclusion without part (c): a new assignment of the node's
    /// graphs is allowed as soon as the revocations applied.
    ExclusionWithoutWait,
    /// None of the three parts: the lease revoke alone, then a new
    /// assignment at once (the procedure before section 9.1's fix).
    ExclusionLeaseOnly,
    /// ADR 0047 decision 5 without its condition: the operator tool deletes
    /// any operator record.
    CleanupWithoutCondition,
}

/// What one operator request meets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OpFault {
    None,
    /// Not delivered: nothing applied, and the tool knows it failed.
    Unavailable,
    /// Applied, but the answer is lost: the tool does not know.
    LostAnswer,
    /// Applied, then the tool crashes and abandons the rest of the
    /// operation, which it starts again later from a fresh read.
    Crash,
    /// The operator is partitioned from etcd: not delivered.
    Partition,
}

impl OpFault {
    fn delivered(self) -> bool {
        !matches!(self, Self::Unavailable | Self::Partition)
    }

    fn tag(self) -> Option<FaultKind> {
        match self {
            Self::None => None,
            Self::Unavailable => Some(FaultKind::Unavailable),
            Self::LostAnswer => Some(FaultKind::LostAnswer),
            Self::Crash => Some(FaultKind::Crash),
            Self::Partition => Some(FaultKind::Partition),
        }
    }
}

/// An administrative exclusion of a node: the combined strategy for the
/// window between a lease revoke and the stop of service (gate document,
/// section 9.1). The operator revokes the node's lease and its write role
/// (a); the node stops serving as soon as it detects either (b); and the
/// exclusion is complete, so a new assignment of its graphs is allowed,
/// only once the node's last local authorization has expired plus the drift
/// margin (c).
///
/// **The bound.** A node's local deadline is at most `send + TTL·(1 − ρ)`
/// on its own clock, where `send` is the local send time of its last
/// confirmed keep-alive, which precedes the revocation. A clock running at
/// least at rate `1 − ρ` covers `TTL·(1 − ρ)` local in at most one TTL of
/// real time. So the node stops serving at most one TTL after the
/// revocation, and the tool waits one TTL plus the margin `ρ·TTL` after it
/// knows the revocations applied.
#[derive(Clone, Debug, Default)]
struct Exclusion {
    /// When the first revocation applied in etcd: the start of the
    /// revocation interval (P1c).
    applied_at: Option<u64>,
    /// Whether the tool knows the lease revoke applied.
    lease_done: bool,
    /// Whether the tool knows the role revoke applied.
    role_done: bool,
    /// When the tool may declare the exclusion complete.
    complete_at: Option<u64>,
    /// The node's lease when the first revocation applied: serving under
    /// another lease is a renewal. (A keep-alive sent before the revocation
    /// and answered after it may still extend the deadline; the bound above
    /// covers it.)
    lease_at_revoke: Option<LeaseId>,
    /// When the node detected a revocation and stopped serving.
    detected: Option<u64>,
    /// The last time it was seen serving after the revocation applied.
    last_served: Option<u64>,
    /// Recorded in the outcome already.
    closed: bool,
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
    revoke_with_anchors_under(plane, graphs, node, kid, confirmed, &[]).0
}

/// [`revoke_with_anchors`], each operator request meeting the fault of the
/// same index in `faults` (none past its end). The procedure stops at the
/// first request the tool does not know applied: an anchor or the key state
/// may have applied, and the tool starts again later from a fresh read
/// (anchors naming the same holder are rewritten idempotently, ADR 0047
/// decision 2). Returns the anchored graphs, each request's fault and
/// whether it applied, and whether the key is known revoked.
fn revoke_with_anchors_under(
    plane: &mut Plane,
    graphs: &[GraphId],
    node: &ClusterNodeId,
    kid: &Kid,
    confirmed: Option<&[Receipt]>,
    faults: &[OpFault],
) -> (Vec<GraphId>, Vec<(OpFault, bool)>, bool) {
    let txns = ops::anchor_writes(plane, graphs, kid, confirmed);
    let mut anchored = Vec::new();
    let mut requests = Vec::new();
    let mut faults = faults.iter().copied();
    for (g, txn) in txns {
        let fault = faults.next().unwrap_or(OpFault::None);
        // The same operator rule as adoptions and promotions
        // (ADR 0047 decision 4).
        let applied = fault.delivered() && plane.kv.apply(&txn).is_ok();
        requests.push((fault, applied));
        if applied {
            anchored.push(g);
        }
        if fault != OpFault::None {
            return (anchored, requests, false);
        }
    }
    let fault = faults.next().unwrap_or(OpFault::None);
    if fault.delivered() {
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
    }
    requests.push((fault, fault.delivered()));
    (anchored, requests, fault == OpFault::None)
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
    /// Split adoptions (`World::split_adoption`): candidate transactions
    /// prepared after the operator record, and those that applied.
    pub(crate) split_adoptions_prepared: u64,
    pub(crate) split_adoptions_applied: u64,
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
    /// Graphs of stopped holders that a handover committed before the stop
    /// moved to a successor, which keeps them at revocation.
    pub(crate) unheld_moved_on: u64,
    /// P1a: checks that found a serving node, and acknowledged writes, each
    /// checked against every other node's service.
    pub(crate) p1a_checks: u64,
    pub(crate) p1a_acks: u64,
    /// P1a: checks that found a source serving reads only, frozen in a
    /// cutover.
    pub(crate) p1a_frozen_reads: u64,
    /// P1b: checks inside a revocation interval (a server without its
    /// claim), and checks of a victim of a leaked key before revocation.
    pub(crate) p1b_leak_residual: u64,
    /// P1c: revocation intervals, those ended by the node's detection, those
    /// in which it served until its deadline, and how long it served after
    /// the revocation applied (ms), per interval in which it served.
    pub(crate) p1c_intervals: u64,
    pub(crate) p1c_detected: u64,
    pub(crate) p1c_by_deadline: u64,
    pub(crate) p1c_served_after: Vec<u64>,
    /// Promotions refused because the leader's exclusion was not complete.
    pub(crate) promotions_refused_by_exclusion: u64,
    /// Adoptions the rule refused, and those among them refused because
    /// the previous holder's cutover was open (ADR 0051: only while its
    /// exclusion is not complete).
    pub(crate) adoptions_refused: u64,
    pub(crate) adoptions_refused_in_cutover: u64,
    /// Adoptions applied over the previous holder's open cutover.
    pub(crate) adoptions_over_cutover: u64,
    pub(crate) coverage: Coverage,
}

/// A view that withholds the proof of the previous holder's exclusion
/// from the adoption rule (ADR 0051): the model's adoption of a holder that
/// is merely down. Everything else is the wrapped view's.
struct Unproven<'v, V>(&'v V);

impl<V: rules::View> rules::View for Unproven<'_, V> {
    fn entry(&self, graph: &GraphId) -> Option<&crate::Versioned<crate::model::CatalogEntry>> {
        self.0.entry(graph)
    }
    fn claim(&self, graph: &GraphId) -> Option<&crate::Versioned<crate::model::Claim>> {
        self.0.claim(graph)
    }
    fn migration(&self, graph: &GraphId) -> Option<&crate::Versioned<MigrationRecord>> {
        self.0.migration(graph)
    }
    fn token(&self, graph: &GraphId) -> Option<&TransferToken> {
        self.0.token(graph)
    }
    fn node(&self, node: &ClusterNodeId) -> Option<&crate::Versioned<NodeRegistration>> {
        self.0.node(node)
    }
    fn tenant(&self, tenant: &TenantId) -> Option<&rules::TenantState> {
        self.0.tenant(tenant)
    }
    fn reservations(&self, node: &ClusterNodeId) -> &[crate::model::Reservation] {
        self.0.reservations(node)
    }
    fn move_request(&self, graph: &GraphId) -> Option<&crate::Versioned<MoveRequest>> {
        self.0.move_request(graph)
    }
    fn drain(&self, node: &ClusterNodeId) -> Option<&crate::Versioned<crate::model::Drain>> {
        self.0.drain(node)
    }
    fn lease_alive(&self, lease: LeaseId) -> bool {
        self.0.lease_alive(lease)
    }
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
    /// Administrative exclusions, open or recorded (section 9.1).
    exclusions: BTreeMap<ClusterNodeId, Exclusion>,
    /// P1a: the highest epoch at which an honest node served each graph,
    /// and that node.
    served_max: BTreeMap<GraphId, (Epoch, ClusterNodeId)>,
    /// The operator cannot reach etcd before this time.
    operator_partitioned_until: u64,
    /// Whether operator requests meet faults (off in scripted tests).
    operator_faults: bool,
    /// Key revocations the operator started and must finish: node, key,
    /// and whether it anchors.
    pending_revocations: Vec<(ClusterNodeId, Kid, bool)>,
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
    /// Adoptions as on etcd (#409 W2): the operator record alone, then up
    /// to three other steps, then the candidate's own read and transaction
    /// (`Adoption::CandidateOnly`) instead of the model's combined one.
    split_adoption: bool,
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
                (
                    Class::NodeFaults
                    | Class::LivenessPromotion
                    | Class::Lifecycle
                    | Class::KeyLifecycle,
                    _,
                ) => {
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
            exclusions: BTreeMap::new(),
            served_max: BTreeMap::new(),
            operator_partitioned_until: 0,
            operator_faults: true,
            pending_revocations: Vec::new(),
            stolen_graphs: BTreeSet::new(),
            to_retire: Vec::new(),
            observations: Vec::new(),
            role_revoked: BTreeSet::new(),
            lease_revoked_only: BTreeSet::new(),
            last_alive_ok: BTreeMap::new(),
            outcome: Outcome::default(),
            trace: false,
            interleave_claims: false,
            split_adoption: false,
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
        let belief = self.node(x).beliefs.get(g)?;
        self.serving_reads(x, g).filter(|_| !belief.frozen)
    }

    /// The epoch at which `x` serves reads of `g`: as [`Self::serving`],
    /// and also while its writes are frozen in a cutover. The server keeps
    /// serving reads until it learns the move's outcome or its local
    /// deadline passes (ADR 0028 decision 5; `ClusterNode::serves`).
    fn serving_reads(&self, x: &ClusterNodeId, g: &GraphId) -> Option<Epoch> {
        let node = self.node(x);
        let belief = node.beliefs.get(g)?;
        let local = node.local(self.now);
        let alive_ok = self.class != Class::LivenessPromotion || local < node.alive_deadline;
        (node.up && belief.claimed && local < node.deadline && alive_ok).then_some(belief.epoch)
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
        let Ok(prepared) = ops::prepare(&self.plane, writer, combined(adopt), &scope, rule) else {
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
            (
                Class::NodeFaults
                | Class::Adoption
                | Class::LivenessPromotion
                | Class::Lifecycle
                | Class::KeyLifecycle,
                5,
            ) => {
                node.partitioned_until = now + span;
                node.events += 1;
            }
            (
                Class::NodeFaults
                | Class::LivenessPromotion
                | Class::Adoption
                | Class::Lifecycle
                | Class::KeyLifecycle,
                6,
            ) => {
                node.paused_until = now + span;
                node.events += 1;
            }
            (Class::NodeFaults | Class::Adoption | Class::KeyLifecycle | Class::Lifecycle, 7) => {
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
                Class::NodeFaults
                | Class::Adoption
                | Class::Lifecycle
                | Class::LivenessPromotion
                | Class::KeyLifecycle,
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
        // Part (b) of the exclusion: a node that reaches etcd and finds its
        // lease revoked (its keep-alive fails) or its writes refused (its
        // write role revoked) stops serving at once. A partitioned or
        // paused node cannot detect it, and serves until its deadline.
        if self.exclusion_detection() && self.node(x).reachable(now) {
            let lease_gone = self
                .node(x)
                .lease
                .is_some_and(|lease| !self.plane.kv.lease_alive(lease));
            let refused = self.role_revoked.contains(x) && !self.healing;
            let local = self.node(x).local(now);
            if (lease_gone || refused) && local < self.node(x).deadline {
                let node = self.node_mut(x);
                node.deadline = 0;
                node.alive_deadline = 0;
                for belief in node.beliefs.values_mut() {
                    belief.claimed = false;
                }
                if let Some(exclusion) = self.exclusions.get_mut(x)
                    && exclusion.applied_at.is_some()
                    && exclusion.detected.is_none()
                {
                    exclusion.detected = Some(now);
                }
            }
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
                // P1a: no write is acknowledged once another node served
                // the graph at this epoch or a higher one.
                let epoch = self.serving(x, &g).expect("serving");
                self.outcome.p1a_acks += 1;
                if self.honest_custody(&g)
                    && let Some((later, y)) = self.served_max.get(&g).cloned()
                    && y != *x
                    && later >= epoch
                {
                    self.fail(format!(
                        "P1a: {x} acknowledged write {write} for {g} at {epoch} after {y} served it at {later}"
                    ));
                }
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
                    replica_set: None,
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
                // The source's durable state: its received copy if it has
                // not loaded it yet (it took the graph over, lost the
                // answer, and has acknowledged nothing since).
                let data = self.durable(&src, g);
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
                let position = CutoverPosition(self.durable(x, g).len() as u64);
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
                    // A source that learns its commit stops serving the
                    // graph, reads included (`migration::source`).
                    Effect::Released { graph: g.clone() },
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
        let operates = matches!(
            self.class,
            Class::Adoption
                | Class::NodeFaults
                | Class::KeyLifecycle
                | Class::LivenessPromotion
                | Class::KeyCompromise
        );
        if !operates {
            return;
        }
        // The operator may lose its connection to etcd for a while.
        if !self.healing && self.now >= self.operator_partitioned_until && self.rng.chance(4) {
            self.operator_partitioned_until = self.now + self.rng.below(2 * TTL_MS);
        }
        // Unfinished operations first: the tool retries from a fresh read.
        let unfinished = self
            .exclusions
            .iter()
            .find(|(_, e)| e.complete_at.is_none())
            .map(|(x, _)| x.clone());
        if let Some(y) = unfinished {
            self.exclude(&y);
            return;
        }
        if let Some((y, kid, anchors)) = self.pending_revocations.first().cloned() {
            if self.revoke_key(&y, &kid, anchors, None) {
                self.pending_revocations.remove(0);
            }
            return;
        }
        match self.class {
            Class::Adoption | Class::NodeFaults | Class::LivenessPromotion => {
                let readmit = self
                    .exclusions
                    .iter()
                    .find(|(x, e)| {
                        !self.stopped.contains(*x) && e.complete_at.is_some_and(|c| self.now >= c)
                    })
                    .map(|(x, _)| x.clone());
                // Readmission when due; otherwise cleanup 10 %, and, in the
                // adoption classes, an exclusion 15 % and adoption the rest;
                // in the liveness class, the promotion step the rest.
                let roll = self.rng.below(100);
                match readmit {
                    Some(y) if roll < 20 => self.readmit(&y),
                    _ if roll >= 90 => self.cleanup(),
                    _ if self.class == Class::LivenessPromotion => self.promotion_step(),
                    _ if roll >= 75 => self.exclusion_step(),
                    _ => self.adopt_lost(),
                }
            }
            Class::KeyLifecycle => {
                let roll = self.rng.below(100);
                if roll < 10 {
                    self.cleanup();
                } else if roll < 55 {
                    self.rotate();
                } else {
                    self.revoke();
                }
            }
            Class::KeyCompromise if !self.unheld.is_empty() => self.adopt_lost(),
            _ => {}
        }
    }

    // ----- Operator requests and exclusions (section 9.1) ---------------------------

    /// The fault the operator's next request meets.
    fn operator_fault(&mut self) -> OpFault {
        if self.healing || !self.operator_faults {
            return OpFault::None;
        }
        if self.now < self.operator_partitioned_until {
            return OpFault::Partition;
        }
        match self.rng.below(100) {
            0..=5 => OpFault::Unavailable,
            6..=11 => OpFault::LostAnswer,
            12..=14 => OpFault::Crash,
            _ => OpFault::None,
        }
    }

    /// Sends one operator request under `fault`. Returns whether it applied,
    /// and whether the tool knows it did (its answer arrived).
    fn operator_request(
        &mut self,
        transition: Transition,
        fault: OpFault,
        tags: &BTreeSet<FaultKind>,
        apply: impl FnOnce(&mut Self) -> bool,
    ) -> (bool, bool) {
        let applied = fault.delivered() && apply(self);
        let mut tags = tags.clone();
        tags.extend(fault.tag());
        self.outcome.coverage.record(transition, &tags, applied);
        if self.trace {
            eprintln!(
                "[{} t={}] operator {transition:?} fault={fault:?} applied={applied}",
                self.step, self.now
            );
        }
        (applied, applied && fault == OpFault::None)
    }

    fn exclusion_role(&self) -> bool {
        !matches!(
            self.defect,
            Some(Defect::ExclusionWithoutRoleRevoke | Defect::ExclusionLeaseOnly)
        )
    }

    fn exclusion_detection(&self) -> bool {
        !matches!(
            self.defect,
            Some(Defect::ExclusionWithoutDetection | Defect::ExclusionLeaseOnly)
        )
    }

    fn exclusion_wait(&self) -> bool {
        !matches!(
            self.defect,
            Some(Defect::ExclusionWithoutWait | Defect::ExclusionLeaseOnly)
        )
    }

    /// Whether the operator may assign `y`'s graphs to another node: `y`'s
    /// exclusion is complete (part (c)).
    fn exclusion_complete(&self, y: &ClusterNodeId) -> bool {
        self.exclusions
            .get(y)
            .and_then(|e| e.complete_at)
            .is_some_and(|c| self.now >= c)
    }

    /// Whether `y` is excluded and its exclusion is not complete.
    fn exclusion_open(&self, y: &ClusterNodeId) -> bool {
        self.exclusions.contains_key(y) && !self.exclusion_complete(y)
    }

    /// The operator excludes a node that holds a graph, when no exclusion
    /// is open.
    fn exclusion_step(&mut self) {
        if !self.exclusions.is_empty() {
            self.adopt_lost();
            return;
        }
        let reader = self.reader();
        let holders: Vec<ClusterNodeId> = self
            .graphs()
            .iter()
            .filter(|g| !self.attacker_custody.contains(*g))
            .filter_map(|g| match reader.current(g) {
                Current::Holder { node, record, .. }
                    if record.phase == Phase::Holding && self.honest.contains(&node) =>
                {
                    Some(node)
                }
                _ => None,
            })
            .collect();
        drop(reader);
        if holders.is_empty() {
            self.adopt_lost();
            return;
        }
        let y = self.rng.pick(&holders).clone();
        self.exclude(&y);
    }

    /// The operator excludes `y`: it revokes the lease of `y`'s registration
    /// and `y`'s write role (part (a)), each an operator request that may
    /// fail, and retries what it does not know applied. Once it knows both
    /// applied, it declares the exclusion complete after one TTL plus the
    /// drift margin (part (c); see [`Exclusion`]).
    fn exclude(&mut self, y: &ClusterNodeId) {
        let mut exclusion = self.exclusions.remove(y).unwrap_or_default();
        if exclusion.complete_at.is_some() {
            self.exclusions.insert(y.clone(), exclusion);
            return;
        }
        let none = BTreeSet::new();
        // The write role first: once it is gone, the node cannot register
        // or claim again under a new lease, even if the lease revoke fails
        // and is retried.
        if !self.exclusion_role() {
            exclusion.role_done = true;
        } else if !exclusion.role_done {
            let fault = self.operator_fault();
            let (applied, answered) =
                self.operator_request(Transition::Exclude, fault, &none, |w| {
                    w.plane.kv.set_write_role(y, false);
                    true
                });
            if applied {
                self.started_revocation(&mut exclusion, y);
                self.role_revoked.insert(y.clone());
            }
            exclusion.role_done = answered;
        }
        // Then the lease, only once the role revoke is known to have
        // applied (or is skipped).
        if exclusion.role_done && !exclusion.lease_done {
            let lease = self
                .reader()
                .node(y)
                .map(|r| r.value.lease)
                .or(self.node(y).lease);
            let fault = self.operator_fault();
            let (applied, answered) =
                self.operator_request(Transition::Exclude, fault, &none, |w| {
                    if let Some(lease) = lease {
                        w.plane.kv.end_lease(lease);
                    }
                    true
                });
            if applied {
                self.started_revocation(&mut exclusion, y);
                self.lease_revoked_only.insert(y.clone());
            }
            exclusion.lease_done = answered;
        }
        if exclusion.lease_done && exclusion.role_done {
            let wait = if self.exclusion_wait() {
                stretch(TTL_MS)
            } else {
                0
            };
            exclusion.complete_at = Some(self.now + wait);
        }
        if self.trace {
            eprintln!(
                "[{} t={}] operator excludes {y}: {exclusion:?}",
                self.step, self.now
            );
        }
        self.exclusions.insert(y.clone(), exclusion);
        self.after_operator(Transition::Exclude, None);
    }

    fn started_revocation(&self, exclusion: &mut Exclusion, y: &ClusterNodeId) {
        if exclusion.applied_at.is_none() {
            exclusion.applied_at = Some(self.now);
            exclusion.lease_at_revoke = self.node(y).lease;
        }
    }

    /// The operator restores an excluded node's write role; the node joins
    /// again with a new lease.
    fn readmit(&mut self, y: &ClusterNodeId) {
        let fault = self.operator_fault();
        let (_, answered) =
            self.operator_request(Transition::Readmit, fault, &BTreeSet::new(), |w| {
                w.plane.kv.set_write_role(y, true);
                true
            });
        if !answered {
            return;
        }
        self.role_revoked.remove(y);
        self.close_exclusion(y);
        self.exclusions.remove(y);
        self.after_operator(Transition::Readmit, None);
    }

    /// Records `y`'s revocation interval in the outcome, once.
    fn close_exclusion(&mut self, y: &ClusterNodeId) {
        let Some(exclusion) = self.exclusions.get_mut(y) else {
            return;
        };
        let Some(at) = exclusion.applied_at else {
            return;
        };
        if exclusion.closed {
            return;
        }
        exclusion.closed = true;
        let (detected, served) = (exclusion.detected, exclusion.last_served);
        self.outcome.p1c_intervals += 1;
        if detected.is_some() {
            self.outcome.p1c_detected += 1;
        } else if served.is_some() {
            self.outcome.p1c_by_deadline += 1;
        }
        if let Some(served) = served {
            self.outcome.p1c_served_after.push(served - at);
        }
    }

    /// Closes the revocation intervals whose bound has passed.
    fn close_ended_exclusions(&mut self) {
        let ended: Vec<ClusterNodeId> = self
            .exclusions
            .iter()
            .filter(|(_, e)| {
                !e.closed
                    && e.applied_at
                        .is_some_and(|at| self.now > at + stretch(TTL_MS))
            })
            .map(|(x, _)| x.clone())
            .collect();
        for x in ended {
            self.close_exclusion(&x);
        }
    }

    /// The operator tool cleans up one stored operator record
    /// (ADR 0047 decision 5), under its condition.
    fn cleanup(&mut self) {
        let records: Vec<(GraphId, Epoch)> = self
            .plane
            .kv
            .range("admin/operator/")
            .filter_map(|(key, _)| {
                let rest = key.strip_prefix("admin/operator/")?;
                let (g, e) = rest.rsplit_once('/')?;
                Some((gid(g), Epoch::new(e.parse().ok()?)))
            })
            .collect();
        if records.is_empty() {
            return;
        }
        let (g, e) = self.rng.pick(&records).clone();
        let unconditional = self.defect == Some(Defect::CleanupWithoutCondition);
        let Ok(txn) = ops::operator_cleanup(&self.plane, &g, e, unconditional) else {
            return;
        };
        let fault = self.operator_fault();
        let (applied, _) =
            self.operator_request(Transition::Cleanup, fault, &BTreeSet::new(), |w| {
                w.plane.kv.apply(&txn).is_ok()
            });
        if applied && self.trace {
            eprintln!(
                "[{} t={}] operator cleans up ({g}, {e})",
                self.step, self.now
            );
        }
        self.after_operator(Transition::Cleanup, None);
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
            let claim_ignored = matches!(
                self.defect,
                Some(Defect::Plane(mutation)) if mutation.ignores_claim()
            );
            if (reader.claim(&g).is_some() && !claim_ignored)
                || entry.value.state == GraphState::Deleting
            {
                continue;
            }
            let lost = entry.value.owner.clone();
            let in_cutover = reader.migration(&g).is_some_and(|shown| {
                shown.source == lost
                    && matches!(shown.record.value.state, MigrationState::Cutover { .. })
            });
            // A node whose exclusion is complete counts as lost: a holder
            // the operator stopped (ADR 0047 decision 6), or excluded
            // (section 9.1).
            let excluded = self.exclusion_complete(&lost);
            // ADR 0051 without its condition: the operator also adopts a
            // graph whose holder it merely cannot reach, mid-cutover.
            let mutation = match self.defect {
                Some(Defect::Plane(mutation)) => Some(mutation),
                _ => None,
            };
            let unreachable = mutation.is_some_and(Mutation::ignores_exclusion)
                && in_cutover
                && !self.node(&lost).reachable(self.now);
            if self.node(&lost).up && !excluded && !unreachable {
                continue;
            }
            let Current::Holder { node: h, .. } = current else {
                continue;
            };
            drop(reader);
            let candidates: Vec<ClusterNodeId> = self
                .honest
                .iter()
                .filter(|y| {
                    **y != lost
                        && self.node(y).up
                        && self.node(y).lease.is_some()
                        && !self.exclusions.contains_key(*y)
                        && !self.role_revoked.contains(*y)
                })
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
            let prepared = match ops::prepare_adoption(&self.plane, &x, excluded, &scope, |view| {
                rules::claim(view, request, Some(&previous))
            }) {
                Ok(prepared) => prepared,
                Err(error) => {
                    self.outcome.adoptions_refused += 1;
                    if error
                        == crate::ControlPlaneError::Conflict(crate::Conflict::MigrationInCutover)
                    {
                        self.outcome.adoptions_refused_in_cutover += 1;
                    }
                    continue;
                }
            };
            // The candidate may stop after the operator's record: a queued
            // interruption, or a crash (ADR 0047 decision 2's case).
            let queued = self.node(&x).faults.first() == Some(&FaultKind::Interrupted);
            if queued {
                self.node_mut(&x).faults.remove(0);
            }
            let interrupted = queued || self.rng.chance(10);
            let mut tags = BTreeSet::new();
            // Operator vs operator: a second instance of the tool read the
            // same state and assigns g to another candidate, before or
            // after this one. ADR 0047 decision 2: one of them fails.
            let rival = if self.operator_faults && !self.healing && self.rng.chance(10) {
                candidates.iter().find(|y| **y != x).cloned().and_then(|y| {
                    let lease = self.node(&y).lease?;
                    let request = ClaimRequest {
                        graph: g.clone(),
                        node: y.clone(),
                        lease,
                        expected_epoch: entry.value.epoch,
                    };
                    let previous = lost.clone();
                    ops::prepare_adoption(&self.plane, &y, excluded, &scope, |view| {
                        rules::claim(view, request, Some(&previous))
                    })
                    .ok()
                })
            } else {
                None
            };
            let rival_first = rival.is_some() && self.rng.chance(50);
            let mut rival_applied = false;
            if let Some(rival) = &rival {
                tags.insert(FaultKind::ConcurrentOperator);
                if rival_first {
                    rival_applied = self.plane.kv.apply(&rival.txns[0]).is_ok();
                    self.after_operator(Transition::OperatorRecord, None);
                }
            }
            // Operator vs node: a node acts between the tool's read and its
            // write.
            if self.operator_faults && !self.healing && self.rng.chance(10) {
                tags.insert(FaultKind::NodeInterleaved);
                let y = self.rng.pick(&self.honest).clone();
                self.honest_step(&y);
                self.check_event(Some((Transition::Claim, &y)));
            }
            let fault = self.operator_fault();
            let operator_txn = prepared.txns[0].clone();
            let (applied, answered) =
                self.operator_request(Transition::OperatorRecord, fault, &tags, |w| {
                    w.plane.kv.apply(&operator_txn).is_ok()
                });
            if let Some(rival) = rival.as_ref().filter(|_| !rival_first)
                && applied
            {
                rival_applied = self.plane.kv.apply(&rival.txns[0]).is_ok();
            }
            if applied && rival_applied {
                self.fail(format!(
                    "P4: two operator tool instances both wrote an operator record for {g} from one read"
                ));
            }
            self.after_operator(Transition::OperatorRecord, None);
            if !answered {
                // The tool does not know its record applied, so its candidate
                // is never told; a retry replaces the record (decision 2).
                self.outcome
                    .coverage
                    .record(Transition::Adopt, &tags, false);
                continue;
            }
            let candidate_txns = &prepared.txns[1..];
            let mut ok = true;
            if interrupted && !candidate_txns.is_empty() {
                tags.insert(FaultKind::Interrupted);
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
            } else if self.split_adoption && !candidate_txns.is_empty() {
                // As on etcd: the tool told the candidate after its record
                // applied, other steps ran meanwhile, and the candidate
                // reads again and writes its side alone
                // (`Adoption::CandidateOnly`).
                for _ in 0..self.rng.below(4) {
                    let y = self.rng.pick(&self.honest).clone();
                    self.honest_step(&y);
                    self.check_event(Some((Transition::Claim, &y)));
                }
                let node = self.node(&x);
                if node.up && node.lease == Some(lease) {
                    let request = ClaimRequest {
                        graph: g.clone(),
                        node: x.clone(),
                        lease,
                        expected_epoch: entry.value.epoch,
                    };
                    let scope = self.scope(Some(&g));
                    let previous = lost.clone();
                    // On etcd the tool writes an adoption record only after
                    // the exclusion; the model also adopts a holder that is
                    // merely down, whose record proves nothing.
                    match ops::prepare_with(
                        &self.plane,
                        &x,
                        ops::Adoption::CandidateOnly,
                        &scope,
                        |view| {
                            if excluded {
                                rules::claim(view, request, Some(&previous))
                            } else {
                                rules::claim(&Unproven(view), request, Some(&previous))
                            }
                        },
                    )
                    .0
                    {
                        Ok(prepared) => {
                            self.outcome.split_adoptions_prepared += 1;
                            for txn in &prepared.txns {
                                ok &= self.plane.kv.apply(txn).is_ok();
                            }
                        }
                        Err(_) => ok = false,
                    }
                } else {
                    ok = false;
                }
                if ok {
                    self.outcome.split_adoptions_applied += 1;
                }
            } else {
                for txn in candidate_txns {
                    ok &= self.plane.kv.apply(txn).is_ok();
                }
            }
            self.outcome.coverage.record(Transition::Adopt, &tags, ok);
            if ok && in_cutover {
                self.outcome.adoptions_over_cutover += 1;
            }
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
                // As for any claim's answer: the candidate serves only under
                // the lease it claimed with (it may have taken a new one
                // while the operator worked).
                let epoch = self
                    .reader()
                    .claim(&g)
                    .filter(|c| c.value.owner == x && c.value.lease == lease)
                    .map(|c| c.value.epoch)
                    .filter(|_| self.node(&x).lease == Some(lease));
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
            // Retired only once the tool knows it applied; otherwise it
            // retires again later (idempotent).
            if self.set_key_state(&node, &kid, KeyState::Retired, Transition::Rotate) {
                self.to_retire
                    .remove(usize::try_from(index).expect("small"));
            }
            self.after_operator(Transition::Rotate, None);
            return;
        }
        let y = self.rng.pick(&self.honest).clone();
        let fault = self.operator_fault();
        let mut old = None;
        let (_, answered) =
            self.operator_request(Transition::Rotate, fault, &BTreeSet::new(), |w| {
                old = w.plane.new_key(&y);
                true
            });
        // A new key whose answer was lost leaves the old key active: the
        // tool does not know to retire it, which is safe.
        if answered && let Some(old) = old {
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

    /// Writes a key state as an operator request. Returns whether the tool
    /// knows it applied.
    fn set_key_state(
        &mut self,
        node: &ClusterNodeId,
        kid: &Kid,
        state: KeyState,
        transition: Transition,
    ) -> bool {
        let txn = Txn {
            actor: Principal::Operator,
            cmps: Vec::new(),
            ops: vec![Op::Put {
                key: signing_key_key(node, kid),
                value: Value::Key(state),
                lease: None,
            }],
        };
        let fault = self.operator_fault();
        let (_, answered) = self.operator_request(transition, fault, &BTreeSet::new(), |w| {
            w.plane.kv.apply(&txn).expect("the operator writes admin/");
            true
        });
        answered
    }

    /// Revocation (ADR 0045 decision 3): anchors, then the revoked state.
    fn revoke(&mut self) {
        let y = self.rng.pick(&self.honest).clone();
        let Some(old) = self.plane.new_key(&y) else {
            return;
        };
        let anchors = self.defect != Some(Defect::RevokeWithoutAnchors);
        if !self.revoke_key(&y, &old.kid, anchors, None) {
            // The tool finishes the revocation at its next steps.
            self.pending_revocations.push((y, old.kid, anchors));
        }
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
    ) -> bool {
        let done = if anchors {
            let graphs = self.graphs();
            let faults: Vec<OpFault> = (0..=graphs.len()).map(|_| self.operator_fault()).collect();
            let (_, requests, done) =
                revoke_with_anchors_under(&mut self.plane, &graphs, node, kid, confirmed, &faults);
            for (fault, applied) in requests {
                let tags: BTreeSet<FaultKind> = fault.tag().into_iter().collect();
                self.outcome
                    .coverage
                    .record(Transition::Revoke, &tags, applied);
            }
            done
        } else {
            self.set_key_state(node, kid, KeyState::Revoked, Transition::Revoke)
        };
        self.after_operator(Transition::Revoke, None);
        done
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
            let done = self.revoke_key(&victim, &kid, true, None);
            self.leak_revoked = done;
            return done;
        };
        if self.resolve_unconfirmed {
            self.resolve_unconfirmed_graphs(&kid, &log);
            // The tool finishes each stop, then waits until every stopped
            // holder's exclusion is complete (section 9.1, part (c)).
            for x in self.stopped.clone() {
                if self
                    .exclusions
                    .get(&x)
                    .is_none_or(|e| e.complete_at.is_none())
                {
                    self.exclude(&x);
                }
            }
            if !self.stopped.iter().all(|x| self.exclusion_complete(x)) {
                return false;
            }
        }
        let mut anchors = log;
        anchors.extend(self.operator_confirmed.iter().cloned());
        // A stopped holder's graph is unheld unless it moved on before the
        // stop took effect: a handover the holder committed before its write
        // role was revoked gives the graph a successor whose record another
        // (unrevoked) key justifies. The revocation then leaves the current
        // record as it is, held by a node that was not stopped.
        for g in std::mem::take(&mut self.to_unhold) {
            let before = self.reader().current(&g);
            let after = Reader::new(&self.plane.kv, &self.plane.ring)
                .revoking(kid.clone(), Some(anchors.clone()))
                .current(&g);
            let kept = match (&before, &after) {
                (
                    Current::Holder {
                        node, mod_rev: m, ..
                    },
                    Current::Holder {
                        node: same,
                        mod_rev: n,
                        ..
                    },
                ) => node == same && m == n && !self.stopped.contains(node),
                _ => false,
            };
            if kept {
                self.outcome.unheld_moved_on += 1;
                continue;
            }
            let served = self.last_epoch.get(&g).copied().unwrap_or(Epoch::ZERO);
            self.unheld.insert(g, served);
        }
        if self.trace {
            eprintln!(
                "[{} t={}] operator revokes {victim}'s key; unheld {:?}",
                self.step, self.now, self.unheld
            );
        }
        let done = self.revoke_key(&victim, &kid, true, Some(&anchors));
        self.leak_revoked = done;
        done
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

    /// The operator stops `x` by excluding it (section 9.1): it revokes its
    /// lease and its write role, and the revocation waits for the
    /// exclusion to be complete.
    fn stop_holder(&mut self, x: &ClusterNodeId) {
        if self.trace {
            eprintln!("[{} t={}] operator stops {x}", self.step, self.now);
        }
        self.stopped.insert(x.clone());
        self.outcome.unconfirmed_stopped += 1;
        self.exclude(x);
    }

    // ----- ADR 0043 -------------------------------------------------------------------

    fn promotion_step(&mut self) {
        // Ownership revocation (the write role alone) or an exclusion
        // (lease and write role, section 9.1) of a random leader, rarely.
        if !self.healing && self.rng.chance(4) {
            let y = self.rng.pick(&self.honest).clone();
            if self.rng.chance(50) {
                self.plane.kv.set_write_role(&y, false);
                self.role_revoked.insert(y);
            } else if self.exclusions.is_empty() {
                self.exclude(&y);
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
        // Part (c): no new assignment of an excluded leader's graphs before
        // its exclusion is complete.
        if self.exclusion_open(&l) {
            self.outcome.promotions_refused_by_exclusion += 1;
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
        let fault = self.operator_fault();
        let (applied, ok) =
            self.operator_request(Transition::OperatorRecord, fault, &BTreeSet::new(), |w| {
                w.plane.kv.apply(&operator).is_ok()
            });
        if !ok {
            self.after_operator(Transition::OperatorRecord, None);
            if fault.delivered()
                && !applied
                && alive_now != r_obs
                && self.last_alive_ok.get(&l).is_none_or(|t| *t <= self.now)
            {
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
                record_digest: super::values::Digest::from_u64(self.rng.below(3)),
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
                    replica_set: None,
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
        self.close_ended_exclusions();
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

    /// P1 for `g`, as three properties (gate document, section 6):
    ///
    /// - **P1a, service exclusivity:** at most one honest node serves `g`,
    ///   and no node acknowledges a write once another node served `g` at
    ///   the same or a higher epoch (checked at each acknowledgement).
    /// - **P1b, claim validity:** the serving node is the current record's
    ///   node, holding the claim at the catalog epoch, except inside its
    ///   revocation interval (P1c), where its claim is gone, and for the
    ///   victim of a leaked key before revocation (ADR 0047 decision 7).
    /// - **P1c, the revocation interval:** from the first revocation of an
    ///   exclusion that applied, for one TTL plus the drift margin. An
    ///   excluded node serves only inside it, and never under an
    ///   authorization renewed after the revocation.
    ///
    /// Returns the node serving inside its revocation interval, if any.
    fn check_p1_inner(&mut self, g: &GraphId) -> Option<ClusterNodeId> {
        let gone = matches!(self.reader().current(g), Current::Absent)
            || matches!(self.reader().current(g), Current::Holder { record, .. }
                if record.phase == Phase::Tombstone);
        if gone {
            // A graph created again starts a new history.
            self.served_max.remove(g);
        }
        // Reads count: a source frozen in a cutover still serves them.
        let serving: Vec<(ClusterNodeId, Epoch)> = self
            .honest
            .iter()
            .filter_map(|x| self.serving_reads(x, g).map(|e| (x.clone(), e)))
            .collect();
        if serving.is_empty() {
            return None;
        }
        self.outcome.p1a_checks += 1;
        if serving.len() > 1 {
            self.fail(format!("P1a: {g} served by {serving:?}"));
            return None;
        }
        let (x, epoch) = serving.first().cloned()?;
        let reads_only = self.serving(&x, g).is_none();
        if reads_only {
            self.outcome.p1a_frozen_reads += 1;
            // No read of an older epoch once another node served a later one.
            if self.honest_custody(g)
                && let Some((later, y)) = self.served_max.get(g).cloned()
                && y != x
                && later >= epoch
            {
                self.fail(format!(
                    "P1a: {x} serves reads of {g} at {epoch} after {y} served it at {later}"
                ));
                return None;
            }
        }
        if self.honest_custody(g) {
            let higher = self
                .served_max
                .get(g)
                .is_none_or(|(e, y)| epoch > *e || (epoch == *e && *y == x));
            if higher {
                self.served_max.insert(g.clone(), (epoch, x.clone()));
            }
        }
        // P1c.
        let lease = self.node(&x).lease;
        let now = self.now;
        if let Some(exclusion) = self.exclusions.get_mut(&x)
            && let Some(at) = exclusion.applied_at
        {
            exclusion.last_served = Some(now);
            let renewed = lease != exclusion.lease_at_revoke;
            if now > at + stretch(TTL_MS) {
                self.fail(format!(
                    "P1c: {x} serves {g} at {now}, after its revocation interval [{at}, {}]",
                    at + stretch(TTL_MS)
                ));
                return None;
            }
            if renewed {
                self.fail(format!(
                    "P1c: {x} serves {g} under an authorization renewed after its exclusion at {at}"
                ));
                return None;
            }
        }
        // P1b. The victim of a leaked key serves until revocation (residual).
        if self.stolen_graphs.contains(g) && !self.leak_revoked {
            self.outcome.p1b_leak_residual += 1;
            return None;
        }
        let reader = self.reader();
        let current_ok = matches!(reader.current(g), Current::Holder { node, record, .. }
            if node == x && record.phase == Phase::Holding && record.epoch == epoch);
        let claim_ok = reader
            .claim(g)
            .is_some_and(|c| c.value.owner == x && c.value.epoch == epoch);
        let no_claim = reader.claim(g).is_none();
        drop(reader);
        let in_interval = self
            .exclusions
            .get(&x)
            .and_then(|e| e.applied_at)
            .is_some_and(|at| now <= at + stretch(TTL_MS));
        if current_ok && !claim_ok && in_interval && no_claim {
            self.outcome.claim_gap_after_operator_lease_revoke += 1;
            return Some(x);
        }
        // A frozen source may have committed without learning it: its
        // record is handed, but no other node served since (checked above).
        if reads_only && claim_ok {
            return None;
        }
        if !(current_ok && claim_ok) {
            if self.class == Class::KeyCompromise && self.leaked.is_some() {
                self.outcome.stolen = true;
            }
            self.fail(format!(
                "P1b: {x} serves {g} at {epoch} but is not the current holder with the claim"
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
            replica_set: None,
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

    fn close_all_exclusions(&mut self) {
        let all: Vec<ClusterNodeId> = self.exclusions.keys().cloned().collect();
        for x in all {
            self.close_exclusion(&x);
        }
    }

    /// Closes the claim-gap windows still open at the end of the run, and
    /// the revocation intervals.
    fn close_gap_windows(&mut self) {
        self.close_all_exclusions();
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
        // Write roles revoked alone are restored. An excluded node is
        // readmitted only once its exclusion is complete, below: its old
        // authorization may still run.
        for x in self.role_revoked.clone() {
            if !self.exclusions.contains_key(&x) {
                self.plane.kv.set_write_role(&x, true);
                self.role_revoked.remove(&x);
            }
        }
        self.operator_partitioned_until = 0;
        for x in self.exclusions.keys().cloned().collect::<Vec<_>>() {
            self.exclude(&x);
        }
        for step in 0..HEAL_STEPS {
            self.step = STEPS + step;
            self.advance(500);
            self.check_event(None);
            let complete: Vec<ClusterNodeId> = self
                .exclusions
                .keys()
                .filter(|x| self.exclusion_complete(x))
                // A holder stopped for an unconfirmable receipt comes back
                // only once its graphs are adopted (ADR 0047 decision 6).
                .filter(|x| !self.stopped.contains(*x) || self.unheld.is_empty())
                .cloned()
                .collect();
            for x in complete {
                self.readmit(&x);
            }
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
    world.split_adoption = SPLIT.with(std::cell::Cell::get);
    world.run()
}

/// [`run`] with the store's events recorded, for the replay against etcd
/// (`etcd::layout2::replay`).
pub(crate) fn run_recorded(class: Class, seed: u64) -> (Outcome, Vec<super::kv::recording::Event>) {
    super::kv::recording::start_with_next_store();
    let mut world = World::new(class, seed, None, LeakResponse::None);
    world.interleave_claims = INTERLEAVE.with(std::cell::Cell::get);
    world.resolve_unconfirmed = RESOLVE.with(std::cell::Cell::get);
    world.split_adoption = SPLIT.with(std::cell::Cell::get);
    let outcome = world.run();
    (outcome, super::kv::recording::take())
}

/// The scripted runs of ADR 0051 (a holder lost during its cutover, in
/// each case of `exclusion::after_cutover`) with the store's events
/// recorded, for the replay against etcd: each case's name, its violation
/// if any, and its events.
#[cfg(test)]
pub(crate) fn cutover_runs_recorded(
    seed: u64,
) -> Vec<(String, Option<String>, Vec<super::kv::recording::Event>)> {
    use exclusion::AfterCutover;
    [
        AfterCutover::Excluded { partitioned: false },
        AfterCutover::Excluded { partitioned: true },
        AfterCutover::CommitFirst,
        AfterCutover::CommitAnswerLost,
        AfterCutover::Partitioned,
        AfterCutover::Down,
    ]
    .into_iter()
    .map(|after| {
        super::kv::recording::start_with_next_store();
        let run = exclusion::after_cutover(None, after, seed);
        (
            format!("{after:?}"),
            run.violation,
            super::kv::recording::take(),
        )
    })
    .collect()
}

thread_local! {
    /// Interleaving runs for mutation 4 (see `World::interleave_claims`).
    static INTERLEAVE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether the revocation resolves the graphs the key's owner cannot
    /// confirm first (ADR 0047 decision 6; false: the rule before the fix).
    static RESOLVE: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
    /// Adoptions split as on etcd (see `World::split_adoption`).
    static SPLIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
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
    pub(crate) split_adoptions_prepared: u64,
    pub(crate) split_adoptions_applied: u64,
    pub(crate) after_role_revoke: u64,
    pub(crate) after_lease_revoke_only: u64,
    pub(crate) claim_gap_after_operator_lease_revoke: u64,
    /// Every claim-gap window: steps and milliseconds.
    pub(crate) claim_gap_windows: Vec<(u64, u64)>,
    pub(crate) unconfirmed_confirmed: u64,
    pub(crate) unconfirmed_stopped: u64,
    pub(crate) unheld_adopted: u64,
    pub(crate) unheld_moved_on: u64,
    pub(crate) p1a_checks: u64,
    pub(crate) p1a_acks: u64,
    pub(crate) p1a_frozen_reads: u64,
    pub(crate) p1b_leak_residual: u64,
    pub(crate) p1c_intervals: u64,
    pub(crate) p1c_detected: u64,
    pub(crate) p1c_by_deadline: u64,
    pub(crate) p1c_served_after: Vec<u64>,
    pub(crate) promotions_refused_by_exclusion: u64,
    pub(crate) adoptions_refused: u64,
    pub(crate) adoptions_refused_in_cutover: u64,
    pub(crate) adoptions_over_cutover: u64,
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
        out.split_adoptions_prepared += outcome.split_adoptions_prepared;
        out.split_adoptions_applied += outcome.split_adoptions_applied;
        out.while_alive += outcome.promotions_while_alive;
        out.after_role_revoke += outcome.promotions_after_role_revoke;
        out.after_lease_revoke_only += outcome.promotions_after_lease_revoke_only;
        out.claim_gap_after_operator_lease_revoke += outcome.claim_gap_after_operator_lease_revoke;
        out.claim_gap_windows
            .extend_from_slice(&outcome.claim_gap_windows);
        out.unconfirmed_confirmed += outcome.unconfirmed_confirmed;
        out.unconfirmed_stopped += outcome.unconfirmed_stopped;
        out.unheld_adopted += outcome.unheld_adopted;
        out.unheld_moved_on += outcome.unheld_moved_on;
        out.p1a_checks += outcome.p1a_checks;
        out.p1a_acks += outcome.p1a_acks;
        out.p1a_frozen_reads += outcome.p1a_frozen_reads;
        out.p1b_leak_residual += outcome.p1b_leak_residual;
        out.p1c_intervals += outcome.p1c_intervals;
        out.p1c_detected += outcome.p1c_detected;
        out.p1c_by_deadline += outcome.p1c_by_deadline;
        out.p1c_served_after
            .extend_from_slice(&outcome.p1c_served_after);
        out.promotions_refused_by_exclusion += outcome.promotions_refused_by_exclusion;
        out.adoptions_refused += outcome.adoptions_refused;
        out.adoptions_refused_in_cutover += outcome.adoptions_refused_in_cutover;
        out.adoptions_over_cutover += outcome.adoptions_over_cutover;
        out.coverage.merge(&outcome.coverage);
        if let Some(violation) = outcome.violation {
            out.violations.push((seed, violation));
        }
    }
    out
}

/// The property a violation message names (P1a, P1b, P1c, P2 to P5, or
/// the leaked-key check).
fn property_of(violation: &str) -> &'static str {
    const NAMES: [&str; 9] = [
        "P1a:",
        "P1b:",
        "P1c:",
        "P1/P2:",
        "P2:",
        "P3:",
        "P4:",
        "P5:",
        "leaked key:",
    ];
    NAMES
        .iter()
        .filter_map(|name| violation.find(name).map(|at| (at, *name)))
        .min()
        .map_or("other", |(_, name)| name.trim_end_matches(':'))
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
    let _ = write!(
        line,
        "\tP1a checks {} acks {} frozen-reads {}\tP1b interval {} leak-residual {}",
        sweep.p1a_checks,
        sweep.p1a_acks,
        sweep.p1a_frozen_reads,
        sweep.claim_gap_after_operator_lease_revoke,
        sweep.p1b_leak_residual
    );
    if sweep.p1c_intervals > 0 {
        let served = &sweep.p1c_served_after;
        let max = served.iter().max().copied().unwrap_or(0);
        let _ = write!(
            line,
            "\tP1c intervals {} detected {} by-deadline {} served-after {} max {max}ms bound {}ms",
            sweep.p1c_intervals,
            sweep.p1c_detected,
            sweep.p1c_by_deadline,
            served.len(),
            stretch(TTL_MS)
        );
    }
    if !sweep.violations.is_empty() {
        let mut by: BTreeMap<&str, u64> = BTreeMap::new();
        for (_, violation) in &sweep.violations {
            *by.entry(property_of(violation)).or_default() += 1;
        }
        let _ = write!(line, "\tby-property {by:?}");
    }
    if sweep.unconfirmed_confirmed + sweep.unconfirmed_stopped > 0 {
        let _ = write!(
            line,
            "\tunconfirmed: confirmed {} stopped {}\tunheld adopted {} moved-on {}",
            sweep.unconfirmed_confirmed,
            sweep.unconfirmed_stopped,
            sweep.unheld_adopted,
            sweep.unheld_moved_on
        );
    }
    if sweep.adoptions_refused + sweep.adoptions_over_cutover > 0 {
        let _ = write!(
            line,
            "\tadoptions-refused {} in-cutover {}\tadoptions-over-cutover {}",
            sweep.adoptions_refused,
            sweep.adoptions_refused_in_cutover,
            sweep.adoptions_over_cutover
        );
    }
    if sweep.split_adoptions_prepared > 0 {
        let _ = write!(
            line,
            "\tsplit-adoptions {}/{}",
            sweep.split_adoptions_applied, sweep.split_adoptions_prepared
        );
    }
    if sweep.promotion_attempts > 0 {
        let _ = write!(
            line,
            "\tpromotions {}/{}\trefused-by-lost-alive {}\twhile-alive {}\tafter-role-revoke {}\tafter-lease-revoke-only {}\trefused-by-exclusion {}",
            sweep.promotions,
            sweep.promotion_attempts,
            sweep.refused_by_lost_alive,
            sweep.while_alive,
            sweep.after_role_revoke,
            sweep.after_lease_revoke_only,
            sweep.promotions_refused_by_exclusion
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
    ///
    /// `KNOTREL_GATE_DEFECT` runs a report-only sweep with one defect:
    /// `exclusion-lease-only`, `exclusion-no-role`, `exclusion-no-detection`,
    /// `exclusion-no-wait`, `cleanup-unconditional` or
    /// `alive-resume-without-read`.
    fn env_defect() -> Option<Defect> {
        if std::env::var("KNOTREL_GATE_OLD_EPOCH").as_deref() == Ok("1") {
            return Some(Defect::Plane(Mutation::AssignmentAtLogicalEpoch));
        }
        match std::env::var("KNOTREL_GATE_DEFECT").as_deref() {
            Ok("exclusion-lease-only") => Some(Defect::ExclusionLeaseOnly),
            Ok("exclusion-no-role") => Some(Defect::ExclusionWithoutRoleRevoke),
            Ok("exclusion-no-detection") => Some(Defect::ExclusionWithoutDetection),
            Ok("exclusion-no-wait") => Some(Defect::ExclusionWithoutWait),
            Ok("cleanup-unconditional") => Some(Defect::CleanupWithoutCondition),
            Ok("alive-resume-without-read") => Some(Defect::AliveResumeWithoutRead),
            Ok("cutover-without-exclusion") => {
                Some(Defect::Plane(Mutation::CutoverWithoutExclusion))
            }
            Ok("adoption-without-compares") => {
                Some(Defect::Plane(Mutation::AdoptionWithoutCompares))
            }
            Ok("cutover-without-exclusion-or-compares") => {
                Some(Defect::Plane(Mutation::CutoverWithoutExclusionOrCompares))
            }
            Ok("adoption-without-claim") => Some(Defect::Plane(Mutation::AdoptionWithoutClaim)),
            Ok("adoption-without-claim-with-exclusion") => {
                Some(Defect::Plane(Mutation::AdoptionWithoutClaimWithExclusion))
            }
            Ok("adoption-without-claim-with-compares") => {
                Some(Defect::Plane(Mutation::AdoptionWithoutClaimWithCompares))
            }
            _ => None,
        }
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
        let split = std::env::var("KNOTREL_GATE_SPLIT_ADOPTION").as_deref() == Ok("1");
        INTERLEAVE.with(|on| on.set(interleave));
        SPLIT.with(|on| on.set(split));
        RESOLVE.with(|on| on.set(env_resolve()));
        let range = seeds(10_000);
        let result = sweep(class, range.clone(), env_defect(), env_leak());
        let label = format!(
            "{class:?}{}{}",
            if interleave { " interleaved" } else { "" },
            if split { " split adoption" } else { "" }
        );
        report(&label, &result, range.start);
        INTERLEAVE.with(|on| on.set(false));
        SPLIT.with(|on| on.set(false));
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
        world.split_adoption = std::env::var("KNOTREL_GATE_SPLIT_ADOPTION").as_deref() == Ok("1");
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
    const DEFECTS: [(Class, Defect); 12] = [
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
        (Class::Adoption, Defect::ExclusionLeaseOnly),
        (Class::Adoption, Defect::ExclusionWithoutWait),
        (Class::Adoption, Defect::ExclusionWithoutRoleRevoke),
        (Class::Adoption, Defect::CleanupWithoutCondition),
    ];

    #[test]
    fn every_defect_is_caught() {
        for (class, defect) in DEFECTS {
            // The liveness-resume defect needs a promotion while the leader's
            // late liveness write is in flight: rarer once operator writes
            // fail and excluded leaders wait (first caught at seed 833).
            let default = if defect == Defect::AliveResumeWithoutRead {
                1_000
            } else {
                400
            };
            caught(
                class,
                defect,
                env_u64("KNOTREL_GATE_MUTATION_SEEDS", default),
            );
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
        ops::prepare(plane, writer, super::combined(adopt), &scope, rule)
            .map(|prepared| prepared.txns)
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
            replica_set: None,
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
            replica_set: None,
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
            replica_set: None,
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
            // The largest of every transaction of the scenario, the
            // registrations included.
            let mut largest = 0;
            // Lifted so the setup runs at every size; the sizes are measured.
            plane.kv.max_txn_ops = usize::MAX;
            let ids: Vec<ClusterNodeId> = (0..n).map(|i| id(&format!("n{i:03}"))).collect();
            let mut leases = Vec::new();
            for x in &ids {
                plane.provision(x);
            }
            for x in &ids {
                let (lease, registration) = register_sized(&mut plane, x, &ids);
                largest = largest.max(registration);
                leases.push(lease);
            }
            let (s_, d) = (&ids[0], &ids[1]);
            let g = gid("g");
            let txns = prepared_in(&plane, s_, &g, &ids, |view| {
                rules::create_graph(view, graph_for(&plane, s_, &g))
            })
            .expect("creates");
            largest = largest.max(size(&txns));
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
            largest = largest.max(size(&txns));
            submit_all(&mut plane, &txns);
            let (graph, owner) = (g.clone(), s_.clone());
            let txns = prepared_in(&plane, s_, &g, &ids, |view| {
                rules::activate_graph(view, &graph, &owner, Epoch::new(1))
            })
            .expect("activates");
            largest = largest.max(size(&txns));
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
            largest = largest.max(size(&txns));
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
                largest = largest.max(size(&txns));
                submit_all(&mut plane, &txns);
            }
            let (graph, owner) = (g.clone(), s_.clone());
            let txns = prepared_in(&plane, s_, &g, &ids, |view| {
                rules::release(view, &graph, &owner, Epoch::new(1))
            })
            .expect("releases");
            largest = largest.max(size(&txns));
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
            largest = largest
                .max(size(&create))
                .max(size(&take_over))
                .max(size(std::slice::from_ref(&operator)));
            rows.push((
                n,
                size(&create),
                size(&take_over),
                size(std::slice::from_ref(&operator)),
            ));
            // No transaction of the scenario is larger than the three
            // measured kinds (creation from four nodes up).
            let measured = size(&create)
                .max(size(&take_over))
                .max(size(std::slice::from_ref(&operator)));
            assert_eq!(largest, measured, "{n} nodes");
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
        register_sized(plane, x, ids).0
    }

    /// Registers `x`; returns its lease and the size of its registration.
    fn register_sized(
        plane: &mut Plane,
        x: &ClusterNodeId,
        ids: &[ClusterNodeId],
    ) -> (LeaseId, usize) {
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
        (lease, size(&txns))
    }

    /// The preventive check of the gate document, section 10: with etcd's
    /// limit set to `limit`, the largest cluster [`ops::max_nodes_for`]
    /// allows creates a graph, and one more node does not.
    #[test]
    fn the_node_limit_matches_the_largest_transaction() {
        for limit in [64_usize, 128, 200, 512] {
            let n = ops::max_nodes_for(limit);
            for nodes in [n, n + 1] {
                let mut plane = Plane::new(7);
                plane.kv.max_txn_ops = usize::MAX;
                let ids: Vec<ClusterNodeId> = (0..nodes).map(|i| id(&format!("n{i:03}"))).collect();
                for x in &ids {
                    plane.provision(x);
                }
                for x in &ids {
                    register_in(&mut plane, x, &ids);
                }
                plane.kv.max_txn_ops = limit;
                let g = gid("g");
                let create = prepared_in(&plane, &ids[0], &g, &ids, |view| {
                    rules::create_graph(view, graph_for(&plane, &ids[0], &g))
                })
                .expect("prepares");
                let fits = create.iter().all(|txn| plane.kv.check(txn).is_ok());
                assert_eq!(fits, nodes == n, "limit {limit}, {nodes} nodes");
            }
        }
        assert_eq!(ops::max_nodes_for(128), 41);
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
        ops::prepare(plane, writer, ops::Adoption::No, &scope, rule).map(|prepared| prepared.txns)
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
            replica_set: None,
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

        /// ADR 0047 decision 5: the cleanup refuses to delete the operator
        /// record that justifies the current holder; deleting it anyway (the
        /// defect the gate's sweeps must catch) takes the holder's
        /// justification away.
        #[test]
        fn cleanup_keeps_the_record_the_holder_depends_on() {
            let (mut plane, leases) = setup();
            let (a, b, c, g) = (id("a"), id("b"), id("c"), gid("g"));
            create(&mut plane, &a, leases[&a], &g);
            plane.kv.end_lease(leases[&a]);
            let e = plane.reader().entry(&g).expect("entry").value.epoch;
            // An adoption naming c never completes; the retry names b.
            let abandoned =
                ops::operator_write(&plane, OperatorKind::Adoption, &g, e, &c).expect("assignable");
            plane.kv.apply(&abandoned).expect("applies");
            adopt_now(&mut plane, &leases, &b, &a, &g);
            let holder = |plane: &Plane| match plane.reader().current(&g) {
                Current::Holder { node, .. } => Some(node),
                _ => None,
            };
            assert_eq!(holder(&plane), Some(b.clone()));
            assert!(ops::operator_cleanup(&plane, &g, e, false).is_err());
            let txn = ops::operator_cleanup(&plane, &g, e, true).expect("unconditional");
            plane.kv.apply(&txn).expect("applies");
            assert_ne!(holder(&plane), Some(b), "b lost its justification");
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

/// The combined exclusion of the gate document, section 9.1: the operator
/// revokes a serving node's write role and lease (a), the node stops when
/// it detects the revocation (b), and another node gets its graph only once
/// the exclusion is complete (c). No write of the old owner is acknowledged
/// after the new owner serves (P1a).
#[cfg(test)]
mod exclusion {
    use super::*;

    /// The outcome of one scripted exclusion.
    struct Scripted {
        violation: Option<String>,
        /// How long the excluded node served after the revocation (ms).
        served_after: Option<u64>,
        /// Whether another node holds the graph at the end.
        reassigned: bool,
    }

    /// Node a serves g1. The operator excludes a, partitioned from etcd or
    /// not, and the adoption runs at every step from then on, for three
    /// TTLs. a acknowledges a write at each step while it serves.
    fn excluded_holder(defect: Option<Defect>, partitioned: bool) -> Scripted {
        excluded_holder_seed(defect, partitioned, 11)
    }

    fn excluded_holder_seed(defect: Option<Defect>, partitioned: bool, seed: u64) -> Scripted {
        let mut w = World::new(Class::Adoption, seed, defect, LeakResponse::None);
        w.operator_faults = false;
        w.setup();
        let (a, g) = (id("a"), gid("g1"));
        for _ in 0..20 {
            if w.serving(&a, &g).is_some() {
                break;
            }
            w.advance(200);
            w.healing = true;
            w.honest_step(&a);
            w.healing = false;
        }
        assert!(
            w.serving(&a, &g).is_some(),
            "a serves g1 before the exclusion"
        );
        if partitioned {
            w.node_mut(&a).partitioned_until = w.now + 3 * TTL_MS;
        }
        w.exclude(&a);
        let at = w.exclusions[&a].applied_at.expect("applied");
        let mut served_after = None;
        for _ in 0..(3 * TTL_MS / 500) {
            w.advance(500);
            w.check_event(None);
            if w.serving(&a, &g).is_some() {
                served_after = Some(w.now - at);
                // A write while a serves.
                let write = w.next_write;
                w.next_write += 1;
                let epoch = w.serving(&a, &g).expect("serving");
                if let Some((later, y)) = w.served_max.get(&g).cloned()
                    && y != a
                    && later >= epoch
                {
                    w.fail(format!(
                        "P1a: a acknowledged write {write} for g1 at {epoch} after {y} served it at {later}"
                    ));
                }
                w.node_mut(&a)
                    .data
                    .entry(g.clone())
                    .or_default()
                    .push(write);
                w.acked.entry(g.clone()).or_default().push(write);
            }
            for x in w.honest.clone() {
                w.honest_step(&x);
                w.check_event(Some((Transition::Claim, &x)));
            }
            w.adopt_lost();
            if w.outcome.violation.is_some() {
                break;
            }
        }
        let reassigned =
            matches!(w.reader().current(&g), Current::Holder { node, .. } if node != a);
        Scripted {
            violation: w.outcome.violation,
            served_after,
            reassigned,
        }
    }

    #[test]
    fn the_combined_exclusion_lets_no_old_owner_acknowledge_after_the_new_owner() {
        for partitioned in [false, true] {
            let run = excluded_holder(None, partitioned);
            assert_eq!(run.violation, None, "partitioned: {partitioned}");
            assert!(
                run.reassigned,
                "g1 is adopted once the exclusion is complete"
            );
        }
        // Reachable, a detects the revocation at its next step and stops.
        let reachable = excluded_holder(None, false);
        assert!(reachable.served_after.is_none_or(|ms| ms <= 500));
        // Partitioned, it cannot detect it, and serves until its deadline,
        // within the bound.
        let partitioned = excluded_holder(None, true);
        assert!(
            partitioned
                .served_after
                .is_some_and(|ms| ms <= stretch(TTL_MS))
        );
    }

    #[test]
    fn without_the_combination_the_old_owner_acknowledges_after_the_new_owner() {
        let run = excluded_holder(Some(Defect::ExclusionLeaseOnly), true);
        let violation = run.violation.expect("caught");
        assert!(violation.contains("P1a:"), "{violation}");
    }

    /// Each part alone: without the wait (c), a partitioned node still
    /// serves when the adopter starts (P1a). Without the role revoke (a), a
    /// reachable node takes a new lease and claims its graph again (P1c).
    /// Without detection (b) nothing breaks, but a reachable node serves
    /// until its deadline instead of stopping at once.
    #[test]
    fn each_part_of_the_exclusion() {
        let no_wait = excluded_holder(Some(Defect::ExclusionWithoutWait), true);
        assert!(no_wait.violation.expect("caught").contains("P1a:"));
        // The node comes back only if it claims before the adoption; the
        // first seeds where it does.
        let no_role: Vec<u64> = (0..40)
            .filter(|seed| {
                excluded_holder_seed(Some(Defect::ExclusionWithoutRoleRevoke), false, *seed)
                    .violation
                    .is_some_and(|v| v.contains("P1c:"))
            })
            .collect();
        assert!(!no_role.is_empty(), "the node never came back");
        for seed in &no_role {
            assert_eq!(excluded_holder_seed(None, false, *seed).violation, None);
        }
        let no_detection = excluded_holder(Some(Defect::ExclusionWithoutDetection), false);
        assert_eq!(no_detection.violation, None);
        assert!(no_detection.served_after.is_some_and(|ms| ms > 500));
    }

    // ----- ADR 0051: a holder excluded during its cutover --------------------

    /// What happens to g1 after its holder a entered the cutover of a move
    /// to b.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) enum AfterCutover {
        /// The operator excludes a, partitioned from etcd or not.
        Excluded { partitioned: bool },
        /// a commits, then the operator excludes it.
        CommitFirst,
        /// a's commit applies but its answer is lost; nobody is excluded.
        CommitAnswerLost,
        /// a is partitioned and never excluded.
        Partitioned,
        /// a is down and never excluded.
        Down,
    }

    pub(super) struct CutoverRun {
        pub(super) violation: Option<String>,
        /// The holder of g1 at the end.
        holder: Option<ClusterNodeId>,
        /// When another node first held g1, and when a's exclusion was
        /// complete (model ms).
        reassigned_at: Option<u64>,
        complete_at: Option<u64>,
        refused_in_cutover: u64,
        over_cutover: u64,
        /// Whether a's commit, tried after the adoption, applied.
        late_commit_applied: bool,
        /// Whether a still served reads right after a commit whose answer
        /// it lost.
        reads_after_lost_commit: bool,
    }

    /// a serves g1 and moves it to b until the cutover; then `after`, with
    /// every honest node stepping and the adoption tried at every step for
    /// three TTLs.
    pub(super) fn after_cutover(
        defect: Option<Defect>,
        after: AfterCutover,
        seed: u64,
    ) -> CutoverRun {
        after_cutover_with(defect, after, seed, false)
    }

    /// a serves g1 and moves it to b until the cutover; returns the world
    /// and a's lease.
    fn into_cutover(defect: Option<Defect>, seed: u64, slow: bool) -> (World, LeaseId) {
        let mut w = World::new(Class::Adoption, seed, defect, LeakResponse::None);
        w.operator_faults = false;
        if slow {
            w.node_mut(&id("a")).drift_ppm = -3 * RHO_PPM as i64;
        }
        w.setup();
        w.trace = std::env::var("KNOTREL_TRACE_CUTOVER").is_ok();
        let (a, b, g) = (id("a"), id("b"), gid("g1"));
        for _ in 0..20 {
            if w.serving(&a, &g).is_some() {
                break;
            }
            w.advance(200);
            w.healing = true;
            w.honest_step(&a);
            w.healing = false;
        }
        assert!(w.serving(&a, &g).is_some(), "a serves g1");
        let lease = |w: &World, x: &ClusterNodeId| w.node(x).lease.expect("a lease");
        w.healing = true;
        let la = lease(&w, &a);
        w.act(&a, &g, Action::Begin(b.clone()), la);
        w.check_event(Some((Transition::Begin, &a)));
        let lb = lease(&w, &b);
        w.act(&b, &g, Action::Copy, lb);
        w.act(&a, &g, Action::Cutover, la);
        w.check_event(Some((Transition::Cutover, &a)));
        w.healing = false;
        let state = |w: &World| {
            w.reader()
                .migration(&g)
                .map(|shown| shown.record.value.state)
        };
        assert!(
            matches!(state(&w), Some(MigrationState::Cutover { .. })),
            "a's move is in cutover: {:?}",
            state(&w)
        );
        (w, la)
    }

    /// [`after_cutover`]; with `slow`, a's clock runs three times slower
    /// than the bound ρ allows (outside the gate's assumption).
    fn after_cutover_with(
        defect: Option<Defect>,
        after: AfterCutover,
        seed: u64,
        slow: bool,
    ) -> CutoverRun {
        let (mut w, la) = into_cutover(defect, seed, slow);
        let (a, b, g) = (id("a"), id("b"), gid("g1"));
        let state = |w: &World| {
            w.reader()
                .migration(&g)
                .map(|shown| shown.record.value.state)
        };
        let mut reads_after_lost_commit = false;
        match after {
            AfterCutover::Excluded { partitioned } => {
                if partitioned {
                    w.node_mut(&a).partitioned_until = w.now + 3 * TTL_MS;
                }
                w.exclude(&a);
            }
            AfterCutover::CommitFirst => {
                w.healing = true;
                w.act(&a, &g, Action::Commit, la);
                w.check_event(Some((Transition::Commit, &a)));
                w.healing = false;
                assert!(matches!(state(&w), Some(MigrationState::Committed { .. })));
                w.exclude(&a);
            }
            AfterCutover::CommitAnswerLost => {
                w.healing = true;
                w.node_mut(&a).faults.push(FaultKind::LostAnswer);
                w.act(&a, &g, Action::Commit, la);
                w.check_event(Some((Transition::Commit, &a)));
                w.healing = false;
                assert!(matches!(state(&w), Some(MigrationState::Committed { .. })));
                reads_after_lost_commit = w.serving_reads(&a, &g).is_some();
            }
            AfterCutover::Partitioned => w.node_mut(&a).partitioned_until = w.now + 3 * TTL_MS,
            AfterCutover::Down => {
                let node = w.node_mut(&a);
                node.up = false;
                node.beliefs.clear();
                node.lease = None;
                node.deadline = 0;
            }
        }
        let holder = |w: &World| match w.reader().current(&g) {
            Current::Holder { node, .. } => Some(node),
            _ => None,
        };
        let mut reassigned_at = None;
        // Requests are delivered at once (no delays), as in the healing phase.
        w.healing = true;
        for _ in 0..(3 * TTL_MS / 500) {
            w.advance(500);
            w.check_event(None);
            for x in w.honest.clone() {
                if after == AfterCutover::Down && x == a {
                    continue;
                }
                w.honest_step(&x);
                w.check_event(Some((Transition::Claim, &x)));
            }
            w.adopt_lost();
            if reassigned_at.is_none() && holder(&w).is_some_and(|h| h != a) {
                reassigned_at = Some(w.now);
            }
            if w.outcome.violation.is_some() {
                break;
            }
        }
        // a tries its commit once more, as if a request sent before its
        // exclusion arrived now.
        if std::env::var("KNOTREL_TRACE_CUTOVER").is_ok() {
            eprintln!(
                "end: {:?} migration {:?} b {:?}",
                w.reader().current(&g),
                state(&w),
                w.node(&b).beliefs.get(&g)
            );
        }
        let mut late_commit_applied = false;
        if matches!(after, AfterCutover::Excluded { .. }) && w.outcome.violation.is_none() {
            let before = w.plane.kv.revision();
            w.act(&a, &g, Action::Commit, la);
            late_commit_applied = w.plane.kv.revision() != before;
            w.check_event(Some((Transition::Commit, &a)));
        }
        w.healing = false;
        CutoverRun {
            violation: w.outcome.violation.clone(),
            holder: holder(&w),
            reassigned_at,
            complete_at: w.exclusions.get(&a).and_then(|e| e.complete_at),
            refused_in_cutover: w.outcome.adoptions_refused_in_cutover,
            over_cutover: w.outcome.adoptions_over_cutover,
            late_commit_applied,
            reads_after_lost_commit,
        }
    }

    #[test]
    fn a_holder_excluded_during_its_cutover_is_adopted_after_the_exclusion_only() {
        for partitioned in [false, true] {
            let run = after_cutover(None, AfterCutover::Excluded { partitioned }, 11);
            assert_eq!(run.violation, None, "partitioned: {partitioned}");
            let (at, complete) = (
                run.reassigned_at.expect("adopted"),
                run.complete_at.unwrap(),
            );
            assert!(
                at >= complete,
                "adopted at {at}, before the exclusion completed at {complete}"
            );
            assert_ne!(run.holder, Some(id("a")));
            assert_eq!(run.over_cutover, 1, "partitioned: {partitioned}");
            assert!(!run.late_commit_applied, "a committed after the adoption");
        }
    }

    #[test]
    fn a_commit_before_the_exclusion_keeps_the_destination_s_take_over() {
        let run = after_cutover(None, AfterCutover::CommitFirst, 11);
        assert_eq!(run.violation, None);
        assert_eq!(run.holder, Some(id("b")));
        assert_eq!(run.over_cutover, 0);
    }

    /// A source that lost its commit's answer keeps serving reads (the
    /// server's gate closes writes only) until it reads the outcome or its
    /// local deadline passes; the destination takes over only once the
    /// source's claim is gone, so no two nodes serve (P1a).
    #[test]
    fn a_source_that_lost_its_commit_answer_serves_reads_until_it_learns_it() {
        let run = after_cutover(None, AfterCutover::CommitAnswerLost, 11);
        assert!(
            run.reads_after_lost_commit,
            "a stopped before learning its commit"
        );
        assert_eq!(run.violation, None);
        assert_eq!(run.holder, Some(id("b")));
    }

    #[test]
    fn a_holder_merely_partitioned_or_down_still_blocks_the_adoption() {
        let partitioned = after_cutover(None, AfterCutover::Partitioned, 11);
        assert_eq!(partitioned.violation, None);
        assert_eq!(partitioned.over_cutover, 0);
        let down = after_cutover(None, AfterCutover::Down, 11);
        assert_eq!(down.violation, None);
        assert_eq!(
            down.holder,
            Some(id("a")),
            "nobody adopts g1 from a down holder"
        );
        assert!(down.refused_in_cutover > 0, "the refusals are counted");
        assert_eq!(down.over_cutover, 0);
    }

    /// What a does after its readmission, relative to c's adoption from an
    /// adoption record written while a was excluded (ADR 0051 decision 1:
    /// the record outlives the exclusion).
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum AfterReadmission {
        /// c adopts before a rejoins.
        AdoptFirst,
        /// a rejoins (new lease, registration), then c adopts.
        RejoinFirst,
        /// a rejoins and aborts its move, then c adopts.
        AbortFirst,
        /// a rejoins and commits its move, then c adopts.
        CommitFirst,
        /// a rejoins and claims g1 again, then c adopts.
        ClaimFirst,
        /// a rejoins, aborts its move and claims g1 again, then c adopts.
        AbortThenClaim,
        /// c adopts, then a rejoins and commits its move afresh.
        AdoptThenCommit,
        /// c adopts, then a rejoins and aborts its move.
        AdoptThenAbort,
        /// c adopts, then a rejoins and claims g1.
        AdoptThenClaim,
    }

    struct ReadmissionRun {
        violation: Option<String>,
        holder: Option<ClusterNodeId>,
        /// Whether c's adoption applied.
        adopted: bool,
        /// Whether a's own action (abort, commit, claim) applied.
        acted: bool,
        /// Whether a's commit, built at the cutover and delivered after
        /// c's adoption attempt, applied.
        late_commit_applied: bool,
        /// Why the rules refused a's claim, when they did.
        claim_refused: Option<String>,
        /// Why the rules refused c's adoption, when they did.
        adoption_refused: Option<String>,
    }

    /// a is excluded in its cutover; the operator's record names c; c does
    /// not adopt; the operator readmits a. Then `order`, then a's commit,
    /// held since the cutover, arrives; then every honest node steps for
    /// two TTLs.
    fn readmitted(order: AfterReadmission, seed: u64) -> ReadmissionRun {
        use AfterReadmission::*;
        let (mut w, _) = into_cutover(None, seed, false);
        let (a, c, g) = (id("a"), id("c"), gid("g1"));
        // a's commit, prepared now, delivered last.
        let held = {
            let shown = w.reader().migration(&g).expect("open");
            let expected = shown.record.revision;
            let graph = g.clone();
            let scope = w.scope(Some(&g));
            ops::prepare(&w.plane, &a, ops::Adoption::No, &scope, |view| {
                rules::commit_migration(view, &graph, expected)
            })
            .expect("a can commit")
            .txns
        };
        w.healing = true;
        w.exclude(&a);
        while !w.exclusion_complete(&a) {
            w.advance(500);
            for x in w.honest.clone() {
                w.honest_step(&x);
                w.check_event(Some((Transition::Claim, &x)));
            }
        }
        // The operator's half only: the record naming c.
        let entry = w.reader().entry(&g).expect("entry");
        let lc = w.node(&c).lease.expect("c's lease");
        let request = |lease| ClaimRequest {
            graph: g.clone(),
            node: c.clone(),
            lease,
            expected_epoch: entry.value.epoch,
        };
        let scope = w.scope(Some(&g));
        let prepared = ops::prepare_adoption(&w.plane, &c, true, &scope, |view| {
            rules::claim(view, request(lc), Some(&a))
        })
        .expect("adoption over the excluded holder's cutover");
        assert!(w.plane.kv.apply(&prepared.txns[0]).is_ok());
        w.readmit(&a);
        assert!(!w.role_revoked.contains(&a));
        let adoption_refused = std::cell::RefCell::new(None);
        let adopt = |w: &mut World| -> bool {
            let Some(lease) = w.node(&c).lease else {
                return false;
            };
            let scope = w.scope(Some(&g));
            let previous = a.clone();
            let result =
                ops::prepare_with(&w.plane, &c, ops::Adoption::CandidateOnly, &scope, |view| {
                    rules::claim(view, request(lease), Some(&previous))
                })
                .0;
            let applied = match result {
                Ok(prepared) => prepared
                    .txns
                    .iter()
                    .all(|txn| w.plane.kv.apply(txn).is_ok()),
                Err(error) => {
                    *adoption_refused.borrow_mut() = Some(format!("{error:?}"));
                    false
                }
            };
            if applied {
                // As `adopt_lost`: c restores a's durable data and serves
                // under the lease it claimed with.
                let data = w.durable(&a, &g);
                let epoch = w
                    .reader()
                    .claim(&g)
                    .filter(|claim| claim.value.owner == c && claim.value.lease == lease)
                    .map(|claim| claim.value.epoch);
                let node = w.node_mut(&c);
                node.data.insert(g.clone(), data);
                if let Some(epoch) = epoch {
                    let belief = node.beliefs.entry(g.clone()).or_default();
                    belief.claimed = true;
                    belief.frozen = false;
                    belief.epoch = epoch;
                }
                w.after_operator(Transition::Adopt, Some((&g, &c)));
            }
            w.check_event(Some((Transition::Adopt, &c)));
            applied
        };
        let rejoin = |w: &mut World| {
            for _ in 0..4 {
                let registered = w.node(&a).lease.is_some_and(|lease| {
                    w.plane.kv.lease_alive(lease)
                        && w.reader().node(&a).is_some_and(|r| r.value.lease == lease)
                });
                if registered {
                    return;
                }
                w.honest_step(&a);
            }
            panic!("a did not rejoin");
        };
        let act = |w: &mut World, action: Action, transition| -> bool {
            let lease = w.node(&a).lease.expect("a's new lease");
            let before = w.plane.kv.revision();
            w.act(&a, &g, action, lease);
            w.check_event(Some((transition, &a)));
            w.plane.kv.revision() != before
        };
        let claim_refusal = |w: &World| -> Option<String> {
            let lease = w.node(&a).lease.expect("a's new lease");
            let entry = w.reader().entry(&g).expect("entry");
            let request = ClaimRequest {
                graph: g.clone(),
                node: a.clone(),
                lease,
                expected_epoch: entry.value.epoch,
            };
            let scope = w.scope(Some(&g));
            ops::prepare(&w.plane, &a, ops::Adoption::No, &scope, |view| {
                rules::claim(view, request, None)
            })
            .err()
            .map(|error| format!("{error:?}"))
        };
        let mut claim_refused = None;
        let mut acted = false;
        let adopted = match order {
            AdoptFirst => {
                let adopted = adopt(&mut w);
                rejoin(&mut w);
                adopted
            }
            RejoinFirst => {
                rejoin(&mut w);
                adopt(&mut w)
            }
            AbortFirst => {
                rejoin(&mut w);
                acted = act(&mut w, Action::Abort, Transition::Abort);
                adopt(&mut w)
            }
            CommitFirst => {
                rejoin(&mut w);
                acted = act(&mut w, Action::Commit, Transition::Commit);
                adopt(&mut w)
            }
            ClaimFirst => {
                rejoin(&mut w);
                claim_refused = claim_refusal(&w);
                acted = act(&mut w, Action::Claim, Transition::Claim);
                adopt(&mut w)
            }
            AbortThenClaim => {
                rejoin(&mut w);
                assert!(act(&mut w, Action::Abort, Transition::Abort), "a aborts");
                claim_refused = claim_refusal(&w);
                acted = act(&mut w, Action::Claim, Transition::Claim);
                adopt(&mut w)
            }
            AdoptThenCommit | AdoptThenAbort | AdoptThenClaim => {
                let adopted = adopt(&mut w);
                rejoin(&mut w);
                let (action, transition) = match order {
                    AdoptThenCommit => (Action::Commit, Transition::Commit),
                    AdoptThenAbort => (Action::Abort, Transition::Abort),
                    _ => {
                        claim_refused = claim_refusal(&w);
                        (Action::Claim, Transition::Claim)
                    }
                };
                acted = act(&mut w, action, transition);
                adopted
            }
        };
        // It read a's claim, which the exclusion's lease revoke deleted:
        // its compares fail even though a has its write role again.
        let late = held
            .iter()
            .map(|txn| w.plane.kv.apply(txn))
            .collect::<Vec<_>>();
        assert!(
            late.iter()
                .all(|r| matches!(r, Err(TxnError::CompareFailed))),
            "{late:?}"
        );
        let late_commit_applied = late.iter().all(Result::is_ok);
        w.check_event(Some((Transition::Commit, &a)));
        for _ in 0..(2 * TTL_MS / 500) {
            if w.outcome.violation.is_some() {
                break;
            }
            w.advance(500);
            w.check_event(None);
            for x in w.honest.clone() {
                w.honest_step(&x);
                w.check_event(Some((Transition::Claim, &x)));
            }
        }
        w.healing = false;
        let holder = match w.reader().current(&g) {
            Current::Holder { node, .. } => Some(node),
            _ => None,
        };
        ReadmissionRun {
            violation: w.outcome.violation.clone(),
            holder,
            adopted,
            acted,
            late_commit_applied,
            claim_refused,
            adoption_refused: adoption_refused.into_inner(),
        }
    }

    /// ADR 0051: an adoption record written after a's exclusion stays
    /// after a's readmission. Whatever a does first, no two nodes serve
    /// g1, a's held commit never applies once c adopted, and c adopts only
    /// while a holds no claim and has not ended its move.
    #[test]
    fn an_adoption_record_that_outlives_the_exclusion_stays_safe() {
        use AfterReadmission::*;
        for order in [
            AdoptFirst,
            RejoinFirst,
            AbortFirst,
            CommitFirst,
            ClaimFirst,
            AbortThenClaim,
            AdoptThenCommit,
            AdoptThenAbort,
            AdoptThenClaim,
        ] {
            for seed in 0..20 {
                let run = readmitted(order, seed);
                eprintln!(
                    "{order:?} seed {seed}: adopted {} ({:?}) acted {} (claim refused {:?}) late commit {} holder {:?} violation {:?}",
                    run.adopted,
                    run.adoption_refused,
                    run.acted,
                    run.claim_refused,
                    run.late_commit_applied,
                    run.holder,
                    run.violation
                );
                assert_eq!(run.violation, None, "{order:?} seed {seed}");
                assert!(!run.late_commit_applied, "{order:?} seed {seed}");
                let refused = |why: &str| {
                    run.adoption_refused
                        .as_deref()
                        .is_some_and(|r| r.contains(why))
                };
                match order {
                    CommitFirst => {
                        assert!(run.acted && !run.adopted && refused("NotOwner"));
                        assert_eq!(run.holder, Some(id("b")));
                    }
                    AbortThenClaim => {
                        // a's new claim moved the epoch past the record's:
                        // the record can never be used again.
                        assert!(run.acted && !run.adopted && refused("EpochMismatch"));
                        assert_eq!(run.holder, Some(id("a")));
                    }
                    ClaimFirst => {
                        assert!(!run.acted, "a claims over its own open cutover");
                        assert!(
                            run.claim_refused
                                .as_deref()
                                .is_some_and(|r| r.contains("MigrationInCutover"))
                        );
                        assert!(run.adopted);
                        assert_eq!(run.holder, Some(id("c")));
                    }
                    _ => {
                        assert!(run.adopted, "{order:?} seed {seed}");
                        assert_eq!(run.holder, Some(id("c")), "{order:?} seed {seed}");
                    }
                }
            }
        }
    }

    /// Whether `defect` breaks a run of each case, over 40 seeds: the
    /// cases where a violation appears.
    fn caught(defect: Defect, slow: bool) -> Vec<AfterCutover> {
        [
            AfterCutover::Excluded { partitioned: false },
            AfterCutover::Excluded { partitioned: true },
            AfterCutover::CommitFirst,
            AfterCutover::Partitioned,
            AfterCutover::Down,
        ]
        .into_iter()
        .filter(|after| {
            (0..40).any(|seed| {
                after_cutover_with(Some(defect), *after, seed, slow)
                    .violation
                    .is_some()
            })
        })
        .collect()
    }

    /// The ADR 0051 mutants. Without the exclusion's wait, the adopter
    /// serves while the excluded source, partitioned, still serves reads
    /// under its local deadline (P1a). Without the compares alone nothing
    /// breaks: the excluded holder can no longer write. Without the claim
    /// condition too, the exclusion still prevents the violation; the
    /// compares do not.
    #[test]
    fn the_adr_0051_mutants() {
        use Mutation::*;
        let partitioned = AfterCutover::Excluded { partitioned: true };
        for mutation in [CutoverWithoutExclusion, CutoverWithoutExclusionOrCompares] {
            assert_eq!(
                caught(Defect::Plane(mutation), false),
                [partitioned],
                "{mutation:?}"
            );
        }
        assert_eq!(caught(Defect::Plane(AdoptionWithoutCompares), false), []);
        for mutation in [AdoptionWithoutClaim, AdoptionWithoutClaimWithCompares] {
            assert_eq!(
                caught(Defect::Plane(mutation), false),
                [partitioned, AfterCutover::Partitioned],
                "{mutation:?}"
            );
        }
        assert_eq!(
            caught(Defect::Plane(AdoptionWithoutClaimWithExclusion), false),
            []
        );
    }

    #[test]
    #[ignore = "exploration: a clock outside the bound"]
    fn explore_a_slow_clock() {
        for after in [
            AfterCutover::Excluded { partitioned: false },
            AfterCutover::Excluded { partitioned: true },
        ] {
            let plain = (0..40)
                .filter(|seed| {
                    after_cutover_with(None, after, *seed, true)
                        .violation
                        .is_some()
                })
                .count();
            let m2 = (0..40)
                .filter(|seed| {
                    after_cutover_with(
                        Some(Defect::Plane(Mutation::AdoptionWithoutCompares)),
                        after,
                        *seed,
                        true,
                    )
                    .violation
                    .is_some()
                })
                .count();
            eprintln!("SLOW {after:?}: no mutant {plain}/40, without compares {m2}/40");
        }
    }
}
