//! The coordinator of a planned migration
//! ([ADR 0028](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md)).
//!
//! The migration record and its transactions live in the
//! [`ControlPlane`]; this module decides, for each party, which transaction
//! to run next and what the party may do locally:
//!
//! - [`DestinationMove`]: the destination, which coordinates the move. It
//!   opens the record, waits for the cutover, commits once its copy reaches
//!   P, and claims epoch e + 1 once the source's claim is gone.
//! - [`SourceMove`]: the source during its write cutover. It stops admitting
//!   writes, records P, and then either releases its claim (commit) or
//!   resumes writes (abort). The [`CutoverBound`] starts when it stops
//!   admitting writes.
//! - [`MigrationObserver`]: any node with no live move for the record, for
//!   example a third node, which may abort a cutover once the bound passed.
//!
//! The local effects (stopping writes, copying, publishing the copy at P,
//! recording an epoch, deleting a copy) are the caller's. Each party exposes
//! a [`WriteGate`]: the answer its runtime gives to a request for the graph.
//!
//! # Safety argument
//!
//! Safety never depends on a clock. It rests on three facts of the control
//! plane: commit and abort are exclusive transactions on the record's
//! revision; commit requires the record in cutover with P, which only the
//! source records, after it stopped admitting writes; and the destination's
//! claim of e + 1 requires that no claim remains. From these:
//!
//! - the source resumes writes only after reading `aborted`, or when P was
//!   certainly never recorded (so no commit can happen);
//! - the source stops serving and releases its claim only after reading
//!   `committed`;
//! - when an outcome is unknown, the party keeps writes suspended
//!   ([`WriteGate::Moving`]) until a read settles it. The bound only decides
//!   when a party may *try* to abort; its expiry never assigns the graph.
//!
//! Records are identified by their content and by the revision at which the
//! party first saw them in `copying`: a record's only transitions are
//! `copying` → `cutover` → `committed` or `aborted`, so a record in
//! `copying` at another revision is a newer migration, and the older one
//! ended. A cleared or replaced record is resolved from the catalog: a commit
//! sets the owner to the destination in the same transaction, and the owner
//! never returns to the source at the same epoch, so a catalog naming the
//! source at the record's epoch means the record was aborted.
//!
//! # Example
//!
//! A complete move of a graph from `n1` to `n2` on the in-memory control
//! plane.
//!
//! ```
//! use std::time::{Duration, Instant};
//! use knotrel_cluster::{
//!     ClaimRequest, ClusterNodeId, ControlPlane, CutoverBound, CutoverPosition, DestinationMove,
//!     DestinationStatus, Epoch, GraphId, LeaseTtl, MemoryControlPlane, NewGraph,
//!     NodeRegistration, ReservationRequest, Room, SourceMove, SourceStatus, TakeOver, TenantId,
//!     WriteGate,
//! };
//! # fn ready<T>(future: impl std::future::Future<Output = T>) -> T {
//! #     let mut future = std::pin::pin!(future);
//! #     match future.as_mut().poll(&mut std::task::Context::from_waker(std::task::Waker::noop())) {
//! #         std::task::Poll::Ready(value) => value,
//! #         std::task::Poll::Pending => unreachable!("in-memory operations complete at once"),
//! #     }
//! # }
//! let plane = MemoryControlPlane::new();
//! let (n1, n2) = (ClusterNodeId::new("n1")?, ClusterNodeId::new("n2")?);
//! let (c1, c2) = (plane.connect(), plane.connect());
//! let (mut leases, mut revisions) = (Vec::new(), Vec::new());
//! for (cp, node) in [(&c1, &n1), (&c2, &n2)] {
//!     let lease = ready(cp.grant_lease(LeaseTtl::from_secs(10)?))?.lease;
//!     let registration = ready(cp.register_node(NodeRegistration {
//!         node: node.clone(),
//!         lease,
//!         client_url: format!("https://{node}.example"),
//!         internal_url: format!("http://{node}.internal"),
//!         advertised: String::new(),
//!     }))?;
//!     leases.push(lease);
//!     revisions.push(registration.revision);
//! }
//! let graph = GraphId::new("g_1")?;
//! ready(c1.create_graph(NewGraph {
//!     graph: graph.clone(),
//!     tenant: TenantId::named("acme")?,
//!     record: "{}".into(),
//!     owner: n1.clone(),
//!     creation: None,
//!     tenant_max_graphs: None,
//!     reservation: ReservationRequest { bytes: 1, registration: revisions[0], room: Room::UNBOUNDED },
//!     replica_set: None,
//!     now_ms: 0,
//! }))?;
//! let request = ClaimRequest { graph: graph.clone(), node: n1.clone(), lease: leases[0], expected_epoch: Epoch::ZERO };
//! let epoch = ready(c1.claim(request))?.value.epoch;
//! ready(c1.activate_graph(graph.clone(), n1.clone(), epoch))?;
//!
//! // The destination opens the move and copies while the source serves.
//! let mut dest = ready(DestinationMove::begin(&c2, graph.clone(), n1.clone(), n2.clone()))?;
//! assert_eq!(dest.status(), DestinationStatus::Copying);
//!
//! // The source stops admitting writes, lets admitted ones finish and records P.
//! let start = Instant::now();
//! let mut source = SourceMove::suspend(dest.record().clone(), &n1, CutoverBound::default(), start)?;
//! assert!(matches!(source.gate(start), WriteGate::Moving { reads: true, .. }));
//! let p = CutoverPosition(42);
//! assert_eq!(ready(source.enter_cutover(&c1, p, start))?, SourceStatus::Cutover { position: p });
//!
//! // The destination reaches P, publishes its copy and commits.
//! assert_eq!(ready(dest.observe(&c2))?, DestinationStatus::Cutover { position: p });
//! assert_eq!(ready(dest.commit(&c2, p))?, DestinationStatus::Committed);
//!
//! // It cannot claim while the source holds its claim...
//! assert!(matches!(ready(dest.prepare_claim(&c2, leases[1]))?, TakeOver::WaitingForRelease { .. }));
//! // ...which the source releases once it reads the commit.
//! let later = start + Duration::from_millis(100);
//! assert_eq!(ready(source.reconcile(&c1, later))?, SourceStatus::HandedOver);
//! assert_eq!(ready(source.release(&c1))?, SourceStatus::Released);
//!
//! let TakeOver::Ready(ticket) = ready(dest.prepare_claim(&c2, leases[1]))? else { unreachable!() };
//! assert_eq!(ticket.epoch(), Epoch::new(2)); // recorded locally before the claim
//! assert_eq!(ready(dest.claim(&c2, ticket))?, DestinationStatus::Owner { epoch: Epoch::new(2) });
//! assert_eq!(dest.gate(), WriteGate::Open);
//! ready(dest.clear(&c2))?;
//! # Ok::<(), knotrel_cluster::ControlPlaneError>(())
//! ```

use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::error::{Conflict, ControlPlaneError};
use crate::ids::{ClusterNodeId, Epoch, GraphId, LeaseId, Revision};
use crate::model::{
    CatalogEntry, ClaimRequest, CutoverPosition, MigrationRecord, MigrationState, NewMigration,
    TransferRequest, Versioned,
};
use crate::plane::{ControlPlane, ControlPlaneResult};
use crate::token::TransferToken;

/// The `Retry-After` advised while a party cannot tell when it will serve
/// again: an uncertain outcome, or a destination waiting to take over.
const UNSETTLED_RETRY_AFTER: Duration = Duration::from_secs(1);

/// How many times a party re-reads and retries after a revision conflict
/// within one call. A conflict means the record changed; one re-read is
/// normally enough, and the caller calls again anyway.
const MAX_ROUNDS: usize = 3;

// ----- The bound -------------------------------------------------------------

/// The bound of a write cutover (`KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS`,
/// Experimental): how long the source keeps writes suspended before a party
/// may try to abort the move
/// ([ADR 0028](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md)
/// decision 5).
///
/// It starts when the source stops admitting writes. Once it has passed,
/// any node may try to abort: if the abort succeeds the source resumes
/// writes; if the commit won, the move completes; if the outcome is
/// uncertain, writes stay suspended until a read settles it. The expiry
/// never assigns the graph to another node.
///
/// ```
/// use std::time::Duration;
/// use knotrel_cluster::CutoverBound;
///
/// assert_eq!(CutoverBound::default().as_duration(), Duration::from_secs(5));
/// assert_eq!(CutoverBound::from_millis(250)?.as_millis(), 250);
/// assert!(CutoverBound::from_millis(0).is_err());
/// assert!(CutoverBound::from_millis(CutoverBound::MAX_MS + 1).is_err());
/// # Ok::<(), knotrel_cluster::ControlPlaneError>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CutoverBound(u64);

impl CutoverBound {
    /// The default bound, 5000 ms (the maintainer's decision Q7 of
    /// 2026-12-05).
    pub const DEFAULT_MS: u64 = 5_000;
    /// The largest bound accepted, 600 000 ms (10 minutes): a longer write
    /// suspension is not a planned cutover.
    pub const MAX_MS: u64 = 600_000;

    /// A bound of `millis` milliseconds.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] unless `millis` is 1 to
    /// [`MAX_MS`](Self::MAX_MS).
    pub fn from_millis(millis: u64) -> Result<Self, ControlPlaneError> {
        if millis == 0 || millis > Self::MAX_MS {
            return Err(ControlPlaneError::Invalid(format!(
                "the cutover bound must be 1 to {} ms",
                Self::MAX_MS
            )));
        }
        Ok(Self(millis))
    }

    /// The bound in milliseconds.
    #[must_use]
    pub const fn as_millis(self) -> u64 {
        self.0
    }

    /// The bound as a [`Duration`].
    #[must_use]
    pub const fn as_duration(self) -> Duration {
        Duration::from_millis(self.0)
    }

    /// The instant the bound passes for a cutover started at `start`.
    fn deadline(self, start: Instant) -> Instant {
        // At most 10 minutes later: an `Instant` cannot overflow that soon
        // on any supported platform, but saturate rather than panic.
        start.checked_add(self.as_duration()).unwrap_or(start)
    }
}

impl Default for CutoverBound {
    fn default() -> Self {
        Self(Self::DEFAULT_MS)
    }
}

// ----- The runtime-side signal ---------------------------------------------

/// What a party's runtime answers for the graph while a move involves it:
/// the signal the server renders as client answers
/// ([ADR 0027](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0027-owner-routing-and-no-effect-answers.md)).
///
/// The ownership fencing of the runtime still applies on top of it: a gate
/// never lets a node serve a graph whose claim it does not hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteGate {
    /// Serve as usual.
    Open,
    /// Refuse writes with 503 `graph_moving` and this `Retry-After`. For a
    /// `source_managed` graph that includes imports, events and gaps; feeder
    /// sessions and heartbeats are still served.
    Moving {
        /// The advised wait, at least one second; the server rounds it up
        /// to whole seconds.
        retry_after: Duration,
        /// Whether reads are served: `true` on the source, which still holds
        /// its claim; `false` on a destination that has not taken over, which
        /// answers reads with `graph_moving` too.
        reads: bool,
    },
    /// This node does not serve the graph: route by the catalog (421 with a
    /// hint to the owner, or 503 `graph_owner_unavailable`).
    NotOwner,
}

fn moving_until(deadline: Instant, now: Instant, reads: bool) -> WriteGate {
    let left = deadline.saturating_duration_since(now);
    WriteGate::Moving {
        retry_after: left.max(UNSETTLED_RETRY_AFTER),
        reads,
    }
}

// ----- Resolving a record ----------------------------------------------------

/// The identity of one migration: its record's content when it was opened,
/// and the revision at which it was in `copying`.
#[derive(Clone, Debug)]
struct Identity {
    graph: GraphId,
    source: ClusterNodeId,
    destination: ClusterNodeId,
    epoch: Epoch,
    copying_revision: Option<Revision>,
}

impl Identity {
    fn of(record: &Versioned<MigrationRecord>) -> Self {
        let value = &record.value;
        Self {
            graph: value.graph.clone(),
            source: value.source.clone(),
            destination: value.destination.clone(),
            epoch: value.epoch,
            copying_revision: (value.state == MigrationState::Copying).then_some(record.revision),
        }
    }

    fn same_parties(&self, record: &MigrationRecord) -> bool {
        record.graph == self.graph
            && record.source == self.source
            && record.destination == self.destination
            && record.epoch == self.epoch
    }
}

/// Where one migration stands, from a read of its record and the catalog.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Fate {
    /// The record is still open, at this version.
    Open(Versioned<MigrationRecord>),
    /// The migration was committed.
    Committed,
    /// The migration was aborted: the source remains the owner at the epoch.
    Aborted,
    /// Neither the source nor the destination owns the graph at the
    /// migration's epoch any more (deleted, adopted, or re-claimed).
    Lost,
}

/// Resolves a migration from a read of its record, then of the catalog
/// entry (in this order, see the module documentation).
///
/// Time: O(1). The rules:
/// - the same record in a terminal state gives its outcome;
/// - the same record still open is open, unless it is in `copying` at
///   another revision than the one we know, which is a newer migration;
/// - otherwise the record ended and was cleared or replaced: a catalog
///   naming the destination means committed (a commit sets it), one naming
///   the source at the epoch means aborted, anything else is lost.
fn resolve(
    identity: &Identity,
    record: Option<Versioned<MigrationRecord>>,
    entry: Option<&Versioned<CatalogEntry>>,
) -> Fate {
    if let Some(record) = record
        && identity.same_parties(&record.value)
    {
        match record.value.state {
            MigrationState::Committed { .. } => return Fate::Committed,
            MigrationState::Aborted => return Fate::Aborted,
            MigrationState::Cutover { .. } => return Fate::Open(record),
            MigrationState::Copying => {
                // Only a record we knew in `copying` can still be ours in
                // `copying`; any other is a newer migration.
                if identity.copying_revision == Some(record.revision) {
                    return Fate::Open(record);
                }
            }
        }
    }
    match entry {
        Some(entry) if entry.value.owner == identity.destination => Fate::Committed,
        Some(entry)
            if entry.value.owner == identity.source && entry.value.epoch == identity.epoch =>
        {
            Fate::Aborted
        }
        _ => Fate::Lost,
    }
}

/// Reads a graph's migration record, then its catalog entry.
async fn read_record_then_entry(
    cp: &dyn ControlPlane,
    graph: &GraphId,
) -> ControlPlaneResult<(
    Option<Versioned<MigrationRecord>>,
    Option<Versioned<CatalogEntry>>,
)> {
    let record = cp.migration(graph.clone()).await?;
    let entry = cp.graph(graph.clone()).await?;
    Ok((record, entry))
}

/// Whether an error leaves the outcome of a call unknown or undelivered, as
/// opposed to an error the caller must see.
fn is_transient(error: &ControlPlaneError) -> bool {
    matches!(
        error,
        ControlPlaneError::Unavailable(_) | ControlPlaneError::OutcomeUnknown(_)
    )
}

// ----- The source ------------------------------------------------------------

/// Where the source stands in its cutover.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceStatus {
    /// Writes are suspended and P is not recorded yet: admitted writes are
    /// finishing, or recording P failed without effect and may be retried
    /// before the bound passes.
    Draining,
    /// P is recorded and the record is in cutover; the destination may
    /// commit. Writes stay suspended.
    Cutover {
        /// The final position P.
        position: CutoverPosition,
    },
    /// A transaction's outcome is unknown, so P may be recorded and the move
    /// may be committed. Writes stay suspended until
    /// [`reconcile`](SourceMove::reconcile) reads the record.
    Uncertain,
    /// The move was aborted, or P was certainly never recorded: resume
    /// writes under the same epoch. Terminal.
    Resumed,
    /// The move was committed. Stop serving the graph, reads included, then
    /// [`release`](SourceMove::release) the claim.
    HandedOver,
    /// The claim is released (or was already gone). Terminal. The local
    /// copy is the caller's to remove.
    Released,
    /// The source lost the graph otherwise (its claim, a deletion, a newer
    /// epoch): it cannot serve it, and has nothing to resume. Terminal.
    Lost,
}

/// The source's side of a migration, from the moment it stops admitting
/// writes ([ADR 0028](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md)
/// decisions 3 to 5).
///
/// The caller stops admitting writes, creates the move with
/// [`suspend`](Self::suspend), waits for the admitted writes, then records P
/// with [`enter_cutover`](Self::enter_cutover). It then calls
/// [`reconcile`](Self::reconcile) whenever the record may have changed (a
/// watch event, a message from the destination) and at the latest at
/// [`deadline`](Self::deadline), and answers clients by [`gate`](Self::gate).
///
/// Time is passed in by the caller (`now`, from a monotonic clock), so the
/// move is deterministic under test.
#[derive(Debug)]
pub struct SourceMove {
    identity: Identity,
    record: Versioned<MigrationRecord>,
    deadline: Instant,
    status: SourceStatus,
    /// Whether P may be recorded: an `enter_cutover` was sent whose outcome
    /// was success or unknown. While `false`, no commit is possible, so
    /// writes may resume without an abort.
    position_maybe_recorded: bool,
}

impl SourceMove {
    /// Starts the cutover of `record`'s migration on its source: the caller
    /// has just stopped admitting writes, at `now`, which starts the bound.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] unless `source` is the record's source
    /// and the record is in `copying`.
    pub fn suspend(
        record: Versioned<MigrationRecord>,
        source: &ClusterNodeId,
        bound: CutoverBound,
        now: Instant,
    ) -> Result<Self, ControlPlaneError> {
        if record.value.source != *source {
            return Err(ControlPlaneError::Invalid(
                "only the migration's source suspends its writes".to_owned(),
            ));
        }
        if record.value.state != MigrationState::Copying {
            return Err(ControlPlaneError::Invalid(format!(
                "a cutover starts from a copying record, not a {} one",
                record.value.state.name()
            )));
        }
        Ok(Self {
            identity: Identity::of(&record),
            record,
            deadline: bound.deadline(now),
            status: SourceStatus::Draining,
            position_maybe_recorded: false,
        })
    }

    /// Resolves, after a restart of the source, the migration record of a
    /// graph it owned, and returns the move to continue, or `None` if no
    /// migration from `source` is recorded.
    ///
    /// The streaming hold of the previous process is gone, so a record in
    /// `copying` is aborted at once. A record in `cutover` is the
    /// destination's to commit: the bound starts again at `now`, and
    /// [`reconcile`](Self::reconcile) aborts it once it passes. The
    /// returned move never resumes writes by itself: the node claims again
    /// first ([ADR 0026](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md)
    /// decision 5), and a [`HandedOver`](SourceStatus::HandedOver) move
    /// means its copy must be quarantined.
    ///
    /// # Errors
    ///
    /// The control plane's errors of the reads; a failed abort leaves the
    /// move [`Uncertain`](SourceStatus::Uncertain) instead.
    pub async fn recover(
        cp: &dyn ControlPlane,
        graph: GraphId,
        source: &ClusterNodeId,
        bound: CutoverBound,
        now: Instant,
    ) -> ControlPlaneResult<Option<Self>> {
        let Some(record) = cp.migration(graph).await? else {
            return Ok(None);
        };
        if record.value.source != *source {
            return Ok(None);
        }
        let state = record.value.state;
        let mut this = Self {
            identity: Identity::of(&record),
            record,
            deadline: bound.deadline(now),
            status: SourceStatus::Draining,
            // The previous process may have recorded P.
            position_maybe_recorded: true,
        };
        this.status = match state {
            MigrationState::Copying => {
                this.deadline = now;
                this.try_abort(cp).await?
            }
            MigrationState::Cutover { position } => SourceStatus::Cutover { position },
            MigrationState::Committed { .. } => SourceStatus::HandedOver,
            MigrationState::Aborted => SourceStatus::Resumed,
        };
        Ok(Some(this))
    }

    /// The current status.
    #[must_use]
    pub fn status(&self) -> SourceStatus {
        self.status
    }

    /// The migration record as last read or written.
    #[must_use]
    pub fn record(&self) -> &Versioned<MigrationRecord> {
        &self.record
    }

    /// The instant the cutover bound passes; the caller reconciles then at
    /// the latest.
    #[must_use]
    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    /// How the source answers for the graph at `now`.
    #[must_use]
    pub fn gate(&self, now: Instant) -> WriteGate {
        match self.status {
            SourceStatus::Draining | SourceStatus::Cutover { .. } => {
                moving_until(self.deadline, now, true)
            }
            SourceStatus::Uncertain => moving_until(now, now, true),
            SourceStatus::Resumed => WriteGate::Open,
            SourceStatus::HandedOver | SourceStatus::Released | SourceStatus::Lost => {
                WriteGate::NotOwner
            }
        }
    }

    /// Records the final position P and moves the record to `cutover`. The
    /// caller has let every admitted write finish, and P is the position
    /// after the last one.
    ///
    /// If the bound has already passed, P is not recorded, and the move
    /// [reconciles](Self::reconcile) instead (which aborts it). An answer
    /// that never arrived leaves the move
    /// [`Uncertain`](SourceStatus::Uncertain); a request that was not
    /// delivered leaves it [`Draining`](SourceStatus::Draining), to retry.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] unless the move is `Draining`, and the
    /// control plane's `Invalid` and `Corrupt` errors.
    pub async fn enter_cutover(
        &mut self,
        cp: &dyn ControlPlane,
        position: CutoverPosition,
        now: Instant,
    ) -> ControlPlaneResult<SourceStatus> {
        if self.status != SourceStatus::Draining || self.position_maybe_recorded {
            return Err(ControlPlaneError::Invalid(
                "P is recorded once, from the draining state".to_owned(),
            ));
        }
        if now >= self.deadline {
            return self.reconcile(cp, now).await;
        }
        let graph = self.identity.graph.clone();
        match cp
            .enter_cutover(graph, self.record.revision, position)
            .await
        {
            Ok(record) => {
                self.position_maybe_recorded = true;
                self.record = record;
                self.status = SourceStatus::Cutover { position };
            }
            Err(ControlPlaneError::Unavailable(_)) => {}
            Err(ControlPlaneError::OutcomeUnknown(_)) => {
                self.position_maybe_recorded = true;
                self.status = SourceStatus::Uncertain;
            }
            Err(ControlPlaneError::Conflict(
                Conflict::EpochMismatch { .. } | Conflict::ClaimNotHeld | Conflict::GraphNotFound,
            )) => {
                // The record is still in `copying`, so it can never commit;
                // but the source no longer owns the graph at this epoch.
                self.status = SourceStatus::Lost;
            }
            Err(ControlPlaneError::Conflict(_)) => {
                // The record changed (for example the destination aborted).
                return self.reconcile(cp, now).await;
            }
            Err(error) => return Err(error),
        }
        Ok(self.status)
    }

    /// Reads the record and settles the move: resumes after an abort, hands
    /// over after a commit, and once the bound has passed tries to abort a
    /// move that is still open.
    ///
    /// When the control plane cannot be reached, a move whose P may be
    /// recorded stays suspended ([`Cutover`](SourceStatus::Cutover) or
    /// [`Uncertain`](SourceStatus::Uncertain)), however long it takes. A move
    /// whose P was certainly never recorded resumes once the bound passed,
    /// since no commit is possible; its record stays in `copying`.
    ///
    /// # Errors
    ///
    /// The control plane's `Invalid` and `Corrupt` errors.
    pub async fn reconcile(
        &mut self,
        cp: &dyn ControlPlane,
        now: Instant,
    ) -> ControlPlaneResult<SourceStatus> {
        if self.is_settled() {
            return Ok(self.status);
        }
        for _ in 0..MAX_ROUNDS {
            let (record, entry) = match read_record_then_entry(cp, &self.identity.graph).await {
                Ok(read) => read,
                Err(error) if is_transient(&error) => return Ok(self.unreachable(now)),
                Err(error) => return Err(error),
            };
            match resolve(&self.identity, record, entry.as_ref()) {
                Fate::Committed => self.status = SourceStatus::HandedOver,
                Fate::Aborted => self.status = SourceStatus::Resumed,
                Fate::Lost => self.status = SourceStatus::Lost,
                Fate::Open(record) => {
                    if let MigrationState::Cutover { position } = record.value.state {
                        // Our P, possibly recorded by a call whose answer
                        // was lost.
                        self.position_maybe_recorded = true;
                        self.status = SourceStatus::Cutover { position };
                    } else if self.position_maybe_recorded {
                        // Recorded nothing after all.
                        self.position_maybe_recorded = false;
                        self.status = SourceStatus::Draining;
                    }
                    self.record = record;
                    if now < self.deadline {
                        return Ok(self.status);
                    }
                    match self.abort_once(cp).await {
                        Ok(Some(status)) => self.status = status,
                        Ok(None) => continue,
                        Err(error) if is_transient(&error) => return Ok(self.unreachable(now)),
                        Err(error) => return Err(error),
                    }
                }
            }
            return Ok(self.status);
        }
        Ok(self.status)
    }

    /// Releases the source's claim after the commit. The caller has stopped
    /// serving the graph, reads included.
    ///
    /// A claim already gone (an expired lease) counts as released. An
    /// unknown outcome is settled by reading the claim.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] unless the move is
    /// [`HandedOver`](SourceStatus::HandedOver) or already released;
    /// `Unavailable` (retry later), `Invalid` and `Corrupt` from the control
    /// plane.
    pub async fn release(&mut self, cp: &dyn ControlPlane) -> ControlPlaneResult<SourceStatus> {
        match self.status {
            SourceStatus::Released => return Ok(self.status),
            SourceStatus::HandedOver => {}
            _ => {
                return Err(ControlPlaneError::Invalid(
                    "the source releases its claim only after the commit".to_owned(),
                ));
            }
        }
        let graph = self.identity.graph.clone();
        let source = self.identity.source.clone();
        match cp
            .release(graph.clone(), source.clone(), self.identity.epoch)
            .await
        {
            Ok(()) | Err(ControlPlaneError::Conflict(Conflict::ClaimNotHeld)) => {}
            Err(ControlPlaneError::OutcomeUnknown(detail)) => {
                let claim = cp.claim_of(graph).await?;
                if claim.is_some_and(|claim| {
                    claim.value.owner == source && claim.value.epoch == self.identity.epoch
                }) {
                    return Err(ControlPlaneError::OutcomeUnknown(detail));
                }
            }
            Err(error) => return Err(error),
        }
        self.status = SourceStatus::Released;
        Ok(self.status)
    }

    fn is_settled(&self) -> bool {
        matches!(
            self.status,
            SourceStatus::Resumed
                | SourceStatus::HandedOver
                | SourceStatus::Released
                | SourceStatus::Lost
        )
    }

    /// The status when the control plane cannot be reached at `now`.
    fn unreachable(&mut self, now: Instant) -> SourceStatus {
        if !self.position_maybe_recorded && now >= self.deadline {
            // P was never recorded, so no commit is possible.
            self.status = SourceStatus::Resumed;
        } else if self.position_maybe_recorded && now >= self.deadline {
            self.status = SourceStatus::Uncertain;
        }
        self.status
    }

    /// Tries to abort, after the move's own read showed it open. Returns the
    /// status, or `None` when the record changed meanwhile (read again).
    async fn abort_once(
        &mut self,
        cp: &dyn ControlPlane,
    ) -> ControlPlaneResult<Option<SourceStatus>> {
        let graph = self.identity.graph.clone();
        match cp.abort_migration(graph, self.record.revision).await {
            Ok(record) => {
                self.record = record;
                Ok(Some(SourceStatus::Resumed))
            }
            Err(ControlPlaneError::Conflict(Conflict::MigrationCommitted)) => {
                Ok(Some(SourceStatus::HandedOver))
            }
            Err(ControlPlaneError::Conflict(
                Conflict::RevisionMismatch { .. } | Conflict::MigrationNotFound,
            )) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Aborts with re-reads, for [`recover`](Self::recover).
    async fn try_abort(&mut self, cp: &dyn ControlPlane) -> ControlPlaneResult<SourceStatus> {
        self.status = SourceStatus::Uncertain;
        self.reconcile(cp, self.deadline).await
    }
}

// ----- The destination -----------------------------------------------------

/// Where the destination stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DestinationStatus {
    /// The record is open in `copying`: copy the checkpoint and stream the
    /// later records while the source serves.
    Copying,
    /// The source recorded P: reach it, sync and publish the copy, then
    /// [`commit`](DestinationMove::commit).
    Cutover {
        /// The final position P.
        position: CutoverPosition,
    },
    /// The outcome of a commit or an abort is unknown:
    /// [`observe`](DestinationMove::observe) settles it.
    Uncertain,
    /// The catalog names this node as owner; it answers `graph_moving` until
    /// [`claim`](DestinationMove::claim) succeeds, once the source's claim
    /// is gone.
    Committed,
    /// This node holds the claim at the new epoch and serves the graph.
    /// Terminal; [`clear`](DestinationMove::clear) the record.
    Owner {
        /// The claimed epoch, e + 1.
        epoch: Epoch,
    },
    /// The move was aborted: delete the copy, then
    /// [`clear`](DestinationMove::clear) the record. Terminal.
    Aborted,
    /// The graph went elsewhere (deleted or adopted): delete the copy.
    /// Terminal.
    Lost,
}

/// The answer of [`DestinationMove::prepare_claim`].
#[derive(Debug)]
pub enum TakeOver {
    /// The source still holds its claim: keep answering `graph_moving`, and
    /// try again when the claim goes (a watch event) or later.
    WaitingForRelease {
        /// The node holding the claim.
        holder: ClusterNodeId,
        /// Its epoch.
        epoch: Epoch,
    },
    /// No claim remains: record [`ClaimTicket::epoch`] in the data
    /// directory, then pass the ticket to [`DestinationMove::claim`].
    Ready(ClaimTicket),
    /// The destination already holds the claim (an earlier claim whose
    /// answer was lost).
    AlreadyOwner {
        /// The claimed epoch.
        epoch: Epoch,
    },
}

/// Permission to claim the next epoch, from [`DestinationMove::prepare_claim`].
///
/// Before passing it to [`DestinationMove::claim`], the destination records
/// [`epoch`](Self::epoch) with its node ID in its data directory
/// ([ADR 0026](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md)
/// decision 3).
#[derive(Debug)]
pub struct ClaimTicket {
    request: ClaimRequest,
    epoch: Epoch,
}

impl ClaimTicket {
    /// The epoch the claim will take, e + 1.
    #[must_use]
    pub fn epoch(&self) -> Epoch {
        self.epoch
    }
}

/// The destination's side of a migration: it coordinates the move
/// ([ADR 0028](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md)
/// decisions 1 and 4).
///
/// [`begin`](Self::begin) opens the record with a new transfer token. The
/// caller copies, asks the source to cut over, and
/// [`observe`](Self::observe)s the record until it shows P. Once its copy is
/// published at P, [`commit`](Self::commit); then
/// [`prepare_claim`](Self::prepare_claim) and [`claim`](Self::claim) the new
/// epoch once the source's claim is gone, and [`clear`](Self::clear) the
/// record. The destination may [`abort`](Self::abort) at any time before
/// the commit.
#[derive(Debug)]
pub struct DestinationMove {
    identity: Identity,
    record: Versioned<MigrationRecord>,
    token: Option<TransferToken>,
    status: DestinationStatus,
}

impl DestinationMove {
    /// Opens a migration of `graph` from `source` to `destination` (this
    /// node), with a new transfer token.
    ///
    /// An unknown outcome is settled by reading the record and checking the
    /// token against it.
    ///
    /// # Errors
    ///
    /// The errors of [`ControlPlane::begin_migration`]. After a lost answer,
    /// `OutcomeUnknown` means that no migration with this move's token is
    /// open (it was not opened, or already ended): begin again.
    pub async fn begin(
        cp: &dyn ControlPlane,
        graph: GraphId,
        source: ClusterNodeId,
        destination: ClusterNodeId,
    ) -> ControlPlaneResult<Self> {
        let token = TransferToken::generate()?;
        let request = NewMigration {
            graph: graph.clone(),
            source,
            destination: destination.clone(),
            token: token.clone(),
        };
        let record = match cp.begin_migration(request).await {
            Ok(record) => record,
            Err(ControlPlaneError::OutcomeUnknown(detail)) => {
                let unknown = || ControlPlaneError::OutcomeUnknown(detail.clone());
                let Some(record) = cp.migration(graph.clone()).await.map_err(|_| unknown())? else {
                    return Err(ControlPlaneError::OutcomeUnknown(detail));
                };
                let check = TransferRequest {
                    graph,
                    epoch: record.value.epoch,
                    destination,
                    token: token.expose_hex(),
                };
                match cp.verify_transfer(check).await {
                    Ok(record) => record,
                    Err(_) => {
                        // Another migration's record, or ours already ended:
                        // no migration with this token is open.
                        return Err(ControlPlaneError::OutcomeUnknown(format!(
                            "{detail}; no migration with this token is open"
                        )));
                    }
                }
            }
            Err(error) => return Err(error),
        };
        Ok(Self {
            identity: Identity::of(&record),
            record,
            token: Some(token),
            status: DestinationStatus::Copying,
        })
    }

    /// Resolves, after a restart of the destination, the migration record of
    /// a graph moving to `destination`, and returns the move to continue, or
    /// `None` if no migration to it is recorded.
    ///
    /// A move that was not committed is aborted: the previous process's copy
    /// is not resumed (ADR 0028 decision 6). A committed move continues to
    /// the claim, from the published copy. The recovered move has no
    /// transfer token.
    ///
    /// # Errors
    ///
    /// The control plane's errors of the read. A failed abort leaves the move
    /// [`Uncertain`](DestinationStatus::Uncertain) instead.
    pub async fn recover(
        cp: &dyn ControlPlane,
        graph: GraphId,
        destination: &ClusterNodeId,
    ) -> ControlPlaneResult<Option<Self>> {
        let Some(record) = cp.migration(graph).await? else {
            return Ok(None);
        };
        if record.value.destination != *destination {
            return Ok(None);
        }
        let state = record.value.state;
        let mut this = Self {
            identity: Identity::of(&record),
            record,
            token: None,
            status: DestinationStatus::Uncertain,
        };
        this.status = match state {
            MigrationState::Copying | MigrationState::Cutover { .. } => this.abort(cp).await?,
            MigrationState::Committed { .. } => DestinationStatus::Committed,
            MigrationState::Aborted => DestinationStatus::Aborted,
        };
        Ok(Some(this))
    }

    /// The current status.
    #[must_use]
    pub fn status(&self) -> DestinationStatus {
        self.status
    }

    /// The migration record as last read or written.
    #[must_use]
    pub fn record(&self) -> &Versioned<MigrationRecord> {
        &self.record
    }

    /// The migration's epoch e.
    #[must_use]
    pub fn epoch(&self) -> Epoch {
        self.identity.epoch
    }

    /// The transfer token to present to the source, or `None` for a move
    /// [recovered](Self::recover) after a restart.
    #[must_use]
    pub fn token(&self) -> Option<&TransferToken> {
        self.token.as_ref()
    }

    /// How the destination answers for the graph.
    #[must_use]
    pub fn gate(&self) -> WriteGate {
        match self.status {
            // The catalog may already name this node.
            DestinationStatus::Uncertain | DestinationStatus::Committed => WriteGate::Moving {
                retry_after: UNSETTLED_RETRY_AFTER,
                reads: false,
            },
            DestinationStatus::Owner { .. } => WriteGate::Open,
            DestinationStatus::Copying
            | DestinationStatus::Cutover { .. }
            | DestinationStatus::Aborted
            | DestinationStatus::Lost => WriteGate::NotOwner,
        }
    }

    /// Reads the record and updates the status: `copying`, P recorded, or
    /// the outcome of the move.
    ///
    /// # Errors
    ///
    /// The control plane's errors of the reads; the status is unchanged.
    pub async fn observe(
        &mut self,
        cp: &dyn ControlPlane,
    ) -> ControlPlaneResult<DestinationStatus> {
        if matches!(
            self.status,
            DestinationStatus::Owner { .. } | DestinationStatus::Aborted | DestinationStatus::Lost
        ) {
            return Ok(self.status);
        }
        let (record, entry) = read_record_then_entry(cp, &self.identity.graph).await?;
        self.settle(resolve(&self.identity, record, entry.as_ref()));
        Ok(self.status)
    }

    /// Commits the move once the copy is published at `published`, which
    /// must be the recorded P.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] unless the move is in cutover at
    /// `published`; the control plane's `Invalid` and `Corrupt` errors. A
    /// request that was not delivered leaves the move in cutover (retry); a
    /// lost answer leaves it [`Uncertain`](DestinationStatus::Uncertain).
    pub async fn commit(
        &mut self,
        cp: &dyn ControlPlane,
        published: CutoverPosition,
    ) -> ControlPlaneResult<DestinationStatus> {
        if self.status
            != (DestinationStatus::Cutover {
                position: published,
            })
        {
            return Err(ControlPlaneError::Invalid(format!(
                "a commit needs the record in cutover at the published position {}",
                published.0
            )));
        }
        let graph = self.identity.graph.clone();
        match cp.commit_migration(graph, self.record.revision).await {
            Ok(record) => {
                self.record = record;
                self.status = DestinationStatus::Committed;
            }
            Err(ControlPlaneError::Conflict(Conflict::MigrationAborted)) => {
                self.status = DestinationStatus::Aborted;
            }
            Err(ControlPlaneError::Unavailable(_)) => {}
            Err(ControlPlaneError::OutcomeUnknown(_)) => self.status = DestinationStatus::Uncertain,
            Err(ControlPlaneError::Conflict(_)) => return self.observe(cp).await,
            Err(error) => return Err(error),
        }
        Ok(self.status)
    }

    /// Aborts the move. Allowed until the commit: the source resumes writes
    /// once it reads the abort. If the commit already succeeded, the move is
    /// [`Committed`](DestinationStatus::Committed) instead.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] after the commit; the control plane's
    /// `Invalid` and `Corrupt` errors. A request that was not delivered
    /// leaves the status unchanged; a lost answer leaves it
    /// [`Uncertain`](DestinationStatus::Uncertain).
    pub async fn abort(&mut self, cp: &dyn ControlPlane) -> ControlPlaneResult<DestinationStatus> {
        match self.status {
            DestinationStatus::Aborted | DestinationStatus::Lost => return Ok(self.status),
            DestinationStatus::Committed | DestinationStatus::Owner { .. } => {
                return Err(ControlPlaneError::Invalid(
                    "a committed migration cannot be aborted".to_owned(),
                ));
            }
            DestinationStatus::Copying
            | DestinationStatus::Cutover { .. }
            | DestinationStatus::Uncertain => {}
        }
        for _ in 0..MAX_ROUNDS {
            let graph = self.identity.graph.clone();
            match cp.abort_migration(graph, self.record.revision).await {
                Ok(record) => {
                    self.record = record;
                    self.status = DestinationStatus::Aborted;
                }
                Err(ControlPlaneError::Conflict(Conflict::MigrationCommitted)) => {
                    self.status = DestinationStatus::Committed;
                }
                Err(ControlPlaneError::Conflict(
                    Conflict::RevisionMismatch { .. } | Conflict::MigrationNotFound,
                )) => {
                    let (record, entry) =
                        match read_record_then_entry(cp, &self.identity.graph).await {
                            Ok(read) => read,
                            Err(error) if is_transient(&error) => {
                                self.status = DestinationStatus::Uncertain;
                                return Ok(self.status);
                            }
                            Err(error) => return Err(error),
                        };
                    self.settle(resolve(&self.identity, record, entry.as_ref()));
                    if matches!(
                        self.status,
                        DestinationStatus::Copying | DestinationStatus::Cutover { .. }
                    ) {
                        continue;
                    }
                }
                Err(ControlPlaneError::Unavailable(_)) => {}
                Err(ControlPlaneError::OutcomeUnknown(_)) => {
                    self.status = DestinationStatus::Uncertain;
                }
                Err(error) => return Err(error),
            }
            return Ok(self.status);
        }
        Ok(self.status)
    }

    /// Checks whether the destination may claim the new epoch, once the move
    /// is committed: only after the source's claim is gone (a release, or
    /// the expiry of its lease).
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] unless the move is
    /// [`Committed`](DestinationStatus::Committed); the control plane's
    /// errors of the read.
    pub async fn prepare_claim(
        &mut self,
        cp: &dyn ControlPlane,
        lease: LeaseId,
    ) -> ControlPlaneResult<TakeOver> {
        if self.status != DestinationStatus::Committed {
            return Err(ControlPlaneError::Invalid(
                "the destination claims only a committed migration".to_owned(),
            ));
        }
        let epoch = self.identity.epoch;
        let next = epoch.next().ok_or(Conflict::EpochExhausted)?;
        if let Some(claim) = cp.claim_of(self.identity.graph.clone()).await? {
            let claim = claim.value;
            if claim.owner == self.identity.destination && claim.epoch == next {
                self.status = DestinationStatus::Owner { epoch: next };
                return Ok(TakeOver::AlreadyOwner { epoch: next });
            }
            return Ok(TakeOver::WaitingForRelease {
                holder: claim.owner,
                epoch: claim.epoch,
            });
        }
        Ok(TakeOver::Ready(ClaimTicket {
            request: ClaimRequest {
                graph: self.identity.graph.clone(),
                node: self.identity.destination.clone(),
                lease,
                expected_epoch: epoch,
            },
            epoch: next,
        }))
    }

    /// Claims the new epoch with a ticket from
    /// [`prepare_claim`](Self::prepare_claim), whose epoch the caller has
    /// recorded locally.
    ///
    /// A claim that reappeared meanwhile, or a request that was not
    /// delivered, leaves the move [`Committed`](DestinationStatus::Committed)
    /// (prepare again). A lost answer is settled by reading the claim.
    ///
    /// # Errors
    ///
    /// The control plane's errors other than those above, the status
    /// unchanged; a newer epoch or another owner in the catalog makes the
    /// move [`Lost`](DestinationStatus::Lost).
    pub async fn claim(
        &mut self,
        cp: &dyn ControlPlane,
        ticket: ClaimTicket,
    ) -> ControlPlaneResult<DestinationStatus> {
        if self.status != DestinationStatus::Committed {
            return Err(ControlPlaneError::Invalid(
                "the destination claims only a committed migration".to_owned(),
            ));
        }
        let graph = ticket.request.graph.clone();
        match cp.claim(ticket.request).await {
            Ok(claim) => {
                self.status = DestinationStatus::Owner {
                    epoch: claim.value.epoch,
                };
            }
            Err(ControlPlaneError::Conflict(
                Conflict::ClaimHeld { .. } | Conflict::NodeNotRegistered,
            ))
            | Err(ControlPlaneError::Unavailable(_)) => {}
            Err(ControlPlaneError::OutcomeUnknown(detail)) => {
                let claim = cp
                    .claim_of(graph)
                    .await
                    .map_err(|_| ControlPlaneError::OutcomeUnknown(detail))?;
                if let Some(claim) = claim
                    && claim.value.owner == self.identity.destination
                    && claim.value.epoch == ticket.epoch
                {
                    self.status = DestinationStatus::Owner {
                        epoch: claim.value.epoch,
                    };
                }
            }
            Err(ControlPlaneError::Conflict(
                Conflict::EpochMismatch { .. }
                | Conflict::NotOwner { .. }
                | Conflict::GraphNotFound
                | Conflict::GraphState { .. },
            )) => self.status = DestinationStatus::Lost,
            Err(error) => return Err(error),
        }
        Ok(self.status)
    }

    /// Removes the record once the move ended
    /// ([`Owner`](DestinationStatus::Owner) or
    /// [`Aborted`](DestinationStatus::Aborted)). A record already removed or
    /// replaced by a newer migration is left alone.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] before the move ended; the control
    /// plane's errors other than conflicts.
    pub async fn clear(&mut self, cp: &dyn ControlPlane) -> ControlPlaneResult<()> {
        if !matches!(
            self.status,
            DestinationStatus::Owner { .. } | DestinationStatus::Aborted
        ) {
            return Err(ControlPlaneError::Invalid(
                "the record is cleared once the move ended".to_owned(),
            ));
        }
        let graph = self.identity.graph.clone();
        let Some(record) = cp.migration(graph.clone()).await? else {
            return Ok(());
        };
        if !self.identity.same_parties(&record.value) || !record.value.state.is_terminal() {
            return Ok(());
        }
        match cp.clear_migration(graph, record.revision).await {
            Ok(()) | Err(ControlPlaneError::Conflict(_)) => Ok(()),
            Err(error) => Err(error),
        }
    }

    fn settle(&mut self, fate: Fate) {
        self.status = match fate {
            // Never called once the move is `Owner`: `observe` returns early
            // and `abort` refuses.
            Fate::Committed => DestinationStatus::Committed,
            Fate::Aborted => DestinationStatus::Aborted,
            Fate::Lost => DestinationStatus::Lost,
            Fate::Open(record) => {
                let status = match record.value.state {
                    MigrationState::Cutover { position } => DestinationStatus::Cutover { position },
                    _ => DestinationStatus::Copying,
                };
                self.record = record;
                status
            }
        };
    }
}

// ----- Any other node --------------------------------------------------------

/// What [`MigrationObserver::reconcile`] found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Observed {
    /// The graph has no migration record.
    NoMigration,
    /// The record is in `copying`; nothing to do.
    Copying(Versioned<MigrationRecord>),
    /// The record is in cutover; this node may try to abort it at
    /// `abort_after` (its own observation plus the bound).
    Cutover {
        /// The record.
        record: Versioned<MigrationRecord>,
        /// When this node may abort.
        abort_after: Instant,
    },
    /// The record is committed (perhaps after this node's abort lost the
    /// race).
    Committed(Versioned<MigrationRecord>),
    /// The record is aborted (perhaps by this node).
    Aborted(Versioned<MigrationRecord>),
    /// An abort was sent and its answer lost, or the control plane cannot be
    /// reached: reconcile again.
    Uncertain,
}

/// Resolves migration records for which this node runs no live move: a
/// third node, or a party after its own move ended
/// ([ADR 0028](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md)
/// decision 5: any node may abort once the bound has passed).
///
/// Clocks of different nodes are not compared: the bound runs from the
/// first time *this* node saw the record in cutover, which is no earlier
/// than the source stopping writes, so this node never aborts before the
/// source's own bound passed. Before the cutover only the parties may abort:
/// the observer aborts a `copying` record only when this node is its source
/// and the destination's registration is gone.
#[derive(Debug)]
pub struct MigrationObserver {
    node: ClusterNodeId,
    bound: CutoverBound,
    /// Per graph, the revision of the cutover record and when it was first
    /// seen. Space: one entry per graph seen in cutover until it ends.
    seen: HashMap<GraphId, (Revision, Instant)>,
}

impl MigrationObserver {
    /// An observer on `node` with the cluster's cutover bound.
    #[must_use]
    pub fn new(node: ClusterNodeId, bound: CutoverBound) -> Self {
        Self {
            node,
            bound,
            seen: HashMap::new(),
        }
    }

    /// Reads `graph`'s record and, if its cutover has lasted the bound as
    /// seen from this node, tries to abort it.
    ///
    /// # Errors
    ///
    /// The control plane's `Invalid` and `Corrupt` errors; unreachable and
    /// unknown outcomes give [`Observed::Uncertain`].
    pub async fn reconcile(
        &mut self,
        cp: &dyn ControlPlane,
        graph: &GraphId,
        now: Instant,
    ) -> ControlPlaneResult<Observed> {
        let observed = match self.step(cp, graph, now).await {
            Err(error) if is_transient(&error) => Observed::Uncertain,
            other => other?,
        };
        if !matches!(observed, Observed::Cutover { .. } | Observed::Uncertain) {
            self.seen.remove(graph);
        }
        Ok(observed)
    }

    async fn step(
        &mut self,
        cp: &dyn ControlPlane,
        graph: &GraphId,
        now: Instant,
    ) -> ControlPlaneResult<Observed> {
        let Some(record) = cp.migration(graph.clone()).await? else {
            return Ok(Observed::NoMigration);
        };
        match record.value.state {
            MigrationState::Committed { .. } => Ok(Observed::Committed(record)),
            MigrationState::Aborted => Ok(Observed::Aborted(record)),
            MigrationState::Copying => {
                if record.value.source == self.node
                    && cp.node(record.value.destination.clone()).await?.is_none()
                {
                    return self.abort(cp, record).await;
                }
                Ok(Observed::Copying(record))
            }
            MigrationState::Cutover { .. } => {
                let since = match self.seen.get(graph) {
                    Some(&(revision, since)) if revision == record.revision => since,
                    _ => {
                        self.seen.insert(graph.clone(), (record.revision, now));
                        now
                    }
                };
                let abort_after = self.bound.deadline(since);
                if now < abort_after {
                    return Ok(Observed::Cutover {
                        record,
                        abort_after,
                    });
                }
                self.abort(cp, record).await
            }
        }
    }

    async fn abort(
        &mut self,
        cp: &dyn ControlPlane,
        record: Versioned<MigrationRecord>,
    ) -> ControlPlaneResult<Observed> {
        let graph = record.value.graph.clone();
        match cp.abort_migration(graph.clone(), record.revision).await {
            Ok(record) => Ok(Observed::Aborted(record)),
            Err(ControlPlaneError::OutcomeUnknown(_)) => Ok(Observed::Uncertain),
            Err(ControlPlaneError::Conflict(_)) => {
                // Committed meanwhile, or changed: report what is there now.
                Ok(match cp.migration(graph).await? {
                    None => Observed::NoMigration,
                    Some(now) => match now.value.state {
                        MigrationState::Committed { .. } => Observed::Committed(now),
                        MigrationState::Aborted => Observed::Aborted(now),
                        _ => Observed::Uncertain,
                    },
                })
            }
            Err(error) => Err(error),
        }
    }
}
