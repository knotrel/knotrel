//! Per-graph synchronization state of a source-managed graph: the state
//! version, generation and source cursor, the feeder session and lease, the
//! synchronization status with its readiness word, and the bounded
//! deduplication window.
//!
//! These are concrete runtime types (WP-R PR 3 of #156, ADR 0015) so that
//! every graph owns its own copy and a later snapshot and restore (WP-P) can
//! read and rebuild them inside the runtime. They hold no HTTP or telemetry
//! concerns: operations return typed outcomes, and the caller maps them to
//! its protocol errors. Time is passed in as a monotonic [`Instant`], so the
//! caller chooses the clock.

use std::collections::HashMap;
use std::fmt;
use std::time::{Duration, Instant};

/// Feeder synchronization status of a source-managed graph.
///
/// The numeric codes are the status field of the [`ReadinessWord`]; the
/// names ([`SyncStatus::as_str`]) are the wire values of the HTTP contract.
/// The set is closed: a new status would be an HTTP contract change.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum SyncStatus {
    /// No generation has been published yet.
    Uninitialized = 0,
    /// The first baseline import is in progress.
    Loading = 1,
    /// A generation is published and the feeder has not proven it current.
    CatchingUp = 2,
    /// A synchronization barrier proved the generation current.
    Ready = 3,
    /// Synchronization was lost (an expired lease or a newer feeder epoch)
    /// and can be proven again by a barrier.
    Stale = 4,
    /// The source and the graph diverged; only a replacement import recovers.
    Desynchronized = 5,
}

impl SyncStatus {
    /// Every status, in code order.
    pub const ALL: [Self; 6] = [
        Self::Uninitialized,
        Self::Loading,
        Self::CatchingUp,
        Self::Ready,
        Self::Stale,
        Self::Desynchronized,
    ];

    /// The `snake_case` wire name, for example `"catching_up"`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Uninitialized => "uninitialized",
            Self::Loading => "loading",
            Self::CatchingUp => "catching_up",
            Self::Ready => "ready",
            Self::Stale => "stale",
            Self::Desynchronized => "desynchronized",
        }
    }

    /// The numeric code stored in a [`ReadinessWord`].
    pub const fn code(self) -> u8 {
        self as u8
    }

    /// The status of a numeric code, or `None` for an unknown code.
    ///
    /// ```
    /// use knotrel_runtime::SyncStatus;
    ///
    /// assert_eq!(SyncStatus::from_code(3), Some(SyncStatus::Ready));
    /// assert_eq!(SyncStatus::from_code(9), None);
    /// ```
    pub const fn from_code(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::Uninitialized),
            1 => Some(Self::Loading),
            2 => Some(Self::CatchingUp),
            3 => Some(Self::Ready),
            4 => Some(Self::Stale),
            5 => Some(Self::Desynchronized),
            _ => None,
        }
    }
}

impl fmt::Display for SyncStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

const STATUS_BITS: u32 = 4;
const SEQUENCE_BITS: u32 = u16::BITS;
const DEADLINE_BITS: u32 = u64::BITS - STATUS_BITS - SEQUENCE_BITS;
const SEQUENCE_SHIFT: u32 = STATUS_BITS;
const DEADLINE_SHIFT: u32 = STATUS_BITS + SEQUENCE_BITS;
const STATUS_MASK: u64 = (1_u64 << STATUS_BITS) - 1;
const SEQUENCE_MASK: u64 = (1_u64 << SEQUENCE_BITS) - 1;
const DEADLINE_MASK: u64 = (1_u64 << DEADLINE_BITS) - 1;

/// The readiness of a graph packed into one `u64`, so that it can be
/// published in an atomic and read without the graph lock.
///
/// Layout, from the least significant bit: the [`SyncStatus`] code (4 bits),
/// a publication sequence (16 bits, wrapping) and the lease deadline in
/// milliseconds of a caller-chosen monotonic origin (44 bits, about 557
/// years; `0` means no lease). Packing truncates each field to its width.
///
/// ```
/// use knotrel_runtime::{ReadinessWord, SyncStatus};
///
/// let word = ReadinessWord::pack(SyncStatus::Ready, 7, 1_500);
/// assert_eq!(
///     ReadinessWord::unpack(word),
///     ReadinessWord { status: SyncStatus::Ready, seq: 7, deadline_millis: 1_500 }
/// );
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadinessWord {
    /// The synchronization status.
    pub status: SyncStatus,
    /// The publication sequence, which distinguishes successive publications
    /// of the same status and deadline (for compare-and-swap).
    pub seq: u16,
    /// The lease deadline in milliseconds of the publisher's origin, or `0`.
    pub deadline_millis: u64,
}

impl ReadinessWord {
    /// The largest representable deadline, in milliseconds.
    pub const MAX_DEADLINE_MILLIS: u64 = DEADLINE_MASK;

    /// Packs the three fields into one word.
    pub const fn pack(status: SyncStatus, seq: u16, deadline_millis: u64) -> u64 {
        let status_bits = (status.code() as u64) & STATUS_MASK;
        let seq_bits = ((seq as u64) & SEQUENCE_MASK) << SEQUENCE_SHIFT;
        let deadline_bits = (deadline_millis & DEADLINE_MASK) << DEADLINE_SHIFT;
        status_bits | seq_bits | deadline_bits
    }

    /// Unpacks a word produced by [`ReadinessWord::pack`]. An unknown status
    /// code reads as [`SyncStatus::Uninitialized`].
    pub const fn unpack(word: u64) -> Self {
        let status = match SyncStatus::from_code((word & STATUS_MASK) as u8) {
            Some(status) => status,
            None => SyncStatus::Uninitialized,
        };
        Self {
            status,
            seq: ((word >> SEQUENCE_SHIFT) & SEQUENCE_MASK) as u16,
            deadline_millis: (word >> DEADLINE_SHIFT) & DEADLINE_MASK,
        }
    }
}

/// The state version of a graph: the number of effective mutations since its
/// generation was published, as an unbounded decimal counter.
///
/// It never wraps or saturates. The digits are stored little-endian, one per
/// byte: [`StateVersion::increment`] is amortized O(1) and worst-case
/// O(log M) after M increments (a carry through every digit), and storage
/// and formatting are O(log M).
///
/// ```
/// use knotrel_runtime::StateVersion;
///
/// let mut version = StateVersion::parse("99").unwrap();
/// version.increment();
/// assert_eq!(version.to_string(), "100");
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct StateVersion {
    // Little-endian decimal digits, each 0..=9, without trailing zeros
    // except the single digit of zero.
    digits: Vec<u8>,
}

impl StateVersion {
    /// The version zero.
    pub fn zero() -> Self {
        Self { digits: vec![0] }
    }

    /// Parses a non-empty string of ASCII decimal digits. Leading zeros are
    /// accepted and dropped; anything else returns `None`.
    pub fn parse(decimal: &str) -> Option<Self> {
        if decimal.is_empty() || !decimal.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let significant = decimal.trim_start_matches('0');
        if significant.is_empty() {
            return Some(Self::zero());
        }
        Some(Self {
            digits: significant.bytes().rev().map(|b| b - b'0').collect(),
        })
    }

    /// Whether this is the version zero.
    pub fn is_zero(&self) -> bool {
        self.digits == [0]
    }

    /// Adds one.
    pub fn increment(&mut self) {
        for digit in &mut self.digits {
            if *digit < 9 {
                *digit += 1;
                return;
            }
            *digit = 0;
        }
        self.digits.push(1);
    }
}

impl From<u64> for StateVersion {
    /// The version `value`, for example a durable graph's commit position.
    ///
    /// ```
    /// use knotrel_runtime::StateVersion;
    /// assert_eq!(StateVersion::from(1207).to_string(), "1207");
    /// assert!(StateVersion::from(0).is_zero());
    /// ```
    fn from(mut value: u64) -> Self {
        let mut digits = Vec::new();
        loop {
            digits.push((value % 10) as u8);
            value /= 10;
            if value == 0 {
                return Self { digits };
            }
        }
    }
}

impl Default for StateVersion {
    fn default() -> Self {
        Self::zero()
    }
}

impl fmt::Display for StateVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for digit in self.digits.iter().rev() {
            fmt::Write::write_char(f, char::from(b'0' + digit))?;
        }
        Ok(())
    }
}

/// The canonical form of one feeder event's operation, normalized for
/// undirected edges (`source <= target`).
///
/// Together with the source position it is the duplicate-detection
/// fingerprint of an event: the operation type, the normalized endpoints and
/// any lifecycle flag all take part, so a retry that changes any of them is a
/// conflicting duplicate.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum CanonicalOp {
    /// Adds a node.
    AddNode {
        /// The node.
        node: u64,
    },
    /// Links two nodes.
    Link {
        /// The smaller endpoint.
        source: u64,
        /// The larger endpoint.
        target: u64,
    },
    /// Cuts the edge between two nodes.
    Cut {
        /// The smaller endpoint.
        source: u64,
        /// The larger endpoint.
        target: u64,
    },
    /// Advances the source position without changing the graph.
    Progress,
    /// Activates or deactivates a node.
    SetNodeActive {
        /// The node.
        node: u64,
        /// Whether the node becomes active.
        active: bool,
    },
    /// Enables or disables an edge.
    SetEdgeEnabled {
        /// The smaller endpoint.
        source: u64,
        /// The larger endpoint.
        target: u64,
        /// Whether the edge becomes enabled.
        enabled: bool,
    },
    /// Removes a node.
    RemoveNode {
        /// The node.
        node: u64,
    },
}

/// One committed event retained in a [`DedupWindow`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DedupEntry {
    /// The event's delivery sequence (at least 1).
    pub delivery_sequence: u64,
    /// The event's identifier.
    pub event_id: String,
    /// The source position the event committed.
    pub source_position: String,
    /// The event's canonical operation.
    pub canonical_op: CanonicalOp,
    /// Whether the event changed the graph.
    pub changed: bool,
}

/// Where a delivery sequence stands relative to a [`DedupWindow`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DedupLookup<'a> {
    /// A committed sequence whose entry is still retained.
    InWindow(&'a DedupEntry),
    /// A sequence at or below the applied sequence that is not retained:
    /// evicted, or never committed (sequence 0).
    Evicted,
    /// A sequence above the applied sequence, so not yet committed.
    Future,
}

/// The bounded window of the most recently committed events of a graph,
/// indexed by delivery sequence and by event identifier.
///
/// It retains the last `capacity` committed sequences in a ring
/// (slot `sequence % capacity`) plus a map from event identifier to
/// sequence. [`DedupWindow::check_sequence`] and
/// [`DedupWindow::contains_event_id`] are O(1) expected (hash map) and
/// [`DedupWindow::record`] is O(1) amortized expected plus the event
/// identifier's length.
///
/// The ring grows on demand, up to `capacity` slots, instead of being
/// allocated whole at creation: an empty window allocates nothing, and a
/// window holds O(min(capacity, highest slot used)) slots. Before #296 every
/// graph allocated the full ring (88 bytes per slot, about 0.84 MiB at the
/// default capacity of 10 000), which was almost all of the memory of an
/// empty resident graph.
///
/// Invariants: the map holds exactly the event identifiers of the entries in
/// the ring, because recording an entry removes the identifier of the entry
/// it evicts or overwrites; the ring never holds more than `capacity`
/// slots, and a slot beyond its length is empty.
#[derive(Debug)]
pub struct DedupWindow {
    capacity: usize,
    ring: Vec<Option<DedupEntry>>,
    event_ids: HashMap<String, u64>,
    /// Bytes of the retained entries' strings: each event identifier twice
    /// (entry and map key) and each source position once (#295).
    string_bytes: u64,
}

impl DedupWindow {
    /// An empty window retaining `capacity` sequences; a capacity of zero
    /// is raised to one.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            ring: Vec::new(),
            event_ids: HashMap::new(),
            string_bytes: 0,
        }
    }

    /// The number of sequences retained.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// The number of entries currently retained.
    pub fn len(&self) -> usize {
        self.event_ids.len()
    }

    /// Whether no entry is retained.
    pub fn is_empty(&self) -> bool {
        self.event_ids.is_empty()
    }

    /// Forgets every entry.
    pub fn reset(&mut self) {
        self.ring.clear();
        self.event_ids.clear();
        self.string_bytes = 0;
    }

    /// The window's accounted bytes (#295, measured bytes): the ring's
    /// buffer, the identifier map's table and the retained strings, counted
    /// like the engines' reports (buffer capacities and string lengths).
    /// O(1): the string bytes are kept as entries enter and leave.
    ///
    /// ```
    /// use knotrel_runtime::{CanonicalOp, DedupEntry, DedupWindow};
    ///
    /// let mut window = DedupWindow::new(10_000);
    /// assert_eq!(window.allocated_bytes(), 0); // nothing until it is used
    /// window.record(DedupEntry {
    ///     delivery_sequence: 1,
    ///     event_id: "e1".into(),
    ///     source_position: "p1".into(),
    ///     canonical_op: CanonicalOp::Progress,
    ///     changed: false,
    /// });
    /// assert!(window.allocated_bytes() > 0);
    /// ```
    pub fn allocated_bytes(&self) -> u64 {
        bytes_of(self.ring.capacity(), size_of::<Option<DedupEntry>>())
            .saturating_add(table_bytes(
                self.event_ids.capacity(),
                size_of::<(String, u64)>(),
            ))
            .saturating_add(self.string_bytes)
    }

    /// An upper bound of the bytes that recording `entries` consecutive
    /// sequences from `first_sequence` can add to
    /// [`allocated_bytes`](Self::allocated_bytes), at their peak, when
    /// their event identifiers and source positions total
    /// `event_id_bytes` and `position_bytes`. Entries they evict are not
    /// subtracted, so the bound may exceed the real growth; a write reserves
    /// it before it runs (ADR 0023 decision 2). O(1).
    pub fn record_bound(
        &self,
        first_sequence: u64,
        entries: usize,
        event_id_bytes: u64,
        position_bytes: u64,
    ) -> u64 {
        if entries == 0 {
            return 0;
        }
        // The highest slot the sequences reach decides the ring's growth.
        let capacity = self.capacity as u64;
        let highest = if entries as u64 >= capacity {
            capacity - 1
        } else {
            let first = first_sequence % capacity;
            let last = first_sequence.saturating_add(entries as u64 - 1) % capacity;
            if last >= first { last } else { capacity - 1 }
        };
        // `highest < capacity`, which is a `usize`.
        let needed = highest as usize + 1;
        let ring = if needed <= self.ring.len() {
            0
        } else {
            // Each growth reserves at most twice the larger of the slots
            // needed and the current buffer (`grow_to`), and never beyond
            // the capacity. The new buffer is allocated while the old one is
            // still counted.
            let slots = needed
                .max(self.ring.capacity())
                .saturating_mul(2)
                .max(4)
                .min(self.capacity);
            bytes_of(slots, size_of::<Option<DedupEntry>>())
        };
        // Evicted identifiers leave tombstones in the map's table, and an
        // insert that finds no free slot rehashes it: in place while at most
        // half of its capacity is in use, otherwise into a larger table. So a
        // map whose size does not change can still grow, and only at most
        // half full is it certain not to.
        let items = self.event_ids.len().saturating_add(entries);
        let map = if items <= self.event_ids.capacity() / 2 {
            0
        } else {
            table_bytes(
                items.max(self.event_ids.capacity().saturating_mul(2)),
                size_of::<(String, u64)>(),
            )
        };
        ring.saturating_add(map)
            .saturating_add(event_id_bytes.saturating_mul(2))
            .saturating_add(position_bytes)
    }

    /// Classifies `sequence` against the window and the graph's applied
    /// sequence `applied`.
    pub fn check_sequence(&self, sequence: u64, applied: u64) -> DedupLookup<'_> {
        if sequence > applied {
            return DedupLookup::Future;
        }
        if sequence == 0 {
            return DedupLookup::Evicted;
        }
        let capacity = self.capacity as u64;
        let oldest = if applied >= capacity {
            applied - capacity + 1
        } else {
            1
        };
        if sequence < oldest {
            return DedupLookup::Evicted;
        }
        match self.ring.get(self.slot(sequence)) {
            Some(Some(entry)) if entry.delivery_sequence == sequence => {
                DedupLookup::InWindow(entry)
            }
            _ => DedupLookup::Evicted,
        }
    }

    /// Whether a retained entry has this event identifier.
    pub fn contains_event_id(&self, event_id: &str) -> bool {
        self.event_ids.contains_key(event_id)
    }

    /// Retains `entry`, evicting the entry `capacity` sequences older and any
    /// entry in the same slot.
    pub fn record(&mut self, entry: DedupEntry) {
        let sequence = entry.delivery_sequence;
        if let Some(evicted) = sequence.checked_sub(self.capacity as u64)
            && evicted >= 1
        {
            let slot = self.slot(evicted);
            if let Some(old) = self
                .ring
                .get_mut(slot)
                .and_then(|old| old.take_if(|old| old.delivery_sequence == evicted))
            {
                self.forget(&old);
            }
        }
        let slot = self.slot(sequence);
        self.grow_to(slot);
        if let Some(old) = self.ring[slot].take() {
            self.forget(&old);
        }
        self.string_bytes = self.string_bytes.saturating_add(Self::strings_of(&entry));
        self.event_ids.insert(entry.event_id.clone(), sequence);
        self.ring[slot] = Some(entry);
    }

    /// Removes a dropped entry's identifier and string bytes.
    fn forget(&mut self, old: &DedupEntry) {
        self.event_ids.remove(&old.event_id);
        self.string_bytes = self.string_bytes.saturating_sub(Self::strings_of(old));
    }

    /// The string bytes an entry adds: its identifier twice (the entry and
    /// the map key) and its source position.
    fn strings_of(entry: &DedupEntry) -> u64 {
        (entry.event_id.len() as u64)
            .saturating_mul(2)
            .saturating_add(entry.source_position.len() as u64)
    }

    /// Extends the ring with empty slots so that `slot` exists.
    ///
    /// The buffer at least doubles when it must grow, so consecutive
    /// sequences cost O(1) amortized per record, but it is never reserved
    /// beyond `capacity` slots: a full window allocates exactly `capacity`
    /// slots, as before #296.
    fn grow_to(&mut self, slot: usize) {
        let len = slot + 1;
        if len <= self.ring.len() {
            return;
        }
        if len > self.ring.capacity() {
            let target = len
                .max(self.ring.capacity().saturating_mul(2))
                .max(4)
                .min(self.capacity);
            self.ring.reserve_exact(target - self.ring.len());
        }
        self.ring.resize_with(len, || None);
    }

    fn slot(&self, sequence: u64) -> usize {
        // The remainder is below `capacity`, which is a `usize`.
        (sequence % self.capacity as u64) as usize
    }
}

/// `count × size` as `u64`, saturating.
fn bytes_of(count: usize, size: usize) -> u64 {
    (count as u64).saturating_mul(size as u64)
}

/// Estimated bytes of a standard `HashMap` table that can hold `items`
/// entries of `entry` bytes: its buckets (a power of two, at most 7/8 full
/// from 8 buckets on, as in hashbrown) times the entry size plus one
/// control byte each, and one 16-byte control group. Zero for an
/// unallocated table. An estimate of the allocator request, like the
/// engines' reports, not of RSS.
fn table_bytes(items: usize, entry: usize) -> u64 {
    let buckets = match items {
        0 => return 0,
        1..=3 => 4,
        4..=7 => 8,
        _ => items.saturating_mul(8).div_ceil(7).next_power_of_two(),
    };
    bytes_of(buckets, entry.saturating_add(1)).saturating_add(16)
}

/// A feeder session or lease check that failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SessionError {
    /// No feeder session is registered.
    SessionRequired,
    /// The request's session or epoch is not the active one, or a session
    /// registration would not supersede the active one.
    Fenced,
    /// The active session's lease has expired (or was never granted).
    LeaseExpired,
}

impl fmt::Display for SessionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::SessionRequired => "no feeder session is registered",
            Self::Fenced => "the feeder session or epoch is fenced",
            Self::LeaseExpired => "the feeder lease has expired",
        })
    }
}

impl std::error::Error for SessionError {}

/// The generation counter cannot advance past `u64::MAX`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GenerationExhausted;

impl fmt::Display for GenerationExhausted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the generation counter is exhausted")
    }
}

impl std::error::Error for GenerationExhausted {}

/// The fields of a [`GraphSync`], public for tests through the
/// `test-support` feature only.
#[derive(Debug)]
pub struct GraphSyncFields {
    /// The state version of the current generation.
    pub version: StateVersion,
    /// The current generation; `0` before the first import.
    pub generation: u64,
    /// The source identifier of the current generation.
    pub source_id: Option<String>,
    /// The source epoch of the current generation.
    pub source_epoch: Option<String>,
    /// The last committed source position.
    pub source_position: Option<String>,
    /// The last committed delivery sequence of the current generation.
    pub applied_delivery_sequence: u64,
    /// The active feeder session.
    pub feeder_session_id: Option<String>,
    /// The active feeder epoch.
    pub feeder_epoch: u64,
    /// The active lease duration.
    pub lease_duration: Duration,
    /// The active lease deadline.
    pub lease_deadline: Option<Instant>,
    /// The stored synchronization status.
    pub status: SyncStatus,
    /// The sequence of the last readiness word produced.
    pub publication_seq: u16,
    /// The epoch under which the lease last expired, until a barrier proves
    /// synchronization again or a generation is published.
    pub last_expired_epoch: Option<u64>,
    /// The deduplication window of the current generation.
    pub dedup: DedupWindow,
}

/// The synchronization state of one source-managed graph.
///
/// It lives inside the graph's state, so the graph lock serializes every
/// operation and a snapshot read under the lock is coherent. Operations that
/// depend on time take the current instant of the caller's monotonic clock.
///
/// The status follows these transitions:
///
/// - [`GraphSync::begin_generation`] (an import) moves any status to
///   [`SyncStatus::CatchingUp`] and resets the version, the applied sequence,
///   the deduplication window and the expiry fence;
/// - [`GraphSync::mark_synchronized`] (an exact barrier) moves
///   `CatchingUp` or `Stale` to [`SyncStatus::Ready`];
/// - an expired lease, or a session that supersedes the active one, moves
///   `Ready` (and, for expiry, `CatchingUp`) to [`SyncStatus::Stale`];
/// - [`GraphSync::desynchronize`] moves any status to
///   [`SyncStatus::Desynchronized`].
///
/// ```
/// use knotrel_runtime::{GraphSync, SyncStatus};
/// use std::time::{Duration, Instant};
///
/// let now = Instant::now();
/// let mut sync = GraphSync::new(16);
/// sync.register_session("feeder-a", 1, Duration::from_secs(10), now)?;
/// let generation = sync.begin_generation("pg".into(), "e1".into(), "p0".into())?;
/// assert_eq!((generation, sync.status()), (1, SyncStatus::CatchingUp));
/// sync.validate_session("feeder-a", 1, now)?;
/// assert!(sync.mark_synchronized());
/// assert_eq!(sync.effective_status(now), SyncStatus::Ready);
/// // Past the deadline the graph reads as stale.
/// assert_eq!(sync.effective_status(now + Duration::from_secs(11)), SyncStatus::Stale);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
pub struct GraphSync {
    fields: GraphSyncFields,
}

impl GraphSync {
    /// The lease duration before any session registration sets one.
    pub const DEFAULT_LEASE_DURATION: Duration = Duration::from_secs(10);

    /// The state of a graph that has no generation yet, with a
    /// deduplication window of `dedup_capacity` sequences.
    pub fn new(dedup_capacity: usize) -> Self {
        Self {
            fields: GraphSyncFields {
                version: StateVersion::zero(),
                generation: 0,
                source_id: None,
                source_epoch: None,
                source_position: None,
                applied_delivery_sequence: 0,
                feeder_session_id: None,
                feeder_epoch: 0,
                lease_duration: Self::DEFAULT_LEASE_DURATION,
                lease_deadline: None,
                status: SyncStatus::Uninitialized,
                publication_seq: 0,
                last_expired_epoch: None,
                dedup: DedupWindow::new(dedup_capacity),
            },
        }
    }

    /// Every field, for tests that seed a state directly. Unsupported:
    /// writing the fields can break the invariants of this type.
    #[cfg(feature = "test-support")]
    pub fn fields_mut_for_test(&mut self) -> &mut GraphSyncFields {
        &mut self.fields
    }

    /// The state version of the current generation.
    pub fn version(&self) -> &StateVersion {
        &self.fields.version
    }

    /// The current generation; `0` before the first import.
    pub fn generation(&self) -> u64 {
        self.fields.generation
    }

    /// The source identifier of the current generation.
    pub fn source_id(&self) -> Option<&str> {
        self.fields.source_id.as_deref()
    }

    /// The source epoch of the current generation.
    pub fn source_epoch(&self) -> Option<&str> {
        self.fields.source_epoch.as_deref()
    }

    /// The last committed source position: the import's position until the
    /// first event commits.
    pub fn source_position(&self) -> Option<&str> {
        self.fields.source_position.as_deref()
    }

    /// The last committed delivery sequence of the current generation.
    pub fn applied_delivery_sequence(&self) -> u64 {
        self.fields.applied_delivery_sequence
    }

    /// The active feeder session.
    pub fn feeder_session_id(&self) -> Option<&str> {
        self.fields.feeder_session_id.as_deref()
    }

    /// The active feeder epoch (`0` before any registration).
    pub fn feeder_epoch(&self) -> u64 {
        self.fields.feeder_epoch
    }

    /// The active lease duration.
    pub fn lease_duration(&self) -> Duration {
        self.fields.lease_duration
    }

    /// The active lease deadline, if a session holds a lease.
    pub fn lease_deadline(&self) -> Option<Instant> {
        self.fields.lease_deadline
    }

    /// The epoch under which the lease last expired, if a barrier has not
    /// proven synchronization since. Barriers under this epoch or an older
    /// one are fenced ([`GraphSync::is_fenced_epoch`]).
    pub fn last_expired_epoch(&self) -> Option<u64> {
        self.fields.last_expired_epoch
    }

    /// The stored status, without the lease check of
    /// [`GraphSync::effective_status`].
    pub fn status(&self) -> SyncStatus {
        self.fields.status
    }

    /// The deduplication window of the current generation.
    pub fn dedup(&self) -> &DedupWindow {
        &self.fields.dedup
    }

    /// Whether the lease has expired at `now`; no lease counts as expired.
    pub fn lease_expired(&self, now: Instant) -> bool {
        self.fields
            .lease_deadline
            .is_none_or(|deadline| now > deadline)
    }

    /// The status as reported at `now`: `Ready` and `CatchingUp` read as
    /// `Stale` once the lease has expired, without changing the state.
    pub fn effective_status(&self, now: Instant) -> SyncStatus {
        let status = self.fields.status;
        if matches!(status, SyncStatus::Ready | SyncStatus::CatchingUp) && self.lease_expired(now) {
            SyncStatus::Stale
        } else {
            status
        }
    }

    /// Records an expired lease: `Ready` and `CatchingUp` become `Stale`
    /// and the current epoch is fenced. Returns whether the lease had
    /// expired.
    pub fn expire_lease_if_due(&mut self, now: Instant) -> bool {
        if !self.lease_expired(now) {
            return false;
        }
        self.expire_lease();
        true
    }

    fn expire_lease(&mut self) {
        let fields = &mut self.fields;
        if matches!(fields.status, SyncStatus::Ready | SyncStatus::CatchingUp) {
            fields.status = SyncStatus::Stale;
        }
        fields.last_expired_epoch = Some(fields.feeder_epoch);
    }

    /// Registers or renews the feeder session and grants a lease of
    /// `lease_duration` from `now`.
    ///
    /// - The active session at a newer epoch, or a new session at a strictly
    ///   newer epoch, takes over; a `Ready` graph becomes `Stale`, because a
    ///   new epoch must prove synchronization again.
    /// - The active session at its current epoch renews; a `Ready` graph
    ///   becomes `Stale` if its lease had expired.
    /// - Anything older is [`SessionError::Fenced`] and changes nothing but
    ///   the expiry record.
    ///
    /// An expired lease is recorded first ([`GraphSync::expire_lease_if_due`]).
    pub fn register_session(
        &mut self,
        session_id: &str,
        epoch: u64,
        lease_duration: Duration,
        now: Instant,
    ) -> Result<(), SessionError> {
        let was_expired = self.expire_lease_if_due(now);
        let fields = &mut self.fields;
        match fields.feeder_session_id.as_deref() {
            Some(active) if active == session_id => {
                if epoch < fields.feeder_epoch {
                    return Err(SessionError::Fenced);
                }
                if (epoch > fields.feeder_epoch || was_expired)
                    && fields.status == SyncStatus::Ready
                {
                    fields.status = SyncStatus::Stale;
                }
            }
            Some(_) => {
                if epoch <= fields.feeder_epoch {
                    return Err(SessionError::Fenced);
                }
                if fields.status == SyncStatus::Ready {
                    fields.status = SyncStatus::Stale;
                }
                fields.feeder_session_id = Some(session_id.to_owned());
            }
            None => fields.feeder_session_id = Some(session_id.to_owned()),
        }
        fields.feeder_epoch = epoch;
        fields.lease_duration = lease_duration;
        fields.lease_deadline = Some(now + lease_duration);
        Ok(())
    }

    /// Renews the active session's lease for its lease duration from `now`.
    ///
    /// An expired lease is recorded first, then renewed: a heartbeat after
    /// expiry succeeds, but the graph stays `Stale` until a barrier.
    pub fn heartbeat(
        &mut self,
        session_id: &str,
        epoch: u64,
        now: Instant,
    ) -> Result<(), SessionError> {
        self.check_session(session_id, epoch)?;
        self.expire_lease_if_due(now);
        self.fields.lease_deadline = Some(now + self.fields.lease_duration);
        Ok(())
    }

    /// Checks that `session_id` at `epoch` is the active session and that
    /// its lease is valid at `now`. An expired lease is recorded
    /// ([`GraphSync::expire_lease_if_due`]) and refused.
    pub fn validate_session(
        &mut self,
        session_id: &str,
        epoch: u64,
        now: Instant,
    ) -> Result<(), SessionError> {
        self.check_session(session_id, epoch)?;
        match self.fields.lease_deadline {
            Some(deadline) if now <= deadline => Ok(()),
            Some(_) => {
                self.expire_lease();
                Err(SessionError::LeaseExpired)
            }
            None => Err(SessionError::LeaseExpired),
        }
    }

    fn check_session(&self, session_id: &str, epoch: u64) -> Result<(), SessionError> {
        match self.fields.feeder_session_id.as_deref() {
            None => Err(SessionError::SessionRequired),
            Some(active) if active != session_id || epoch != self.fields.feeder_epoch => {
                Err(SessionError::Fenced)
            }
            Some(_) => Ok(()),
        }
    }

    /// Whether a synchronization proof under `epoch` is fenced: the lease
    /// expired under this epoch or a newer one, and only a strictly newer
    /// epoch may prove synchronization again.
    pub fn is_fenced_epoch(&self, epoch: u64) -> bool {
        self.fields
            .last_expired_epoch
            .is_some_and(|expired| epoch <= expired)
    }

    /// Publishes a new generation from an import at the given source
    /// coordinates and returns its number.
    ///
    /// The version and applied sequence restart at zero, the deduplication
    /// window and the expiry fence are cleared, and the status becomes
    /// `CatchingUp`. The feeder session and lease are kept. On
    /// [`GenerationExhausted`] nothing changes.
    pub fn begin_generation(
        &mut self,
        source_id: String,
        source_epoch: String,
        source_position: String,
    ) -> Result<u64, GenerationExhausted> {
        let fields = &mut self.fields;
        let generation = fields
            .generation
            .checked_add(1)
            .ok_or(GenerationExhausted)?;
        fields.generation = generation;
        fields.version = StateVersion::zero();
        fields.source_id = Some(source_id);
        fields.source_epoch = Some(source_epoch);
        fields.source_position = Some(source_position);
        fields.applied_delivery_sequence = 0;
        fields.status = SyncStatus::CatchingUp;
        fields.dedup.reset();
        fields.last_expired_epoch = None;
        Ok(generation)
    }

    /// Sets the generation, version, source coordinates and applied
    /// sequence of a graph moved here from another node, with status
    /// `CatchingUp` and an empty deduplication window and expiry fence
    /// ([`Self::resume_moved_generation`]). The feeder session and lease
    /// are kept.
    pub(crate) fn resume(
        &mut self,
        generation: u64,
        version: StateVersion,
        source: (String, String, String),
        applied_delivery_sequence: u64,
    ) {
        let fields = &mut self.fields;
        let (source_id, source_epoch, source_position) = source;
        fields.generation = generation;
        fields.version = version;
        fields.source_id = Some(source_id);
        fields.source_epoch = Some(source_epoch);
        fields.source_position = Some(source_position);
        fields.applied_delivery_sequence = applied_delivery_sequence;
        fields.status = SyncStatus::CatchingUp;
        fields.dedup.reset();
        fields.last_expired_epoch = None;
    }

    /// Adds one effective mutation to the state version.
    pub fn increment_version(&mut self) {
        self.fields.version.increment();
    }

    /// Sets the state version of a durable graph recovered at a commit
    /// position: the commit position of a `knotrel/wal` graph is its state
    /// version (integration specification, section 2.2). Call it only while
    /// building the recovered state, before the graph serves.
    ///
    /// ```
    /// use knotrel_runtime::{GraphSync, StateVersion};
    /// let mut sync = GraphSync::new(4);
    /// sync.restore_version(StateVersion::from(41));
    /// sync.increment_version();
    /// assert_eq!(sync.version().to_string(), "42");
    /// ```
    pub fn restore_version(&mut self, version: StateVersion) {
        self.fields.version = version;
    }

    /// Commits the next event: it becomes the applied delivery sequence and
    /// source position, it is retained in the deduplication window, and the
    /// version advances if it changed the graph (a `Progress` event never
    /// does).
    ///
    /// The caller checks beforehand that `entry.delivery_sequence` is the
    /// applied sequence plus one; this is asserted in debug builds.
    pub fn commit_event(&mut self, entry: DedupEntry) {
        let fields = &mut self.fields;
        debug_assert_eq!(
            Some(entry.delivery_sequence),
            fields.applied_delivery_sequence.checked_add(1),
            "events commit in sequence"
        );
        if entry.changed && entry.canonical_op != CanonicalOp::Progress {
            fields.version.increment();
        }
        fields.applied_delivery_sequence = entry.delivery_sequence;
        // `clone_from` reuses the retained position's capacity.
        fields
            .source_position
            .get_or_insert_default()
            .clone_from(&entry.source_position);
        fields.dedup.record(entry);
    }

    /// Records a proven synchronization: `CatchingUp` or `Stale` becomes
    /// `Ready`, and the expiry fence is cleared. Returns whether the status
    /// changed: `false` when it was already `Ready`.
    ///
    /// Only those three statuses can be synchronized, and the caller refuses
    /// a barrier on any other status beforehand; for any other status this
    /// returns `false` and changes nothing.
    pub fn mark_synchronized(&mut self) -> bool {
        let fields = &mut self.fields;
        let changed = match fields.status {
            SyncStatus::Ready => false,
            SyncStatus::CatchingUp | SyncStatus::Stale => true,
            SyncStatus::Uninitialized | SyncStatus::Loading | SyncStatus::Desynchronized => {
                return false;
            }
        };
        fields.status = SyncStatus::Ready;
        fields.last_expired_epoch = None;
        changed
    }

    /// Moves the graph to `Desynchronized`. Returns whether it was not
    /// already there.
    pub fn desynchronize(&mut self) -> bool {
        let changed = self.fields.status != SyncStatus::Desynchronized;
        self.fields.status = SyncStatus::Desynchronized;
        changed
    }

    /// Overrides the stored status. Intended for tests and for recovery
    /// paths that restore a known status; protocol paths use the typed
    /// operations above.
    pub fn set_status(&mut self, status: SyncStatus) {
        self.fields.status = status;
    }

    /// The next readiness word of this graph: its stored status, a new
    /// publication sequence and the lease deadline in milliseconds since
    /// `origin` (`0` without a lease, saturating at the representable
    /// maximum).
    pub fn next_readiness_word(&mut self, origin: Instant) -> u64 {
        let fields = &mut self.fields;
        let deadline_millis = fields.lease_deadline.map_or(0, |deadline| {
            let millis = deadline.saturating_duration_since(origin).as_millis();
            u64::try_from(millis)
                .unwrap_or(u64::MAX)
                .min(ReadinessWord::MAX_DEADLINE_MILLIS)
        });
        fields.publication_seq = fields.publication_seq.wrapping_add(1);
        ReadinessWord::pack(fields.status, fields.publication_seq, deadline_millis)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_counts_without_wrapping() {
        let mut version = StateVersion::zero();
        assert!(version.is_zero());
        for _ in 0..1000 {
            version.increment();
        }
        assert_eq!(version.to_string(), "1000");
        assert_eq!(StateVersion::parse("000"), Some(StateVersion::zero()));
        assert_eq!(StateVersion::parse("0042").unwrap().to_string(), "42");
        assert_eq!(StateVersion::parse(""), None);
        assert_eq!(StateVersion::parse("4a"), None);
    }

    fn entry(sequence: u64) -> DedupEntry {
        DedupEntry {
            delivery_sequence: sequence,
            event_id: format!("e{sequence}"),
            source_position: format!("p{sequence}"),
            canonical_op: CanonicalOp::Progress,
            changed: false,
        }
    }

    #[test]
    fn an_empty_dedup_window_allocates_no_ring() {
        let window = DedupWindow::new(10_000);
        assert_eq!(window.ring.capacity(), 0);
        assert_eq!(window.check_sequence(0, 0), DedupLookup::Evicted);
    }

    #[test]
    fn the_dedup_ring_grows_with_use_and_never_beyond_its_capacity() {
        let mut window = DedupWindow::new(10);
        for sequence in 1..=3 {
            window.record(entry(sequence));
        }
        assert!(window.ring.capacity() < 10);
        assert_eq!(
            window.check_sequence(3, 3),
            DedupLookup::InWindow(&entry(3))
        );
        // A sequence not retained, whose slot was never grown, is evicted.
        assert_eq!(window.check_sequence(7, 8), DedupLookup::Evicted);
        for sequence in 4..=25 {
            window.record(entry(sequence));
        }
        assert_eq!(window.ring.capacity(), 10);
        assert_eq!(window.len(), 10);
        assert_eq!(window.check_sequence(15, 25), DedupLookup::Evicted);
        assert_eq!(
            window.check_sequence(16, 25),
            DedupLookup::InWindow(&entry(16))
        );
        assert!(window.contains_event_id("e25"));
        assert!(!window.contains_event_id("e15"));
        window.reset();
        assert!(window.is_empty());
        assert_eq!(window.check_sequence(25, 25), DedupLookup::Evicted);
    }

    /// A full window records one entry at a time for many rounds: each
    /// insert evicts one identifier, the map's tombstones force rehashes,
    /// and none of them may exceed the reserved bound.
    #[test]
    fn a_full_window_stays_within_its_record_bound_across_rehashes() {
        for capacity in [7, 10, 14, 100] {
            let mut window = DedupWindow::new(capacity);
            for sequence in 1..=20_000u64 {
                let entry = entry(sequence);
                let bound = window.record_bound(
                    sequence,
                    1,
                    entry.event_id.len() as u64,
                    entry.source_position.len() as u64,
                );
                let before = window.allocated_bytes();
                window.record(entry);
                let after = window.allocated_bytes();
                assert!(
                    after.saturating_sub(before) <= bound,
                    "capacity {capacity}, sequence {sequence}: {before} -> {after}, bound {bound}"
                );
            }
        }
    }

    #[test]
    fn dedup_window_bytes_follow_its_entries_and_the_record_bound_holds() {
        for capacity in [1, 3, 10, 100] {
            let mut window = DedupWindow::new(capacity);
            let mut next = 1;
            for batch in [1usize, 2, 5, 17, 64, 3, 250] {
                let (ids, positions) = (next..next + batch as u64).map(entry).fold(
                    (0, 0),
                    |(ids, positions), entry| {
                        (
                            ids + entry.event_id.len() as u64,
                            positions + entry.source_position.len() as u64,
                        )
                    },
                );
                let before = window.allocated_bytes();
                let bound = window.record_bound(next, batch, ids, positions);
                for sequence in next..next + batch as u64 {
                    window.record(entry(sequence));
                }
                next += batch as u64;
                let after = window.allocated_bytes();
                assert!(
                    after.saturating_sub(before) <= bound,
                    "capacity {capacity}, batch {batch}: {before} -> {after}, bound {bound}"
                );
            }
            // The string bytes are exactly those of the retained entries.
            let retained: u64 = window
                .ring
                .iter()
                .flatten()
                .map(DedupWindow::strings_of)
                .sum();
            assert_eq!(window.string_bytes, retained);
        }
        let mut window = DedupWindow::new(10);
        window.record(entry(1));
        window.reset();
        assert_eq!(window.string_bytes, 0);
        assert_eq!(window.record_bound(1, 0, 0, 0), 0);
    }

    #[test]
    fn a_dedup_window_overwrites_an_older_entry_left_by_a_gap() {
        // Sequence 7 skips 2..=6: slot 1 still holds sequence 1, which is not
        // the entry sequence 7 evicts (4), so the overwrite drops it.
        let mut window = DedupWindow::new(3);
        window.record(entry(1));
        window.record(entry(7));
        assert_eq!(window.string_bytes, DedupWindow::strings_of(&entry(7)));
        assert_eq!(window.event_ids.len(), 1);
        assert_eq!(window.check_sequence(1, 7), DedupLookup::Evicted);
        assert_eq!(
            window.check_sequence(7, 7),
            DedupLookup::InWindow(&entry(7))
        );
    }

    #[test]
    fn a_dedup_window_records_a_first_sequence_beyond_the_grown_ring() {
        // A generation whose first retained sequence lands in a high slot.
        let mut window = DedupWindow::new(1_000);
        window.record(entry(999));
        assert_eq!(
            window.check_sequence(999, 999),
            DedupLookup::InWindow(&entry(999))
        );
        assert_eq!(window.check_sequence(998, 999), DedupLookup::Evicted);
        assert!(window.ring.capacity() <= 1_000);
    }
}
