//! Estimates of the heap bytes an engine owns, and of a batch's growth
//! (ADR 0023).
//!
//! The estimates count container capacities: vectors at their capacity times
//! their element size, hash tables at their bucket count times their entry
//! size plus control bytes, and B-tree sets by a per-set and per-entry bound
//! derived from the standard library's node layout. They do not count
//! allocator overhead, inline struct storage or per-thread scratch.

use std::{collections::HashMap, mem::size_of};

use crate::NodeId;

/// One operation of a batch, as passed to
/// [`ConnectivityGraph::growth_bound`](crate::ConnectivityGraph::growth_bound)
/// and [`LifecycleGraph::growth_bound`](crate::LifecycleGraph::growth_bound).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum BatchOp {
    /// Registers a node.
    AddNode(NodeId),
    /// Inserts an edge, registering missing endpoints.
    Link(NodeId, NodeId),
    /// Removes an edge.
    Cut(NodeId, NodeId),
    /// Activates (`true`) or deactivates a node of a lifecycle graph.
    SetNodeActive(NodeId, bool),
    /// Enables (`true`) or disables an edge of a lifecycle graph.
    SetEdgeEnabled(NodeId, NodeId, bool),
    /// Removes a node of a lifecycle graph with its edges.
    RemoveNode(NodeId),
}

/// An upfront bound of a batch's growth in accounted bytes (ADR 0023,
/// decision 2).
///
/// [`bytes`](Self::bytes) bounds the growth the engine can compute before the
/// batch: new nodes and edges, with any reallocation they trigger counted at
/// its peak, old and new buffers together. [`may_exceed`](Self::may_exceed)
/// is set when the batch can grow beyond it, such as a cut on `hdt` or
/// `cluster-forest`. The bound is computed against the graph as it is, so
/// operations that turn out to be no-ops only make it larger than needed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GrowthBound {
    bytes: u64,
    may_exceed: bool,
}

impl GrowthBound {
    /// A batch that cannot grow the graph.
    pub const NONE: Self = Self {
        bytes: 0,
        may_exceed: false,
    };

    /// Bytes the batch can grow by, as far as it can be bounded beforehand.
    pub fn bytes(self) -> u64 {
        self.bytes
    }

    /// Whether the batch can grow the graph beyond [`bytes`](Self::bytes).
    pub fn may_exceed(self) -> bool {
        self.may_exceed
    }

    /// Whether the batch can grow the graph at all.
    pub fn may_grow(self) -> bool {
        self.bytes > 0 || self.may_exceed
    }

    pub(crate) fn add(&mut self, bytes: u64) {
        self.bytes = self.bytes.saturating_add(bytes);
    }

    pub(crate) fn open(&mut self) {
        self.may_exceed = true;
    }
}

/// `count × size` as `u64`, saturating.
pub(crate) fn bytes_of(count: usize, size: usize) -> u64 {
    (count as u64).saturating_mul(size as u64)
}

/// Bytes of a vector's buffer.
pub(crate) fn vec_bytes<T>(vec: &Vec<T>) -> u64 {
    bytes_of(vec.capacity(), size_of::<T>())
}

/// Smallest non-zero capacity the standard library allocates for elements of
/// `size` bytes.
fn min_capacity(size: usize) -> usize {
    match size {
        0 => 0,
        1 => 8,
        2..=1024 => 4,
        _ => 1,
    }
}

/// Peak growth of a vector of `len` elements and `capacity` that receives
/// `pushes` more: the new buffer, allocated while the old one (already
/// accounted) still exists. Zero when the pushes fit.
pub(crate) fn vec_growth(len: usize, capacity: usize, pushes: usize, size: usize) -> u64 {
    let need = len.saturating_add(pushes);
    if pushes == 0 || need <= capacity || size == 0 {
        return 0;
    }
    // Amortized growth at least doubles; pushes one at a time end below
    // twice the need.
    let grown = capacity
        .saturating_mul(2)
        .max(need.saturating_mul(2))
        .max(min_capacity(size));
    bytes_of(grown, size)
}

/// [`vec_growth`] for an existing vector.
pub(crate) fn vec_push_growth<T>(vec: &Vec<T>, pushes: usize) -> u64 {
    vec_growth(vec.len(), vec.capacity(), pushes, size_of::<T>())
}

/// Bytes of a hash table with `capacity` usable slots for entries of `entry`
/// bytes: buckets times the entry size, plus one control byte per bucket and
/// one group of trailing control bytes.
pub(crate) fn table_bytes(capacity: usize, entry: usize) -> u64 {
    if capacity == 0 {
        return 0;
    }
    let buckets = if capacity < 8 {
        (capacity + 1).next_power_of_two()
    } else {
        capacity
            .saturating_mul(8)
            .div_ceil(7)
            .checked_next_power_of_two()
            .unwrap_or(usize::MAX)
    };
    bytes_of(buckets, entry.saturating_add(1)).saturating_add(16)
}

/// Bytes of a hash map's table.
pub(crate) fn map_bytes<K, V, S>(map: &HashMap<K, V, S>) -> u64 {
    table_bytes(map.capacity(), size_of::<(K, V)>())
}

/// Peak growth of a hash map that receives `inserts` new keys: the new table,
/// allocated while the old one still exists. Zero when they fit.
pub(crate) fn map_growth<K, V, S>(map: &HashMap<K, V, S>, inserts: usize) -> u64 {
    let need = map.len().saturating_add(inserts);
    if inserts == 0 || need <= map.capacity() {
        return 0;
    }
    table_bytes(
        need.max(map.capacity().saturating_add(1)),
        size_of::<(K, V)>(),
    )
}

/// Bytes of one B-tree leaf of `usize` keys: parent pointer, index, length
/// and eleven keys.
pub(crate) const BTREE_LEAF_BYTES: u64 = 104;
/// Bytes per entry of a set larger than one leaf: non-root nodes hold at
/// least five keys, so leaves cost at most 104 / 5 bytes per key, and the
/// internal nodes above them (200 bytes, at least six children) add less
/// than eight.
const BTREE_ENTRY_BYTES: u64 = 29;
/// Bytes of a set larger than one leaf beyond its entries: a partly filled
/// leaf and an internal node of rounding.
const BTREE_SET_BYTES: u64 = BTREE_LEAF_BYTES + 200;
/// Most entries one leaf holds.
const BTREE_LEAF_KEYS: usize = 11;

/// Running estimate of the heap bytes of a family of `BTreeSet<usize>`: sets
/// of at most one leaf cost one leaf; larger sets cost a fixed amount plus a
/// bound per entry. An empty set allocates nothing.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BTreeTally {
    small_sets: usize,
    large_sets: usize,
    large_entries: usize,
}

impl BTreeTally {
    /// Records that one set went from `before` to `after` entries.
    pub(crate) fn resize(&mut self, before: usize, after: usize) {
        self.remove_set(before);
        self.add_set(after);
    }

    fn add_set(&mut self, len: usize) {
        match len {
            0 => {}
            1..=BTREE_LEAF_KEYS => self.small_sets += 1,
            _ => {
                self.large_sets += 1;
                self.large_entries += len;
            }
        }
    }

    fn remove_set(&mut self, len: usize) {
        match len {
            0 => {}
            1..=BTREE_LEAF_KEYS => self.small_sets -= 1,
            _ => {
                self.large_sets -= 1;
                self.large_entries -= len;
            }
        }
    }

    /// The estimated bytes of all recorded sets.
    pub(crate) fn bytes(&self) -> u64 {
        bytes_of(self.small_sets, BTREE_LEAF_BYTES as usize)
            .saturating_add(bytes_of(self.large_sets, BTREE_SET_BYTES as usize))
            .saturating_add(bytes_of(self.large_entries, BTREE_ENTRY_BYTES as usize))
    }

    /// Upper bound of the growth of `inserts` insertions into these sets,
    /// wherever they land: each can open a set or add one entry to a large
    /// set, and a set that outgrows one leaf costs its fixed amount once.
    pub(crate) fn insert_growth(inserts: usize) -> u64 {
        bytes_of(inserts, (BTREE_SET_BYTES + BTREE_ENTRY_BYTES * 12) as usize)
    }

    /// Recounts a family of sets.
    #[cfg(test)]
    pub(crate) fn of<'a>(
        sets: impl IntoIterator<Item = &'a std::collections::BTreeSet<usize>>,
    ) -> Self {
        let mut tally = Self::default();
        for set in sets {
            tally.add_set(set.len());
        }
        tally
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn vector_growth_counts_the_new_buffer_at_its_peak() {
        assert_eq!(vec_growth(3, 4, 1, 8), 0);
        assert_eq!(vec_growth(4, 4, 0, 8), 0);
        assert_eq!(vec_growth(4, 4, 1, 8), 80);
        assert_eq!(vec_growth(0, 0, 1, 8), 32);
        assert_eq!(vec_growth(0, 0, 1, 1), 8);
        assert_eq!(vec_growth(0, 0, 1, 0), 0);
        assert_eq!(vec_growth(0, 0, 1, 2048), 4096);
        // Real pushes never outgrow the bound.
        for start in [0_usize, 1, 3, 4, 7, 100] {
            let vec: Vec<u64> = vec![0; start];
            let (len, capacity) = (vec.len(), vec.capacity());
            for pushes in 1..300 {
                let mut grown = vec.clone();
                grown.shrink_to(capacity);
                grown.extend(std::iter::repeat_n(0, pushes));
                assert!(
                    bytes_of(grown.capacity(), 8)
                        <= vec_growth(len, capacity, pushes, 8).max(bytes_of(capacity, 8)),
                    "start {start}, pushes {pushes}"
                );
            }
        }
    }

    #[test]
    fn table_bytes_follow_the_bucket_count() {
        assert_eq!(table_bytes(0, 16), 0);
        assert_eq!(table_bytes(3, 16), 4 * 17 + 16);
        assert_eq!(table_bytes(7, 16), 8 * 17 + 16);
        assert_eq!(table_bytes(14, 16), 16 * 17 + 16);
        assert_eq!(table_bytes(28, 16), 32 * 17 + 16);
        let mut map: HashMap<u64, u64> = HashMap::new();
        assert_eq!(map_bytes(&map), 0);
        assert!(map_growth(&map, 1) > 0);
        map.insert(1, 1);
        assert_eq!(map_growth(&map, 1), 0);
        assert_eq!(map_growth(&map, 0), 0);
        for key in 2..1000 {
            let before = map_bytes(&map);
            let bound = map_growth(&map, 1);
            map.insert(key, key);
            let after = map_bytes(&map);
            assert!(after <= before.max(bound), "key {key}");
        }
    }

    #[test]
    fn btree_tally_tracks_sizes_and_bounds_insertions() {
        let mut tally = BTreeTally::default();
        assert_eq!(tally.bytes(), 0);
        tally.resize(0, 1);
        assert_eq!(tally.bytes(), BTREE_LEAF_BYTES);
        tally.resize(1, 12);
        assert_eq!(tally.bytes(), BTREE_SET_BYTES + 12 * BTREE_ENTRY_BYTES);
        tally.resize(12, 0);
        assert_eq!(tally, BTreeTally::default());
        let sets = [
            BTreeSet::new(),
            BTreeSet::from([1]),
            (0..20).collect::<BTreeSet<usize>>(),
        ];
        let tally = BTreeTally::of(&sets);
        assert_eq!(
            tally.bytes(),
            BTREE_LEAF_BYTES + BTREE_SET_BYTES + 20 * BTREE_ENTRY_BYTES
        );
        assert!(BTreeTally::insert_growth(1) >= BTREE_SET_BYTES + 12 * BTREE_ENTRY_BYTES);
        assert_eq!(BTreeTally::insert_growth(0), 0);
    }

    /// Deterministic xorshift generator for the randomized checks.
    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
    }

    const ENGINES: [crate::EngineConfig; 4] = [
        crate::EngineConfig::CompactBfs,
        crate::EngineConfig::EulerTour,
        crate::EngineConfig::Hdt,
        crate::EngineConfig::ClusterForest,
    ];

    fn random_batch(rng: &mut Rng, nodes: u64, lifecycle: bool) -> Vec<BatchOp> {
        (0..=rng.below(6))
            .map(|_| {
                let (a, b) = (rng.below(nodes), rng.below(nodes));
                match rng.below(if lifecycle { 9 } else { 5 }) {
                    0 => BatchOp::AddNode(a),
                    1 | 2 => BatchOp::Link(a, b),
                    3 | 4 => BatchOp::Cut(a, b),
                    5 => BatchOp::SetNodeActive(a, rng.below(2) == 0),
                    6 => BatchOp::SetEdgeEnabled(a, b, rng.below(2) == 0),
                    7 => BatchOp::Link(a, b),
                    _ => BatchOp::RemoveNode(a),
                }
            })
            .collect()
    }

    #[test]
    fn engine_counters_match_a_recount_and_bounds_hold() {
        for engine in ENGINES {
            let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
            let mut graph = crate::ConnectivityGraph::new(engine);
            for round in 0..3000 {
                let batch = random_batch(&mut rng, 48, false);
                let before = graph.allocated_bytes();
                let bound = graph.growth_bound(&batch);
                for op in &batch {
                    match *op {
                        BatchOp::AddNode(node) => {
                            graph.add_node(node).unwrap();
                        }
                        BatchOp::Link(a, b) if a != b => {
                            graph.link(a, b).unwrap();
                        }
                        BatchOp::Cut(a, b) if a != b => {
                            graph.cut(a, b).unwrap();
                        }
                        _ => {}
                    }
                }
                graph.check_accounting();
                let after = graph.allocated_bytes();
                if !bound.may_exceed() {
                    assert!(
                        after <= before + bound.bytes(),
                        "{engine:?} round {round}: {before} + {} < {after} for {batch:?}",
                        bound.bytes()
                    );
                }
                if !bound.may_grow() {
                    assert!(after <= before, "{engine:?} round {round}: {batch:?}");
                }
            }
        }
    }

    #[test]
    fn lifecycle_counters_match_a_recount_and_bounds_hold() {
        for engine in [
            crate::EngineConfig::CompactBfs,
            crate::EngineConfig::ClusterForest,
        ] {
            let mut rng = Rng(0x2545_f491_4f6c_dd1d);
            let mut graph = crate::LifecycleGraph::new(engine).unwrap();
            for round in 0..4000 {
                let batch = random_batch(&mut rng, 40, true);
                let before = graph.allocated_bytes();
                let bound = graph.growth_bound(&batch);
                for op in &batch {
                    let _ = match *op {
                        BatchOp::AddNode(node) => graph.add_node(node).map(drop).map_err(drop),
                        BatchOp::Link(a, b) => graph.link(a, b).map(drop).map_err(drop),
                        BatchOp::Cut(a, b) => graph.cut(a, b).map(drop).map_err(drop),
                        BatchOp::SetNodeActive(node, active) => {
                            graph.set_node_active(node, active).map(drop).map_err(drop)
                        }
                        BatchOp::SetEdgeEnabled(a, b, enabled) => graph
                            .set_edge_enabled(a, b, enabled)
                            .map(drop)
                            .map_err(drop),
                        BatchOp::RemoveNode(node) => {
                            graph.remove_node(node);
                            Ok(())
                        }
                    };
                }
                graph.check_accounting();
                let after = graph.allocated_bytes();
                if !bound.may_exceed() {
                    assert!(
                        after <= before + bound.bytes(),
                        "{engine:?} round {round}: {before} + {} < {after} for {batch:?}",
                        bound.bytes()
                    );
                }
            }
        }
    }

    #[test]
    fn a_node_removal_that_compacts_reserves_the_rebuilt_engine() {
        let mut graph = crate::LifecycleGraph::new(crate::EngineConfig::CompactBfs).unwrap();
        for node in 0..3000 {
            graph.link(node, node + 1).unwrap();
        }
        let mut compactions = 0;
        for node in 0..2500 {
            let batch = [BatchOp::RemoveNode(node)];
            let before = graph.allocated_bytes();
            let bound = graph.growth_bound(&batch);
            assert!(!bound.may_exceed());
            let engine_vertices = graph.engine_vertex_count();
            assert!(graph.remove_node(node));
            graph.check_accounting();
            assert!(graph.allocated_bytes() <= before + bound.bytes());
            if graph.engine_vertex_count() < engine_vertices {
                compactions += 1;
                assert!(bound.bytes() > 0);
            }
        }
        assert!(compactions > 0);
    }

    #[test]
    fn an_hdt_cut_can_increase_allocated_bytes() {
        let mut graph = crate::ConnectivityGraph::new(crate::EngineConfig::Hdt);
        // A cycle: cutting a tree edge promotes the smaller side's tree edges
        // to a new level before the closing edge replaces it.
        for node in 0..8 {
            graph.link(node, (node + 1) % 8).unwrap();
        }
        let before = graph.allocated_bytes();
        let bound = graph.growth_bound(&[BatchOp::Cut(2, 3)]);
        assert!(bound.may_exceed());
        assert!(graph.cut(2, 3).unwrap());
        graph.check_accounting();
        assert!(graph.allocated_bytes() > before);
    }

    #[test]
    fn compact_and_ett_cuts_stay_within_their_bound() {
        let mut compact = crate::ConnectivityGraph::new(crate::EngineConfig::CompactBfs);
        let mut ett = crate::ConnectivityGraph::new(crate::EngineConfig::EulerTour);
        for graph in [&mut compact, &mut ett] {
            for node in 0..8 {
                graph.link(node, (node + 1) % 8).unwrap();
            }
        }
        assert_eq!(
            compact.growth_bound(&[BatchOp::Cut(2, 3)]),
            GrowthBound::NONE
        );
        assert_eq!(
            compact.growth_bound(&[BatchOp::Cut(2, 5)]),
            GrowthBound::NONE
        );
        let ett_cut = ett.growth_bound(&[BatchOp::Cut(2, 3)]);
        assert!(!ett_cut.may_exceed());
        // A link that the batch cut first is counted again; a duplicate link
        // is not. (compact-bfs keeps the capacity a cut frees, so only `ett`,
        // whose links always reserve set entries, shows the difference.)
        let relink = ett.growth_bound(&[BatchOp::Cut(2, 3), BatchOp::Link(2, 3)]);
        assert!(relink.bytes() > ett_cut.bytes());
        assert_eq!(ett.growth_bound(&[BatchOp::Link(2, 3)]), GrowthBound::NONE);
        assert_eq!(
            compact.growth_bound(&[BatchOp::Link(2, 3)]),
            GrowthBound::NONE
        );
        // A lifecycle operation is not supported by this type.
        assert!(compact.growth_bound(&[BatchOp::RemoveNode(1)]).may_exceed());
    }

    #[test]
    fn growth_bounds_combine() {
        let mut bound = GrowthBound::NONE;
        assert!(!bound.may_grow());
        bound.add(5);
        assert_eq!(bound.bytes(), 5);
        assert!(bound.may_grow() && !bound.may_exceed());
        let mut open = GrowthBound::default();
        open.open();
        assert!(open.may_grow() && open.may_exceed() && open.bytes() == 0);
    }
}
