//! Predicts the outcomes of `add_node`, `link` and `cut` without changing the
//! graph ([ADR 0049](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0049-reads-during-a-durable-commit.md)).
//!
//! An outcome depends only on which nodes and edges are registered, on their
//! counts and on the limits, never on the engine's structure. A
//! [`BatchPlanner`] records what the planned operations change, so a sequence
//! of operations is planned through a shared reference and applied later with
//! the same outcomes, as long as nothing else changes the graph meanwhile.

use rustc_hash::{FxHashMap, FxHashSet};

use crate::configuration::BatchShape;
use crate::memory::{map_bytes, map_growth};
use crate::{
    BatchOp, ConnectivityGraph, EngineConfig, GraphError, GraphLimits, GrowthBound, LifecycleGraph,
    NodeId,
};

/// What a [`BatchPlanner`] reads of a graph.
struct View {
    nodes: usize,
    edges: usize,
    /// The limits checked first.
    limits: GraphLimits,
    /// The engine's own element limit, checked after the limits.
    engine_cap: Option<usize>,
}

mod sealed {
    use super::{BatchOp, GroupShape, GrowthBound, NodeId, View};

    pub trait Source {
        #[doc(hidden)]
        #[expect(private_interfaces, reason = "the trait is sealed")]
        fn view(&self) -> View;
        #[doc(hidden)]
        fn has_node(&self, node: NodeId) -> bool;
        #[doc(hidden)]
        fn has_edge(&self, source: NodeId, target: NodeId) -> bool;
        #[doc(hidden)]
        #[expect(private_interfaces, reason = "the trait is sealed")]
        fn extend(&self, shape: &mut GroupShape, ops: &[BatchOp]) -> GrowthBound;
    }
}

/// A graph whose next batches a [`BatchPlanner`] can predict:
/// [`ConnectivityGraph`] and [`LifecycleGraph`], with every engine. Sealed.
pub trait Plannable: sealed::Source {}

impl Plannable for ConnectivityGraph {}
impl Plannable for LifecycleGraph {}

impl sealed::Source for ConnectivityGraph {
    #[expect(private_interfaces, reason = "the trait is sealed")]
    fn view(&self) -> View {
        View {
            nodes: self.node_count(),
            edges: self.edge_count(),
            limits: self.limits(),
            engine_cap: (self.engine() == EngineConfig::ClusterForest)
                .then(crate::cluster_forest::max_elements),
        }
    }
    fn has_node(&self, node: NodeId) -> bool {
        self.contains_node(node)
    }
    fn has_edge(&self, source: NodeId, target: NodeId) -> bool {
        self.contains_edge(source, target)
    }
    #[expect(private_interfaces, reason = "the trait is sealed")]
    fn extend(&self, shape: &mut GroupShape, ops: &[BatchOp]) -> GrowthBound {
        self.extend_growth(&mut shape.engine, ops)
    }
}

impl sealed::Source for LifecycleGraph {
    #[expect(private_interfaces, reason = "the trait is sealed")]
    fn view(&self) -> View {
        View {
            nodes: self.node_count(),
            edges: self.edge_count(),
            // The catalog's limits already include the engine's.
            limits: self.catalog_limits(),
            engine_cap: None,
        }
    }
    fn has_node(&self, node: NodeId) -> bool {
        self.node_active(node).is_some()
    }
    fn has_edge(&self, source: NodeId, target: NodeId) -> bool {
        self.edge_state(source, target).is_some()
    }
    #[expect(private_interfaces, reason = "the trait is sealed")]
    fn extend(&self, shape: &mut GroupShape, ops: &[BatchOp]) -> GrowthBound {
        self.extend_growth(shape, ops)
    }
}

/// What the batches of a group can add to a graph, for its growth bound.
#[derive(Default)]
pub(crate) struct GroupShape {
    pub(crate) engine: BatchShape,
    /// Nodes the group can register in a lifecycle graph's catalog.
    pub(crate) nodes: FxHashSet<NodeId>,
    /// Catalog adjacency insertions per endpoint.
    pub(crate) pushes: FxHashMap<NodeId, usize>,
}

impl GroupShape {
    fn clear(&mut self) {
        self.engine.clear();
        self.nodes.clear();
        self.pushes.clear();
    }

    fn allocated_bytes(&self) -> u64 {
        self.engine
            .allocated_bytes()
            .saturating_add(set_bytes(&self.nodes))
            .saturating_add(map_bytes(&self.pushes))
    }

    fn growth(&self, ops: usize) -> u64 {
        self.engine
            .own_growth(ops)
            .saturating_add(set_growth(&self.nodes, ops.saturating_mul(2)))
            .saturating_add(map_growth(&self.pushes, ops.saturating_mul(2)))
    }
}

/// The insertions per endpoint that a group had before some batch, for the
/// nodes that the batch touches.
pub(crate) fn touched(
    pushes: &FxHashMap<NodeId, usize>,
    ops: &[BatchOp],
) -> FxHashMap<NodeId, usize> {
    ops.iter()
        .flat_map(|op| match *op {
            BatchOp::Link(a, b) => [Some(a), Some(b)],
            _ => [None, None],
        })
        .flatten()
        .map(|node| (node, pushes.get(&node).copied().unwrap_or(0)))
        .collect()
}

/// Bytes of a hash set's table.
pub(crate) fn set_bytes<K>(set: &FxHashSet<K>) -> u64 {
    crate::memory::table_bytes(set.capacity(), size_of::<K>())
}

/// Peak growth of a hash set that receives `inserts` new keys.
pub(crate) fn set_growth<K>(set: &FxHashSet<K>, inserts: usize) -> u64 {
    let need = set.len().saturating_add(inserts);
    if inserts == 0 || need <= set.capacity() {
        return 0;
    }
    crate::memory::table_bytes(need.max(set.capacity().saturating_add(1)), size_of::<K>())
}

/// Predicts the outcomes of `add_node`, `link` and `cut` on a graph that does
/// not change meanwhile. New in 1.9, Experimental.
///
/// Every method takes the same, unchanged graph. Its answer is the one the
/// graph would give after the operations planned before it. Applying the
/// planned operations in the same order then gives the predicted outcomes,
/// errors included. A refused operation changes nothing, in the plan as in
/// the graph. Each prediction takes expected `O(1)` time, plus the graph's
/// own edge lookup.
///
/// # Examples
///
/// ```
/// use knotrel_core::{BatchPlanner, ConnectivityGraph, EngineConfig};
/// let mut graph = ConnectivityGraph::new(EngineConfig::ClusterForest);
/// graph.link(1, 2)?;
///
/// let mut plan = BatchPlanner::default();
/// assert_eq!(plan.cut(&graph, 1, 2), Ok(true));
/// assert_eq!(plan.link(&graph, 1, 2), Ok(true)); // after the planned cut
/// assert!(graph.connected(1, 2)?); // the graph is unchanged
///
/// assert_eq!(graph.cut(1, 2), Ok(true));
/// assert_eq!(graph.link(1, 2), Ok(true));
/// # Ok::<(), knotrel_core::GraphError>(())
/// ```
#[derive(Default)]
pub struct BatchPlanner {
    /// Nodes registered by the plan.
    nodes: FxHashSet<NodeId>,
    /// Whether each edge the plan changed is present, by ordered endpoints.
    edges: FxHashMap<(NodeId, NodeId), bool>,
    added: usize,
    removed: usize,
    shape: GroupShape,
}

impl std::fmt::Debug for BatchPlanner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BatchPlanner")
            .field("new_nodes", &self.nodes.len())
            .field("added_edges", &self.added)
            .field("removed_edges", &self.removed)
            .finish_non_exhaustive()
    }
}

impl BatchPlanner {
    /// Forgets every planned operation and keeps the tables for the next plan.
    pub fn clear(&mut self) {
        self.nodes.clear();
        self.edges.clear();
        (self.added, self.removed) = (0, 0);
        self.shape.clear();
    }

    /// Heap bytes of the planner's own tables, estimated from their capacity.
    #[must_use]
    pub fn allocated_bytes(&self) -> u64 {
        set_bytes(&self.nodes)
            .saturating_add(map_bytes(&self.edges))
            .saturating_add(self.shape.allocated_bytes())
    }

    /// Upper bound of the growth that planning `ops` next and applying them
    /// after the earlier batches of the plan would cause: the planner's own
    /// tables plus the graph's [`allocated_bytes`](ConnectivityGraph::allocated_bytes).
    /// The bounds of all batches together cover the whole plan, and a table
    /// that grows once for several batches is counted once. Call it before
    /// the operations are planned, for every batch or for none.
    /// O(`ops`) expected time.
    ///
    /// [`GrowthBound::may_exceed`] has the meaning of
    /// [`ConnectivityGraph::growth_bound`]. Lifecycle operations cannot be
    /// planned and are not counted.
    #[must_use]
    pub fn growth(&mut self, graph: &impl Plannable, ops: &[BatchOp]) -> GrowthBound {
        let own = set_growth(&self.nodes, ops.len().saturating_mul(2))
            .saturating_add(map_growth(&self.edges, ops.len()))
            .saturating_add(self.shape.growth(ops.len()));
        let mut bound = graph.extend(&mut self.shape, ops);
        bound.add(own);
        bound
    }

    fn knows_node(&self, graph: &impl Plannable, node: NodeId) -> bool {
        self.nodes.contains(&node) || graph.has_node(node)
    }

    fn knows_edge(&self, graph: &impl Plannable, key: (NodeId, NodeId)) -> bool {
        self.edges
            .get(&key)
            .copied()
            .unwrap_or_else(|| graph.has_edge(key.0, key.1))
    }

    /// Plans [`ConnectivityGraph::add_node`].
    ///
    /// # Errors
    ///
    /// The error the graph would return.
    pub fn add_node(&mut self, graph: &impl Plannable, node: NodeId) -> Result<bool, GraphError> {
        if self.knows_node(graph, node) {
            return Ok(false);
        }
        let view = graph.view();
        for limit in [view.limits.max_nodes, view.engine_cap]
            .into_iter()
            .flatten()
        {
            if view.nodes + self.nodes.len() >= limit {
                return Err(GraphError::NodeLimitExceeded { limit });
            }
        }
        self.nodes.insert(node);
        Ok(true)
    }

    /// Plans [`ConnectivityGraph::link`].
    ///
    /// # Errors
    ///
    /// The error the graph would return.
    pub fn link(
        &mut self,
        graph: &impl Plannable,
        source: NodeId,
        target: NodeId,
    ) -> Result<bool, GraphError> {
        GraphError::check_distinct(source, target)?;
        let view = graph.view();
        let missing = [source, target].map(|node| !self.knows_node(graph, node));
        let missing_count = usize::from(missing[0]) + usize::from(missing[1]);
        let nodes = view.nodes + self.nodes.len();
        let edges = view.edges + self.added - self.removed;
        let key = BatchShape::key(source, target);
        let exists = missing_count == 0 && self.knows_edge(graph, key);
        let cap = GraphLimits {
            max_nodes: view.engine_cap,
            max_edges: view.engine_cap,
        };
        // The configured limits are checked in full before the engine's.
        for limits in [view.limits, cap] {
            if let Some(limit) = limits.max_nodes
                && missing_count > limit.saturating_sub(nodes)
            {
                return Err(GraphError::NodeLimitExceeded { limit });
            }
            if exists {
                return Ok(false);
            }
            if let Some(limit) = limits.max_edges
                && edges >= limit
            {
                return Err(GraphError::EdgeLimitExceeded { limit });
            }
        }
        for (node, missing) in [source, target].into_iter().zip(missing) {
            if missing {
                self.nodes.insert(node);
            }
        }
        self.edges.insert(key, true);
        self.added += 1;
        Ok(true)
    }

    /// Plans [`ConnectivityGraph::cut`].
    ///
    /// # Errors
    ///
    /// The error the graph would return.
    pub fn cut(
        &mut self,
        graph: &impl Plannable,
        source: NodeId,
        target: NodeId,
    ) -> Result<bool, GraphError> {
        GraphError::check_distinct(source, target)?;
        let key = BatchShape::key(source, target);
        if !self.knows_edge(graph, key) {
            return Ok(false);
        }
        self.edges.insert(key, false);
        self.removed += 1;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ENGINES: [EngineConfig; 4] = [
        EngineConfig::CompactBfs,
        EngineConfig::EulerTour,
        EngineConfig::Hdt,
        EngineConfig::ClusterForest,
    ];

    /// SplitMix64.
    struct Random(u64);

    impl Random {
        fn below(&mut self, bound: u64) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            (z ^ (z >> 31)) % bound
        }

        /// Up to `most` operations on `ids` nodes, self-loops included.
        fn ops(&mut self, most: u64, ids: u64) -> Vec<BatchOp> {
            (0..=self.below(most))
                .map(|_| {
                    let (a, b) = (self.below(ids), self.below(ids));
                    match self.below(10) {
                        0 => BatchOp::AddNode(a),
                        1..=5 => BatchOp::Link(a, b),
                        _ => BatchOp::Cut(a, b),
                    }
                })
                .collect()
        }
    }

    fn plan(
        planner: &mut BatchPlanner,
        graph: &impl Plannable,
        op: BatchOp,
    ) -> Result<bool, GraphError> {
        match op {
            BatchOp::AddNode(node) => planner.add_node(graph, node),
            BatchOp::Link(a, b) => planner.link(graph, a, b),
            BatchOp::Cut(a, b) => planner.cut(graph, a, b),
            _ => unreachable!("not planned"),
        }
    }

    fn apply(graph: &mut ConnectivityGraph, op: BatchOp) -> Result<bool, GraphError> {
        match op {
            BatchOp::AddNode(node) => graph.add_node(node),
            BatchOp::Link(a, b) => graph.link(a, b),
            BatchOp::Cut(a, b) => graph.cut(a, b),
            _ => unreachable!("not planned"),
        }
    }

    fn apply_lifecycle(graph: &mut LifecycleGraph, op: BatchOp) -> Result<bool, GraphError> {
        match op {
            BatchOp::AddNode(node) => graph.add_node(node),
            BatchOp::Link(a, b) => graph.link(a, b),
            BatchOp::Cut(a, b) => graph.cut(a, b),
            _ => unreachable!("not planned"),
        }
    }

    fn some_limits(random: &mut Random) -> GraphLimits {
        let mut limit = |most| (random.below(2) == 0).then(|| random.below(most) as usize);
        GraphLimits {
            max_nodes: limit(12),
            max_edges: limit(16),
        }
    }

    #[test]
    fn plans_equal_what_every_engine_answers() {
        for engine in ENGINES {
            for seed in 0..400 {
                let mut random = Random(seed);
                let limits = some_limits(&mut random);
                let mut graph = ConnectivityGraph::with_limits(engine, limits);
                let mut planner = BatchPlanner::default();
                for _ in 0..12 {
                    let ops = random.ops(20, 10);
                    planner.clear();
                    let planned: Vec<_> = ops
                        .iter()
                        .map(|&op| plan(&mut planner, &graph, op))
                        .collect();
                    let applied: Vec<_> = ops.iter().map(|&op| apply(&mut graph, op)).collect();
                    assert_eq!(planned, applied, "{engine:?} {seed} {limits:?} {ops:?}");
                }
            }
        }
    }

    #[test]
    fn plans_equal_what_lifecycle_graphs_answer() {
        for engine in ENGINES {
            for seed in 0..400 {
                let mut random = Random(seed);
                let limits = some_limits(&mut random);
                let Ok(mut graph) = LifecycleGraph::with_limits(engine, limits) else {
                    continue;
                };
                for _ in 0..12 {
                    let ops = random.ops(20, 10);
                    let mut planner = BatchPlanner::default();
                    let planned: Vec<_> = ops
                        .iter()
                        .map(|&op| plan(&mut planner, &graph, op))
                        .collect();
                    let applied: Vec<_> = ops
                        .iter()
                        .map(|&op| apply_lifecycle(&mut graph, op))
                        .collect();
                    assert_eq!(planned, applied, "{engine:?} {seed} {limits:?} {ops:?}");
                    // Disabled edges and inactive nodes stay registered.
                    let (a, b) = (random.below(10), random.below(10));
                    let _ = graph.set_node_active(a, random.below(2) == 0);
                    let _ = graph.set_edge_enabled(a, b, random.below(2) == 0);
                    if random.below(4) == 0 {
                        let _ = graph.remove_node(b);
                    }
                }
            }
        }
    }

    /// The engine's own element limit, lowered so that small graphs reach it.
    #[test]
    fn plans_equal_the_engine_at_its_own_limit() {
        for cap in [3, 5, 9] {
            crate::cluster_forest::with_max_elements(cap, || {
                for seed in 0..200 {
                    let mut random = Random(seed);
                    let limits = some_limits(&mut random);
                    let mut graph =
                        ConnectivityGraph::with_limits(EngineConfig::ClusterForest, limits);
                    for _ in 0..20 {
                        let ops = random.ops(8, 9);
                        let mut planner = BatchPlanner::default();
                        let planned: Vec<_> = ops
                            .iter()
                            .map(|&op| plan(&mut planner, &graph, op))
                            .collect();
                        let applied: Vec<_> = ops.iter().map(|&op| apply(&mut graph, op)).collect();
                        assert_eq!(planned, applied, "{cap} {seed} {limits:?} {ops:?}");
                    }
                }
            });
        }
    }

    /// The batches' bounds cover the group's real growth, and add up to the
    /// bound of the whole group (plus the planner's own tables).
    #[test]
    fn growth_bounds_of_a_group_add_up_and_cover_it() {
        for engine in ENGINES {
            for seed in 0..60 {
                let mut random = Random(seed);
                let mut plain = ConnectivityGraph::new(engine);
                let mut lifecycle = LifecycleGraph::new(engine).ok();
                for _ in 0..10 {
                    let batches: Vec<_> =
                        (0..=random.below(6)).map(|_| random.ops(60, 400)).collect();
                    let all: Vec<BatchOp> = batches.concat();
                    // A second planner with the same tables gives their part.
                    let (mut group, mut own) = (BatchPlanner::default(), 0);
                    let mut bound = 0;
                    let mut open = false;
                    for ops in &batches {
                        let tables = group.allocated_bytes();
                        let growth = group.growth(&plain, ops);
                        bound += growth.bytes();
                        open |= growth.may_exceed();
                        own += group.allocated_bytes() - tables;
                    }
                    let whole = plain.growth_bound(&all);
                    assert!(bound >= whole.bytes() + own, "{engine:?} {seed}");
                    assert_eq!(open, whole.may_exceed(), "{engine:?} {seed}");
                    let before = plain.allocated_bytes();
                    for &op in &all {
                        let _ = apply(&mut plain, op);
                    }
                    if !open {
                        assert!(plain.allocated_bytes() <= before + bound);
                    }
                    if let Some(graph) = &mut lifecycle {
                        let mut group = BatchPlanner::default();
                        let bound: u64 = batches
                            .iter()
                            .map(|ops| group.growth(graph, ops).bytes())
                            .sum();
                        assert!(
                            bound >= graph.growth_bound(&all).bytes(),
                            "{engine:?} {seed}"
                        );
                        for &op in &all {
                            let _ = apply_lifecycle(graph, op);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn a_cleared_planner_forgets_its_plan_and_keeps_its_tables() {
        let graph = ConnectivityGraph::new(EngineConfig::CompactBfs);
        let mut planner = BatchPlanner::default();
        assert_eq!(planner.link(&graph, 1, 2), Ok(true));
        assert_eq!(planner.link(&graph, 2, 1), Ok(false));
        assert!(format!("{planner:?}").contains("added_edges: 1"));
        let bytes = planner.allocated_bytes();
        assert!(bytes > 0);
        planner.clear();
        assert_eq!(planner.allocated_bytes(), bytes);
        assert_eq!(planner.cut(&graph, 1, 2), Ok(false));
        // The tables are warm: the same batch needs no more of them.
        assert_eq!(planner.growth(&graph, &[]).bytes(), 0);
    }
}
