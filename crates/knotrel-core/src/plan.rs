//! Research prototype (ADR 0049, not accepted): predicts the outcome of
//! `add_node`, `link` and `cut` without changing the graph.
//!
//! An outcome depends only on which nodes and edges are registered, on their
//! counts and on the limits. A [`PlanOverlay`] records what earlier planned
//! operations changed, so a sequence of operations is planned on a shared
//! reference and applied later, unchanged, with the same outcomes.

use rustc_hash::{FxHashMap, FxHashSet};

use crate::{ConnectivityGraph, EngineConfig, GraphError, GraphLimits, LifecycleGraph, NodeId};

/// What the planner reads of a graph.
pub trait PlanBase {
    /// Whether the planner predicts this graph's engine.
    fn plannable(&self) -> bool;
    /// Whether `node` is registered.
    fn has_node(&self, node: NodeId) -> bool;
    /// Whether the edge is registered.
    fn has_edge(&self, source: NodeId, target: NodeId) -> bool;
    /// Registered nodes and edges.
    fn counts(&self) -> (usize, usize);
    /// The limits checked first.
    fn enforced(&self) -> GraphLimits;
    /// The engine's own element limit, checked after the limits.
    fn engine_cap(&self) -> Option<usize>;
}

/// Whether the prototype plans for `engine`.
fn supported(engine: EngineConfig) -> bool {
    matches!(
        engine,
        EngineConfig::ClusterForest | EngineConfig::CompactBfs
    )
}

impl PlanBase for ConnectivityGraph {
    fn plannable(&self) -> bool {
        supported(self.engine())
    }
    fn has_node(&self, node: NodeId) -> bool {
        self.contains_node(node)
    }
    fn has_edge(&self, source: NodeId, target: NodeId) -> bool {
        self.contains_edge(source, target)
    }
    fn counts(&self) -> (usize, usize) {
        (self.node_count(), self.edge_count())
    }
    fn enforced(&self) -> GraphLimits {
        self.limits()
    }
    fn engine_cap(&self) -> Option<usize> {
        (self.engine() == EngineConfig::ClusterForest).then(crate::cluster_forest::max_elements)
    }
}

impl PlanBase for LifecycleGraph {
    fn plannable(&self) -> bool {
        supported(self.engine())
    }
    fn has_node(&self, node: NodeId) -> bool {
        self.node_active(node).is_some()
    }
    fn has_edge(&self, source: NodeId, target: NodeId) -> bool {
        self.edge_state(source, target).is_some()
    }
    fn counts(&self) -> (usize, usize) {
        (self.node_count(), self.edge_count())
    }
    fn enforced(&self) -> GraphLimits {
        self.catalog_limits()
    }
    fn engine_cap(&self) -> Option<usize> {
        // The catalog's limits already include the engine's.
        None
    }
}

/// The changes of the operations planned so far.
#[derive(Debug, Default)]
pub struct PlanOverlay {
    nodes: FxHashSet<NodeId>,
    /// Whether each edge touched so far is present, by ordered endpoints.
    edges: FxHashMap<(NodeId, NodeId), bool>,
    added: usize,
    removed: usize,
}

impl PlanOverlay {
    /// Forgets every change and keeps the tables.
    pub fn clear(&mut self) {
        self.nodes.clear();
        self.edges.clear();
        (self.added, self.removed) = (0, 0);
    }

    /// Heap bytes of the overlay's tables, estimated from their capacity.
    #[must_use]
    pub fn allocated_bytes(&self) -> usize {
        // hashbrown: one control byte per bucket and a 7/8 load factor.
        let table = |capacity: usize, entry: usize| capacity.div_ceil(7) * 8 * (entry + 1);
        table(self.nodes.capacity(), 8) + table(self.edges.capacity(), 24)
    }

    fn knows_node(&self, graph: &impl PlanBase, node: NodeId) -> bool {
        self.nodes.contains(&node) || graph.has_node(node)
    }

    fn knows_edge(&self, graph: &impl PlanBase, key: (NodeId, NodeId)) -> bool {
        self.edges
            .get(&key)
            .copied()
            .unwrap_or_else(|| graph.has_edge(key.0, key.1))
    }

    fn node_count(&self, graph: &impl PlanBase) -> usize {
        graph.counts().0 + self.nodes.len()
    }

    fn edge_count(&self, graph: &impl PlanBase) -> usize {
        graph.counts().1 + self.added - self.removed
    }

    /// Predicts `add_node`.
    ///
    /// # Errors
    ///
    /// The error the graph would return.
    pub fn add_node(&mut self, graph: &impl PlanBase, node: NodeId) -> Result<bool, GraphError> {
        if self.knows_node(graph, node) {
            return Ok(false);
        }
        let count = self.node_count(graph);
        for limit in [graph.enforced().max_nodes, graph.engine_cap()]
            .into_iter()
            .flatten()
        {
            if count >= limit {
                return Err(GraphError::NodeLimitExceeded { limit });
            }
        }
        self.nodes.insert(node);
        Ok(true)
    }

    /// Predicts `link`.
    ///
    /// # Errors
    ///
    /// The error the graph would return.
    pub fn link(
        &mut self,
        graph: &impl PlanBase,
        source: NodeId,
        target: NodeId,
    ) -> Result<bool, GraphError> {
        GraphError::check_distinct(source, target)?;
        let missing = [source, target].map(|node| !self.knows_node(graph, node));
        let missing_count = usize::from(missing[0]) + usize::from(missing[1]);
        let nodes = self.node_count(graph);
        let edges = self.edge_count(graph);
        let key = (source.min(target), source.max(target));
        let exists = missing_count == 0 && self.knows_edge(graph, key);
        let limits = graph.enforced();
        let cap = GraphLimits {
            max_nodes: graph.engine_cap(),
            max_edges: graph.engine_cap(),
        };
        // The configured limits are checked in full before the engine's.
        for limits in [limits, cap] {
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

    /// Predicts `cut`.
    ///
    /// # Errors
    ///
    /// The error the graph would return.
    pub fn cut(
        &mut self,
        graph: &impl PlanBase,
        source: NodeId,
        target: NodeId,
    ) -> Result<bool, GraphError> {
        GraphError::check_distinct(source, target)?;
        let key = (source.min(target), source.max(target));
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

    /// The engine's own element limit, lowered so that small graphs reach
    /// it, below, at and above the configured limits.
    #[test]
    fn the_engine_cap_is_predicted_with_and_without_limits() {
        for cap in [3, 5, 9] {
            crate::cluster_forest::with_max_elements(cap, || {
                for limits in 0..16_u64 {
                    let limits = GraphLimits {
                        max_nodes: (limits & 3 != 0).then(|| (limits & 3) as usize * 3),
                        max_edges: (limits >> 2 != 0).then(|| (limits >> 2) as usize * 3),
                    };
                    let mut graph =
                        ConnectivityGraph::with_limits(EngineConfig::ClusterForest, limits);
                    let mut state = 455 + cap as u64;
                    for _ in 0..300 {
                        let mut overlay = PlanOverlay::default();
                        let ops: Vec<_> = (0..7)
                            .map(|_| {
                                state = state
                                    .wrapping_mul(6_364_136_223_846_793_005)
                                    .wrapping_add(1_442_695_040_888_963_407);
                                (state >> 60, (state >> 50) % 9, (state >> 40) % 9)
                            })
                            .collect();
                        let planned: Vec<_> = ops
                            .iter()
                            .map(|&(kind, a, b)| match kind {
                                0..=1 => overlay.add_node(&graph, a),
                                2..=6 => overlay.cut(&graph, a, b),
                                _ => overlay.link(&graph, a, b),
                            })
                            .collect();
                        for (&(kind, a, b), planned) in ops.iter().zip(planned) {
                            let applied = match kind {
                                0..=1 => graph.add_node(a),
                                2..=6 => graph.cut(a, b),
                                _ => graph.link(a, b),
                            };
                            assert_eq!(planned, applied, "cap {cap} {limits:?} {kind} {a} {b}");
                        }
                    }
                }
            });
        }
    }
}
