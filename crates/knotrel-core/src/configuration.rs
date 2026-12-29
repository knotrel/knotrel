//! Explicit engine selection, independent of any transport or environment.

use crate::{
    BatchOp, ForestGraph, Graph, GraphError, GrowthBound, HdtGraph, NodeId,
    cluster_forest::ClusterForestGraph,
};
use rustc_hash::{FxHashMap, FxHashSet};

/// Immutable cardinality ceilings for one graph instance.
///
/// `None` is unlimited (the default); zero forbids new entries. Cuts retain
/// vertices. These limits do not bound allocator capacity or resident memory.
/// Enforced by [`ConnectivityGraph`]; raw algorithm types remain unlimited.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GraphLimits {
    /// Maximum registered vertices, including isolated vertices.
    pub max_nodes: Option<usize>,
    /// Maximum live undirected edges.
    pub max_edges: Option<usize>,
}

/// The implementation chosen when creating a graph.
///
/// Selection is immutable for the lifetime of a [`ConnectivityGraph`].
/// No automatic switching or answer cache is introduced by this configuration.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum EngineConfig {
    /// Compact adjacency with a fresh BFS for each connectivity query.
    #[default]
    CompactBfs,
    /// Euler-tour forest with candidate-pruned replacement search: a stable
    /// interface for an experimental engine.
    ///
    /// This is not HDT and does not provide polylogarithmic update bounds.
    /// The variant, its selector `"ett"` ([`EngineConfig::as_str`]) and the
    /// [`ForestGraph`] API stay compatible across 1.x, like
    /// [`EngineConfig::Hdt`]: they are removed or renamed only after a
    /// deprecation and in a major release, and `#[non_exhaustive]` on this
    /// enum does not authorize removing them. "Experimental" qualifies only the
    /// engine's performance, maturity and usage recommendation
    /// ([`EngineConfig::is_experimental`] returns `true`).
    EulerTour,
    /// Deterministic HDT with level-based replacement search: a stable
    /// interface for an experimental engine.
    ///
    /// The variant, its selector `"hdt"` ([`EngineConfig::as_str`]) and the
    /// [`HdtGraph`] API stay compatible across 1.x: they are removed or
    /// renamed only after a deprecation and in a major release, and
    /// `#[non_exhaustive]` on this enum does not authorize removing them.
    /// "Experimental" qualifies only the engine's performance, maturity and
    /// usage recommendation ([`EngineConfig::is_experimental`] returns `true`):
    /// it carries no performance, latency or memory promise, lifecycle support
    /// is not available, and [`EngineConfig::CompactBfs`] remains the default.
    Hdt,
    /// Cluster forest (Wulff-Nilsen, SODA 2013, §3, with the path compression
    /// of De Man et al., PVLDB 2025, §4): a stable interface for an
    /// experimental engine, new in 1.1.
    ///
    /// The variant and its selector `"cluster-forest"`
    /// ([`EngineConfig::as_str`]) stay compatible across 1.x like
    /// [`EngineConfig::EulerTour`] and [`EngineConfig::Hdt`]: they are
    /// removed or renamed only after a deprecation and in a major release,
    /// and `#[non_exhaustive]` on this enum does not authorize removing them.
    /// "Experimental" qualifies only the engine's performance, maturity and
    /// usage recommendation ([`EngineConfig::is_experimental`] returns
    /// `true`): it carries no performance, latency or memory promise, and
    /// [`EngineConfig::CompactBfs`] remains the default. The backend type
    /// itself is internal: use the engine through [`ConnectivityGraph`] or
    /// [`crate::LifecycleGraph`], which supports it.
    ///
    /// Updates are `O(log² N)` amortized by this project's derivation for
    /// this variant (ADR 0014), not by a published theorem; queries walk to
    /// the roots in `O(log N)`. It accepts at most 2²⁸ vertices and 2²⁸ edges
    /// and reports more as [`GraphError::NodeLimitExceeded`] or
    /// [`GraphError::EdgeLimitExceeded`] carrying that limit (or the
    /// configured [`GraphLimits`] value, when lower). Under
    /// [`crate::LifecycleGraph`] the enforced limits are 2²⁷ − 512 nodes and
    /// 2²⁸ edges, leaving room for retired slots. Through
    /// [`ConnectivityGraph`] the configured limits are checked first (node
    /// before edge), then the engine's capacity: at that capacity a
    /// configured edge limit can therefore be reported before the engine's
    /// node capacity.
    ClusterForest,
}

impl EngineConfig {
    /// Returns the stable external selector for this engine.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CompactBfs => "compact-bfs",
            Self::EulerTour => "ett",
            Self::Hdt => "hdt",
            Self::ClusterForest => "cluster-forest",
        }
    }

    /// Whether this engine is qualified as experimental: its performance,
    /// maturity and usage recommendation carry no promise, although its
    /// public interface may be stable.
    ///
    /// Returns `false` for [`EngineConfig::CompactBfs`] and `true` for
    /// [`EngineConfig::EulerTour`], [`EngineConfig::Hdt`] and
    /// [`EngineConfig::ClusterForest`] in this release. The value for the
    /// experimental engines may stay `true` for the whole 1.x
    /// series; it becomes `false` only when an engine is promoted, in a minor
    /// release that records it in the release notes, and it never changes
    /// from `false` to `true` for an existing engine. The value says nothing about the interface's
    /// stability class: both variants are stable interfaces either way. The
    /// server reports the same value as the `experimental` field of
    /// `GET /v1/info`.
    ///
    /// # Examples
    ///
    /// ```
    /// use knotrel_core::EngineConfig;
    ///
    /// assert!(!EngineConfig::CompactBfs.is_experimental());
    /// assert!(EngineConfig::EulerTour.is_experimental());
    /// assert!(EngineConfig::Hdt.is_experimental());
    /// assert!(EngineConfig::ClusterForest.is_experimental());
    /// assert_eq!(EngineConfig::Hdt.as_str(), "hdt");
    /// assert_eq!(EngineConfig::ClusterForest.as_str(), "cluster-forest");
    /// ```
    pub fn is_experimental(self) -> bool {
        matches!(self, Self::EulerTour | Self::Hdt | Self::ClusterForest)
    }
}

/// An owned graph with an explicitly selected, immutable implementation.
///
/// All engines preserve the [`Graph`] operation contract, including growing
/// `u64` IDs and retained vertices after cuts. This wrapper adds constant-time
/// enum dispatch; operation costs are those of [`Graph`], [`ForestGraph`], [`HdtGraph`]
/// or the internal cluster forest ([`EngineConfig::ClusterForest`]).
/// It reads no environment variables or files and performs no internal locking.
///
/// ```
/// use knotrel_core::{ConnectivityGraph, EngineConfig};
/// let mut graph = ConnectivityGraph::new(EngineConfig::EulerTour);
/// graph.link(1, u64::MAX)?;
/// assert!(graph.connected(1, u64::MAX)?);
/// # Ok::<(), knotrel_core::GraphError>(())
/// ```
#[derive(Debug)]
pub struct ConnectivityGraph {
    backend: Backend,
    limits: GraphLimits,
}

#[derive(Debug)]
enum Backend {
    Compact(Graph),
    EulerTour(ForestGraph),
    Hdt(HdtGraph),
    /// Boxed: the backend keeps reusable search buffers inline.
    ClusterForest(Box<ClusterForestGraph>),
}

impl Default for ConnectivityGraph {
    fn default() -> Self {
        Self::new(EngineConfig::default())
    }
}

impl From<Graph> for ConnectivityGraph {
    /// Takes ownership without rebuilding or losing existing graph state.
    fn from(graph: Graph) -> Self {
        Self {
            backend: Backend::Compact(graph),
            limits: GraphLimits::default(),
        }
    }
}

impl ConnectivityGraph {
    /// Creates an empty graph. Every typed configuration is supported.
    pub fn new(config: EngineConfig) -> Self {
        Self::with_limits(config, GraphLimits::default())
    }

    /// Creates an empty graph with immutable cardinality ceilings.
    pub fn with_limits(config: EngineConfig, limits: GraphLimits) -> Self {
        Self {
            limits,
            backend: match config {
                EngineConfig::CompactBfs => Backend::Compact(Graph::new()),
                EngineConfig::EulerTour => Backend::EulerTour(ForestGraph::new()),
                EngineConfig::Hdt => Backend::Hdt(HdtGraph::new()),
                EngineConfig::ClusterForest => {
                    Backend::ClusterForest(Box::new(ClusterForestGraph::new()))
                }
            },
        }
    }

    /// Builds an owned graph by registering `nodes`, then inserting `edges`,
    /// in the supplied order using [`Self::add_node`] and [`Self::link`].
    /// [`EngineConfig::ClusterForest`] builds the same graph in one pass,
    /// which is several times faster, with the same errors.
    ///
    /// Duplicate nodes and duplicate/reversed edges are no-ops, including at
    /// capacity. Edges create missing endpoints; `nodes` is not a closed universe.
    /// Empty inputs, isolated vertices and disconnected components are valid.
    /// The returned graph supports the same subsequent dynamic operations and
    /// retains the selected engine and limits.
    ///
    /// Construction is atomic with respect to publication: on error the local
    /// graph is dropped, not returned partially built. This is not an in-place
    /// batch or snapshot restore, and returns no per-item change flags.
    ///
    /// Work and allocation behavior are those of the ordered incremental calls;
    /// the constructor adds O(nodes.len() + edges.len()) iteration overhead and
    /// O(1) auxiliary space. It does not reserve, sort or stage the input.
    /// No performance improvement is promised.
    ///
    /// # Errors
    ///
    /// Returns the first [`GraphError`] from the ordered calls: all explicit
    /// nodes precede every edge; each edge checks self-loop, node limit, then
    /// edge limit. Later invalid input is not inspected ahead of that error.
    /// Limits bound cardinality, not memory. As with incremental construction,
    /// allocation failure is not a recoverable `GraphError`; collection capacity
    /// overflow may panic and memory exhaustion may abort.
    ///
    /// ```
    /// use knotrel_core::{ConnectivityGraph, EngineConfig, GraphLimits};
    /// let mut graph = ConnectivityGraph::try_from_edges(
    ///     EngineConfig::EulerTour,
    ///     GraphLimits::default(),
    ///     &[99, 99],
    ///     &[(1, 2), (2, 1), (2, 3)],
    /// )?;
    /// assert_eq!(graph.node_count(), 4);
    /// assert_eq!(graph.edge_count(), 2);
    /// assert!(graph.connected(1, 3)?);
    /// assert!(!graph.connected(99, 1)?);
    /// assert!(graph.cut(2, 3)?);
    /// assert!(!graph.connected(1, 3)?);
    /// # Ok::<(), knotrel_core::GraphError>(())
    /// ```
    pub fn try_from_edges(
        engine: EngineConfig,
        limits: GraphLimits,
        nodes: &[NodeId],
        edges: &[(NodeId, NodeId)],
    ) -> Result<Self, GraphError> {
        if engine == EngineConfig::ClusterForest
            && let Some(graph) = ClusterForestGraph::from_edges(limits, nodes, edges)
        {
            return Ok(Self {
                limits,
                backend: Backend::ClusterForest(Box::new(graph)),
            });
        }
        let mut graph = Self::with_limits(engine, limits);
        for &node in nodes {
            graph.add_node(node)?;
        }
        for &(source, target) in edges {
            graph.link(source, target)?;
        }
        Ok(graph)
    }

    /// Returns the immutable limits configured for this instance, as passed
    /// at construction.
    ///
    /// They are the enforced limits for every engine except
    /// [`EngineConfig::ClusterForest`], whose own capacity (2²⁸ vertices and
    /// 2²⁸ edges) also applies: when it is lower, the error carries the
    /// capacity instead of the configured value, which this method still
    /// returns.
    pub fn limits(&self) -> GraphLimits {
        self.limits
    }

    /// Returns the engine that actually owns this graph's state.
    pub fn engine(&self) -> EngineConfig {
        match &self.backend {
            Backend::Compact(_) => EngineConfig::CompactBfs,
            Backend::EulerTour(_) => EngineConfig::EulerTour,
            Backend::Hdt(_) => EngineConfig::Hdt,
            Backend::ClusterForest(_) => EngineConfig::ClusterForest,
        }
    }

    /// Estimated heap bytes of the containers this graph's engine owns
    /// (ADR 0023): ID maps, adjacency or forest arenas, edge records,
    /// incidence sets, the optional node index and, for `cluster-forest`,
    /// the boxed engine and the search scratch it keeps between calls.
    ///
    /// Vectors count at their capacity, hash tables by their bucket count,
    /// and B-tree sets by a bound derived from the standard library's node
    /// layout. Allocator overhead, the inline size of this value,
    /// per-thread query scratch and a caller's [`BfsWorkspace`](crate::BfsWorkspace)
    /// are not counted. It is an estimate for memory budgets, not a
    /// measurement of the process's memory, and values may change between
    /// releases.
    ///
    /// O(1), except `hdt`: O(levels), at most `⌈log₂ V⌉ + 1`. No traversal.
    ///
    /// ```
    /// use knotrel_core::{ConnectivityGraph, EngineConfig};
    /// let mut graph = ConnectivityGraph::new(EngineConfig::CompactBfs);
    /// let empty = graph.allocated_bytes();
    /// graph.link(1, 2)?;
    /// assert!(graph.allocated_bytes() > empty);
    /// # Ok::<(), knotrel_core::GraphError>(())
    /// ```
    #[must_use]
    pub fn allocated_bytes(&self) -> u64 {
        match &self.backend {
            Backend::Compact(graph) => graph.allocated_bytes(),
            Backend::EulerTour(graph) => graph.allocated_bytes(),
            Backend::Hdt(graph) => graph.allocated_bytes(),
            Backend::ClusterForest(graph) => graph
                .allocated_bytes()
                .saturating_add(size_of::<ClusterForestGraph>() as u64),
        }
    }

    /// Upper bound of the growth of [`allocated_bytes`](Self::allocated_bytes)
    /// that applying `ops` in order would cause (ADR 0023, decision 2),
    /// computed without changing the graph.
    ///
    /// [`GrowthBound::bytes`] counts new nodes and edges, and any reallocation
    /// they trigger at its peak, old and new buffers together.
    /// [`GrowthBound::may_exceed`] is set when the batch can grow beyond it:
    /// - `hdt`: any cut that may remove an edge, because a cut promotes edges
    ///   to higher levels and links its replacement into every lower level;
    /// - `cluster-forest`: any cut that may remove an edge (its repair
    ///   re-attaches edges and splits or merges clusters), and any link,
    ///   whose search scratch may outgrow its largest earlier size;
    /// - any lifecycle operation ([`BatchOp::SetNodeActive`],
    ///   [`BatchOp::SetEdgeEnabled`], [`BatchOp::RemoveNode`]), which this
    ///   type does not support.
    ///
    /// A `compact-bfs` cut never grows the graph, and an `ett` cut adds at
    /// most two free-list entries, which the bound covers. Operations that
    /// turn out to be no-ops, such as a duplicate link, can only make the
    /// bound larger than needed. O(ops) expected time.
    ///
    /// ```
    /// use knotrel_core::{BatchOp, ConnectivityGraph, EngineConfig};
    /// let mut graph = ConnectivityGraph::new(EngineConfig::Hdt);
    /// graph.link(1, 2)?;
    /// let link = graph.growth_bound(&[BatchOp::Link(2, 3)]);
    /// assert!(link.bytes() > 0 && !link.may_exceed());
    /// let cut = graph.growth_bound(&[BatchOp::Cut(1, 2)]);
    /// assert!(cut.may_exceed());
    /// # Ok::<(), knotrel_core::GraphError>(())
    /// ```
    #[must_use]
    pub fn growth_bound<'a>(&self, ops: impl IntoIterator<Item = &'a BatchOp>) -> GrowthBound {
        let mut batch = BatchShape::default();
        for op in ops {
            batch.record(self, op);
        }
        let mut bound = GrowthBound::NONE;
        bound.add(self.shape_bytes(batch.counts(), batch.pushes.iter().map(|(&n, &k)| (n, k))));
        if batch.lifecycle || self.opens(batch.links, batch.cuts) {
            bound.open();
        }
        bound
    }

    /// The bound's bytes for `new_nodes` registrations, `links` insertions,
    /// `cuts` removals and `pushes` adjacency insertions per vertex. The part
    /// of the pushes is a sum over the vertices.
    fn shape_bytes(
        &self,
        (new_nodes, links, cuts): (usize, usize, usize),
        pushes: impl Iterator<Item = (NodeId, usize)>,
    ) -> u64 {
        match &self.backend {
            Backend::Compact(graph) => graph.growth(new_nodes, pushes),
            Backend::EulerTour(graph) => graph.growth(new_nodes, links, cuts),
            Backend::Hdt(graph) => graph.growth(new_nodes, links),
            Backend::ClusterForest(graph) => graph.growth(new_nodes, links, pushes),
        }
    }

    /// Whether so many links and cuts can grow the engine beyond the bound.
    fn opens(&self, links: usize, cuts: usize) -> bool {
        match &self.backend {
            Backend::Compact(_) | Backend::EulerTour(_) => false,
            Backend::Hdt(_) => cuts > 0,
            Backend::ClusterForest(_) => cuts > 0 || links > 0,
        }
    }

    /// Adds `ops` to the batches in `shape` and returns what they add to the
    /// bound of all of them. O(`ops`) expected time.
    pub(crate) fn extend_growth(&self, shape: &mut BatchShape, ops: &[BatchOp]) -> GrowthBound {
        let counts = shape.counts();
        let pushes = crate::plan::touched(&shape.pushes, ops);
        let before = self.shape_bytes(counts, pushes.iter().map(|(&n, &k)| (n, k)));
        for op in ops {
            shape.record(self, op);
        }
        let after = self.shape_bytes(
            shape.counts(),
            pushes
                .keys()
                .map(|&n| (n, shape.pushes.get(&n).copied().unwrap_or(0))),
        );
        let mut bound = GrowthBound::NONE;
        bound.add(after.saturating_sub(before));
        if self.opens(shape.links - counts.1, shape.cuts - counts.2) {
            bound.open();
        }
        bound
    }

    /// Checks that the engine's running byte counters equal a full recount.
    #[cfg(test)]
    pub(crate) fn check_accounting(&self) {
        match &self.backend {
            Backend::Compact(graph) => graph.check_accounting(),
            Backend::EulerTour(graph) => graph.check_accounting(),
            Backend::Hdt(graph) => graph.check_accounting(),
            Backend::ClusterForest(graph) => graph.check_accounting(),
        }
    }

    pub(crate) fn contains_edge(&self, source: NodeId, target: NodeId) -> bool {
        match &self.backend {
            Backend::Compact(graph) => graph.contains_edge(source, target),
            Backend::EulerTour(graph) => graph.contains_edge(source, target),
            Backend::Hdt(graph) => graph.contains_edge(source, target),
            Backend::ClusterForest(graph) => graph.contains_edge(source, target),
        }
    }

    /// Releases the adjacency storage of an isolated vertex (`compact-bfs`
    /// only; a no-op for the other engines and for a vertex with edges).
    pub(crate) fn release_isolated_storage(&mut self, node: NodeId) {
        if let Backend::Compact(graph) = &mut self.backend {
            graph.release_isolated_storage(node);
        }
    }

    /// Returns the adjacency capacity held by `node` (`compact-bfs` only).
    #[cfg(test)]
    pub(crate) fn adjacency_capacity(&self, node: NodeId) -> Option<usize> {
        match &self.backend {
            Backend::Compact(graph) => graph.adjacency_capacity(node),
            _ => None,
        }
    }

    /// Reports whether `node` is registered, in expected O(1) time with every
    /// engine.
    ///
    /// Limit checks use this ID-map lookup instead of a reflexive
    /// [`Self::connected`] query, which costs O(log V) tree-root walks on the
    /// Euler-tour and HDT engines.
    ///
    /// ```rust
    /// use knotrel_core::{ConnectivityGraph, EngineConfig};
    ///
    /// let mut graph = ConnectivityGraph::new(EngineConfig::Hdt);
    /// graph.add_node(u64::MAX)?;
    /// assert!(graph.contains_node(u64::MAX));
    /// assert!(!graph.contains_node(1));
    /// # Ok::<(), knotrel_core::GraphError>(())
    /// ```
    #[must_use]
    pub fn contains_node(&self, node: NodeId) -> bool {
        match &self.backend {
            Backend::Compact(graph) => graph.contains_node(node),
            Backend::EulerTour(graph) => graph.contains_node(node),
            Backend::Hdt(graph) => graph.contains_node(node),
            Backend::ClusterForest(graph) => graph.contains_node(node),
        }
    }

    /// Adds a vertex; returns whether it was absent.
    /// # Errors
    /// Returns [`GraphError::NodeLimitExceeded`] without mutation at capacity.
    /// An existing vertex always returns `Ok(false)`.
    pub fn add_node(&mut self, node: NodeId) -> Result<bool, GraphError> {
        if let Some(limit) = self.limits.max_nodes {
            if self.contains_node(node) {
                return Ok(false);
            }
            if self.node_count() >= limit {
                return Err(GraphError::NodeLimitExceeded { limit });
            }
        }
        Ok(match &mut self.backend {
            Backend::Compact(graph) => graph.add_node(node),
            Backend::EulerTour(graph) => graph.add_node(node),
            Backend::Hdt(graph) => graph.add_node(node),
            Backend::ClusterForest(graph) => graph.add_node(node)?,
        })
    }

    /// Adds an undirected edge, creating absent endpoints.
    ///
    /// Returns whether the edge was absent. A self-loop returns
    /// [`GraphError::SelfLoop`] without creating its endpoint.
    /// Limit checks precede all mutation; node limits take precedence over edge
    /// limits. Duplicate edges succeed unchanged even at capacity. Each check
    /// uses expected O(1) ID-map lookups, never a graph traversal, tree-root
    /// walk or speculative insert.
    /// # Errors
    /// Self-loops or cardinality violations leave the entire graph unchanged.
    pub fn link(&mut self, source: NodeId, target: NodeId) -> Result<bool, GraphError> {
        if source == target {
            return Err(GraphError::SelfLoop { node: source });
        }
        if let Some(limit) = self.limits.max_nodes {
            let missing =
                usize::from(!self.contains_node(source)) + usize::from(!self.contains_node(target));
            if missing > limit.saturating_sub(self.node_count()) {
                return Err(GraphError::NodeLimitExceeded { limit });
            }
        }
        if let Some(limit) = self.limits.max_edges
            && self.edge_count() >= limit
        {
            let exists = match &self.backend {
                Backend::Compact(g) => g.contains_edge(source, target),
                Backend::EulerTour(g) => g.contains_edge(source, target),
                Backend::Hdt(g) => g.contains_edge(source, target),
                Backend::ClusterForest(g) => g.contains_edge(source, target),
            };
            return if exists {
                Ok(false)
            } else {
                Err(GraphError::EdgeLimitExceeded { limit })
            };
        }
        match &mut self.backend {
            Backend::Compact(graph) => graph.link(source, target),
            Backend::EulerTour(graph) => graph.link(source, target),
            Backend::Hdt(graph) => graph.link(source, target),
            Backend::ClusterForest(graph) => graph.link(source, target),
        }
    }

    /// Removes an edge while retaining vertices.
    ///
    /// Returns false for an absent edge or endpoint. A self-loop returns
    /// [`GraphError::SelfLoop`].
    pub fn cut(&mut self, source: NodeId, target: NodeId) -> Result<bool, GraphError> {
        match &mut self.backend {
            Backend::Compact(graph) => graph.cut(source, target),
            Backend::EulerTour(graph) => graph.cut(source, target),
            Backend::Hdt(graph) => graph.cut(source, target),
            Backend::ClusterForest(graph) => graph.cut(source, target),
        }
    }

    /// Returns exact connectivity in the current graph.
    ///
    /// Returns [`GraphError::UnknownNode`] for an absent endpoint, checking
    /// the source first. A known vertex is connected to itself.
    pub fn connected(&self, source: NodeId, target: NodeId) -> Result<bool, GraphError> {
        match &self.backend {
            Backend::Compact(graph) => graph.connected(source, target),
            Backend::EulerTour(graph) => graph.connected(source, target),
            Backend::Hdt(graph) => graph.connected(source, target),
            Backend::ClusterForest(graph) => graph.connected(source, target),
        }
    }

    /// Enables neighbor listing on the [`Graph`] engine
    /// ([`Graph::enable_neighbor_listing`]); does nothing for the experimental
    /// engines, which cannot list neighbors. Returns whether listing is
    /// available.
    pub fn enable_neighbor_listing(&mut self) -> bool {
        match &mut self.backend {
            Backend::Compact(graph) => {
                graph.enable_neighbor_listing();
                true
            }
            Backend::EulerTour(_) | Backend::Hdt(_) | Backend::ClusterForest(_) => false,
        }
    }

    /// Returns the [`Graph`] engine when this graph uses
    /// [`EngineConfig::CompactBfs`], for adjacency inspection with
    /// [`Graph::degree`] and [`Graph::neighbors_after`]. The experimental engines
    /// keep no per-node adjacency list, so they return `None`.
    ///
    /// ```rust
    /// use knotrel_core::{ConnectivityGraph, EngineConfig};
    ///
    /// let mut graph = ConnectivityGraph::new(EngineConfig::CompactBfs);
    /// graph.link(1, 2)?;
    /// assert_eq!(graph.as_compact().and_then(|g| g.degree(1)), Some(1));
    /// assert!(graph.enable_neighbor_listing());
    /// assert!(!ConnectivityGraph::new(EngineConfig::Hdt).enable_neighbor_listing());
    /// assert!(ConnectivityGraph::new(EngineConfig::EulerTour).as_compact().is_none());
    /// # Ok::<(), knotrel_core::GraphError>(())
    /// ```
    #[must_use]
    pub fn as_compact(&self) -> Option<&Graph> {
        match &self.backend {
            Backend::Compact(graph) => Some(graph),
            Backend::EulerTour(_) | Backend::Hdt(_) | Backend::ClusterForest(_) => None,
        }
    }

    /// Returns the number of registered vertices.
    pub fn node_count(&self) -> usize {
        match &self.backend {
            Backend::Compact(graph) => graph.node_count(),
            Backend::EulerTour(graph) => graph.node_count(),
            Backend::Hdt(graph) => graph.node_count(),
            Backend::ClusterForest(graph) => graph.node_count(),
        }
    }

    /// Returns the number of undirected edges.
    pub fn edge_count(&self) -> usize {
        match &self.backend {
            Backend::Compact(graph) => graph.edge_count(),
            Backend::EulerTour(graph) => graph.edge_count(),
            Backend::Hdt(graph) => graph.edge_count(),
            Backend::ClusterForest(graph) => graph.edge_count(),
        }
    }

    /// Calls `visit` once for every registered vertex, isolated ones included,
    /// in unspecified order.
    ///
    /// **Experimental** (new in 1.3): a bulk read for snapshots and exports,
    /// available on every engine. `O(V)` time; allocates nothing.
    ///
    /// ```rust
    /// use knotrel_core::{ConnectivityGraph, EngineConfig};
    ///
    /// let mut graph = ConnectivityGraph::new(EngineConfig::Hdt);
    /// graph.link(1, 2)?;
    /// graph.add_node(7)?;
    /// let mut nodes = Vec::new();
    /// graph.for_each_node(|node| nodes.push(node));
    /// nodes.sort_unstable();
    /// assert_eq!(nodes, [1, 2, 7]);
    /// # Ok::<(), knotrel_core::GraphError>(())
    /// ```
    pub fn for_each_node(&self, visit: impl FnMut(NodeId)) {
        match &self.backend {
            Backend::Compact(graph) => graph.for_each_node(visit),
            Backend::EulerTour(graph) => graph.ids.keys().copied().for_each(visit),
            Backend::Hdt(graph) => graph.ids.keys().copied().for_each(visit),
            Backend::ClusterForest(graph) => graph.for_each_node(visit),
        }
    }

    /// Calls `visit(low, high)` once for every undirected edge, with
    /// `low < high`, in unspecified order.
    ///
    /// **Experimental** (new in 1.3): a bulk read for snapshots and exports,
    /// available on every engine. `O(V + E)` time. It may allocate one
    /// temporary vector of the vertex IDs (at most 8 bytes per vertex, or
    /// per internal forest node on `cluster-forest`), freed before it returns.
    ///
    /// ```rust
    /// use knotrel_core::{ConnectivityGraph, EngineConfig};
    ///
    /// let mut graph = ConnectivityGraph::new(EngineConfig::EulerTour);
    /// graph.link(9, 4)?;
    /// graph.link(4, 5)?;
    /// let mut edges = Vec::new();
    /// graph.for_each_edge(|low, high| edges.push((low, high)));
    /// edges.sort_unstable();
    /// assert_eq!(edges, [(4, 5), (4, 9)]);
    /// # Ok::<(), knotrel_core::GraphError>(())
    /// ```
    pub fn for_each_edge(&self, visit: impl FnMut(NodeId, NodeId)) {
        match &self.backend {
            Backend::Compact(graph) => graph.for_each_edge(visit),
            // Both engines key their edges by dense index pairs.
            Backend::EulerTour(graph) => crate::visit_index_edges(
                graph.ids.iter().map(|(&node, &index)| (node, index)),
                graph.non_tree.len(),
                graph.edges.keys().copied(),
                visit,
            ),
            Backend::Hdt(graph) => crate::visit_index_edges(
                graph.ids.iter().map(|(&node, &index)| (node, index)),
                graph.ids.len(),
                graph.edges.keys().copied(),
                visit,
            ),
            Backend::ClusterForest(graph) => graph.for_each_edge(visit),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Releasing storage is a no-op for a vertex with edges, for an absent
    /// node and for engines other than `compact-bfs`, which report no
    /// adjacency capacity.
    #[test]
    fn release_isolated_storage_is_a_no_op_outside_isolated_compact_vertices() {
        let mut compact = ConnectivityGraph::new(EngineConfig::CompactBfs);
        for leaf in 1..=8 {
            compact.link(0, leaf).unwrap();
        }
        let before = compact.adjacency_capacity(0).unwrap();
        compact.release_isolated_storage(0);
        assert_eq!(compact.adjacency_capacity(0), Some(before));
        compact.release_isolated_storage(99);
        assert_eq!(compact.adjacency_capacity(99), None);
        assert!(compact.connected(0, 8).unwrap());

        for engine in [
            EngineConfig::EulerTour,
            EngineConfig::Hdt,
            EngineConfig::ClusterForest,
        ] {
            let mut other = ConnectivityGraph::new(engine);
            other.add_node(5).unwrap();
            other.release_isolated_storage(5);
            assert_eq!(other.adjacency_capacity(5), None);
            assert!(other.contains_node(5));
        }
    }
}

/// What a batch can add to a [`ConnectivityGraph`], as counted by
/// [`ConnectivityGraph::growth_bound`].
#[derive(Default)]
pub(crate) struct BatchShape {
    /// Nodes the batch can register.
    pub(crate) new_nodes: FxHashSet<NodeId>,
    /// Adjacency insertions per endpoint.
    pub(crate) pushes: FxHashMap<NodeId, usize>,
    /// Edge insertions.
    pub(crate) links: usize,
    /// Edge removals that may remove an edge.
    pub(crate) cuts: usize,
    /// Edges the batch may have removed so far, which a later link may insert
    /// again.
    removed: FxHashSet<(NodeId, NodeId)>,
    /// Edges the batch may have inserted so far, which a later cut may
    /// remove.
    added: FxHashSet<(NodeId, NodeId)>,
    /// A lifecycle operation was seen.
    pub(crate) lifecycle: bool,
}

impl BatchShape {
    pub(crate) fn key(a: NodeId, b: NodeId) -> (NodeId, NodeId) {
        (a.min(b), a.max(b))
    }

    /// New nodes, links and cuts.
    fn counts(&self) -> (usize, usize, usize) {
        (self.new_nodes.len(), self.links, self.cuts)
    }

    /// Forgets every batch and keeps the tables.
    pub(crate) fn clear(&mut self) {
        self.new_nodes.clear();
        self.pushes.clear();
        self.removed.clear();
        self.added.clear();
        (self.links, self.cuts, self.lifecycle) = (0, 0, false);
    }

    /// Heap bytes of the tables.
    pub(crate) fn allocated_bytes(&self) -> u64 {
        [
            crate::plan::set_bytes(&self.new_nodes),
            crate::memory::map_bytes(&self.pushes),
            crate::plan::set_bytes(&self.removed),
            crate::plan::set_bytes(&self.added),
        ]
        .into_iter()
        .fold(0, u64::saturating_add)
    }

    /// Upper bound of the tables' growth for `ops` more operations.
    pub(crate) fn own_growth(&self, ops: usize) -> u64 {
        let ends = ops.saturating_mul(2);
        [
            crate::plan::set_growth(&self.new_nodes, ends),
            crate::memory::map_growth(&self.pushes, ends),
            crate::plan::set_growth(&self.removed, ops),
            crate::plan::set_growth(&self.added, ops),
        ]
        .into_iter()
        .fold(0, u64::saturating_add)
    }

    pub(crate) fn node(&mut self, graph: &ConnectivityGraph, node: NodeId) {
        if !graph.contains_node(node) {
            self.new_nodes.insert(node);
        }
    }

    /// Counts an edge insertion unless the edge exists and the batch has not
    /// removed it.
    pub(crate) fn link(&mut self, graph: &ConnectivityGraph, a: NodeId, b: NodeId) {
        if a == b || (graph.contains_edge(a, b) && !self.removed.contains(&Self::key(a, b))) {
            return;
        }
        self.node(graph, a);
        self.node(graph, b);
        *self.pushes.entry(a).or_default() += 1;
        *self.pushes.entry(b).or_default() += 1;
        self.links += 1;
        self.added.insert(Self::key(a, b));
    }

    /// Counts an edge removal unless it cannot remove an edge.
    pub(crate) fn cut(&mut self, graph: &ConnectivityGraph, a: NodeId, b: NodeId) {
        if a == b {
            return;
        }
        let key = Self::key(a, b);
        if graph.contains_edge(a, b) || self.added.contains(&key) {
            self.cuts += 1;
            self.removed.insert(key);
        }
    }

    fn record(&mut self, graph: &ConnectivityGraph, op: &BatchOp) {
        match *op {
            BatchOp::AddNode(node) => self.node(graph, node),
            BatchOp::Link(a, b) => self.link(graph, a, b),
            BatchOp::Cut(a, b) => self.cut(graph, a, b),
            BatchOp::SetNodeActive(..) | BatchOp::SetEdgeEnabled(..) | BatchOp::RemoveNode(_) => {
                self.lifecycle = true;
            }
        }
    }
}
