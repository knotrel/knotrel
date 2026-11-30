//! Bulk listing (`for_each_node` / `for_each_edge`) on every engine and on the
//! lifecycle facade.

use knotrel_core::{
    ConnectivityGraph, EdgeSpec, EngineConfig, GraphLimits, LifecycleGraph, NodeId, NodeSpec,
};
use std::collections::{BTreeMap, BTreeSet};

const ENGINES: [EngineConfig; 4] = [
    EngineConfig::CompactBfs,
    EngineConfig::EulerTour,
    EngineConfig::Hdt,
    EngineConfig::ClusterForest,
];

/// Deterministic xorshift, so failures replay.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

fn nodes_of(graph: &ConnectivityGraph) -> Vec<NodeId> {
    let mut nodes = Vec::new();
    graph.for_each_node(|node| nodes.push(node));
    nodes.sort_unstable();
    nodes
}

fn edges_of(graph: &ConnectivityGraph) -> Vec<(NodeId, NodeId)> {
    let mut edges = Vec::new();
    graph.for_each_edge(|low, high| {
        assert!(low < high, "edge ({low}, {high}) is not canonical");
        edges.push((low, high));
    });
    edges.sort_unstable();
    edges
}

#[test]
fn empty_graphs_list_nothing() {
    for engine in ENGINES {
        let graph = ConnectivityGraph::new(engine);
        assert!(nodes_of(&graph).is_empty(), "{engine:?}");
        assert!(edges_of(&graph).is_empty(), "{engine:?}");
    }
}

#[test]
fn every_engine_lists_exactly_its_vertices_and_edges() {
    for engine in ENGINES {
        let mut graph = ConnectivityGraph::new(engine);
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        let mut nodes = BTreeSet::new();
        let mut edges = BTreeSet::new();
        // Sparse IDs, including the extremes, so the listing cannot rely on
        // IDs being small or dense.
        let id = |slot: u64| match slot {
            0 => 0,
            1 => u64::MAX,
            other => other.wrapping_mul(0x0000_0100_0000_01B3),
        };
        for step in 0..4_000 {
            let a = id(rng.below(64));
            let b = id(rng.below(64));
            match rng.below(5) {
                0 => {
                    graph.add_node(a).unwrap();
                    nodes.insert(a);
                }
                1 | 2 if a != b => {
                    graph.link(a, b).unwrap();
                    nodes.extend([a, b]);
                    edges.insert((a.min(b), a.max(b)));
                }
                3 | 4 if a != b => {
                    let _ = graph.cut(a, b);
                    edges.remove(&(a.min(b), a.max(b)));
                }
                _ => {}
            }
            if step % 500 == 499 {
                assert_eq!(nodes_of(&graph), nodes.iter().copied().collect::<Vec<_>>());
                assert_eq!(edges_of(&graph), edges.iter().copied().collect::<Vec<_>>());
            }
        }
        assert_eq!(graph.node_count(), nodes.len(), "{engine:?}");
        assert_eq!(graph.edge_count(), edges.len(), "{engine:?}");
    }
}

#[test]
fn neighbor_listing_does_not_change_the_compact_listing() {
    let mut graph = ConnectivityGraph::new(EngineConfig::CompactBfs);
    for (a, b) in [(5, 9), (5, 1), (9, 1), (7, 3)] {
        graph.link(a, b).unwrap();
    }
    graph.cut(5, 9).unwrap();
    let before = (nodes_of(&graph), edges_of(&graph));
    assert!(graph.enable_neighbor_listing());
    assert_eq!((nodes_of(&graph), edges_of(&graph)), before);
    assert_eq!(before.1, [(1, 5), (1, 9), (3, 7)]);
}

#[test]
fn listing_rebuilds_an_equal_graph_on_another_engine() {
    let mut source = ConnectivityGraph::new(EngineConfig::ClusterForest);
    for (a, b) in [(1, 2), (2, 3), (10, 11), (3, 1)] {
        source.link(a, b).unwrap();
    }
    source.add_node(40).unwrap();
    source.cut(2, 3).unwrap();
    let edges = edges_of(&source);
    for engine in ENGINES {
        let copy = ConnectivityGraph::try_from_edges(
            engine,
            GraphLimits::default(),
            &nodes_of(&source),
            &edges,
        )
        .unwrap();
        assert_eq!(nodes_of(&copy), nodes_of(&source), "{engine:?}");
        assert_eq!(edges_of(&copy), edges, "{engine:?}");
        assert_eq!(copy.connected(1, 3), Ok(true));
        assert_eq!(copy.connected(2, 10), Ok(false));
    }
}

fn lifecycle_nodes(graph: &LifecycleGraph) -> Vec<NodeSpec> {
    let mut nodes = Vec::new();
    graph.for_each_node(|spec| nodes.push(spec));
    nodes.sort_unstable_by_key(|spec| spec.node);
    nodes
}

fn lifecycle_edges(graph: &LifecycleGraph) -> Vec<EdgeSpec> {
    let mut edges = Vec::new();
    graph.for_each_edge(|spec| {
        assert!(spec.source < spec.target, "{spec:?} is not canonical");
        edges.push(spec);
    });
    edges.sort_unstable_by_key(|spec| (spec.source, spec.target));
    edges
}

#[test]
fn lifecycle_listing_reports_flags_and_round_trips() {
    for engine in ENGINES {
        if !LifecycleGraph::supports_engine(engine) {
            continue;
        }
        let mut graph = LifecycleGraph::new(engine).unwrap();
        let mut rng = Rng(0xD1B5_4A32_D192_ED03);
        let mut nodes: BTreeMap<NodeId, bool> = BTreeMap::new();
        let mut edges: BTreeMap<(NodeId, NodeId), bool> = BTreeMap::new();
        for _ in 0..3_000 {
            let a = rng.below(48) * 1_000_003;
            let b = rng.below(48) * 1_000_003;
            let key = (a.min(b), a.max(b));
            match rng.below(7) {
                0 => {
                    graph.add_node(a).unwrap();
                    nodes.entry(a).or_insert(true);
                }
                1 | 2 if a != b => {
                    graph.link(a, b).unwrap();
                    nodes.entry(a).or_insert(true);
                    nodes.entry(b).or_insert(true);
                    edges.entry(key).or_insert(true);
                }
                3 if a != b => {
                    graph.cut(a, b).unwrap();
                    edges.remove(&key);
                }
                4 if nodes.contains_key(&a) => {
                    let active = rng.below(2) == 0;
                    graph.set_node_active(a, active).unwrap();
                    nodes.insert(a, active);
                }
                5 if edges.contains_key(&key) => {
                    let enabled = rng.below(2) == 0;
                    graph.set_edge_enabled(a, b, enabled).unwrap();
                    edges.insert(key, enabled);
                }
                6 if rng.below(8) == 0 => {
                    graph.remove_node(a);
                    nodes.remove(&a);
                    edges.retain(|&(low, high), _| low != a && high != a);
                }
                _ => {}
            }
        }
        let expected_nodes: Vec<_> = nodes
            .iter()
            .map(|(&node, &active)| NodeSpec { node, active })
            .collect();
        let expected_edges: Vec<_> = edges
            .iter()
            .map(|(&(source, target), &enabled)| EdgeSpec {
                source,
                target,
                enabled,
            })
            .collect();
        assert_eq!(lifecycle_nodes(&graph), expected_nodes, "{engine:?}");
        assert_eq!(lifecycle_edges(&graph), expected_edges, "{engine:?}");

        // The listing is exactly what try_from_topology accepts.
        let copy = LifecycleGraph::try_from_topology(
            engine,
            GraphLimits::default(),
            &lifecycle_nodes(&graph),
            &lifecycle_edges(&graph),
        )
        .unwrap();
        assert_eq!(lifecycle_nodes(&copy), expected_nodes, "{engine:?}");
        assert_eq!(lifecycle_edges(&copy), expected_edges, "{engine:?}");
        assert_eq!(copy.effective_edge_count(), graph.effective_edge_count());
        for &(source, target) in edges.keys() {
            assert_eq!(
                copy.connected(source, target),
                graph.connected(source, target)
            );
        }
    }
}
