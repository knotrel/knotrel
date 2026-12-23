//! Compares the ADR 0049 prototype planner with the engines on random groups
//! of `add_node`, `link` and `cut`.
//!
//! ```bash
//! cargo run --release -p knotrel-core --example plan_check -- 10000000 49 8
//! ```
//!
//! Arguments: operations per engine and topology, first seed, shards. Shard
//! `i` of a combination uses seed `first + 1000 * combination + i`. Each
//! episode draws its ID range, limits and group sizes; every group is planned
//! on the unchanged graph, then applied, and every outcome and count is
//! compared. A fourth argument `sabotage` forgets the overlay between the
//! operations of a group, which must be detected.

use knotrel_core::{
    ConnectivityGraph, EngineConfig, GraphError, GraphLimits, LifecycleGraph, PlanBase, PlanOverlay,
};

/// SplitMix64.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, bound: u64) -> u64 {
        ((u128::from(self.next()) * u128::from(bound)) >> 64) as u64
    }
}

#[derive(Clone, Copy, Debug)]
enum Op {
    Add(u64),
    Link(u64, u64),
    Cut(u64, u64),
}

enum Subject {
    Plain(ConnectivityGraph),
    Lifecycle(LifecycleGraph),
}

fn plan(overlay: &mut PlanOverlay, graph: &impl PlanBase, op: Op) -> Result<bool, GraphError> {
    match op {
        Op::Add(node) => overlay.add_node(graph, node),
        Op::Link(a, b) => overlay.link(graph, a, b),
        Op::Cut(a, b) => overlay.cut(graph, a, b),
    }
}

/// Outcome counts: changed, unchanged, self-loops, node limit, edge limit.
type Seen = [u64; 5];

fn shard(engine: EngineConfig, lifecycle: bool, ops: u64, seed: u64, sabotage: bool) -> Seen {
    let mut random = Random(seed);
    let mut seen = Seen::default();
    let mut done = 0;
    while done < ops {
        let ids = [8, 40, 300, 5_000, 50_000][random.below(5) as usize];
        let episode = (ids * 40).clamp(2_000, 200_000).min(ops - done);
        let mut limit = |most: u64| (random.below(2) == 0).then(|| random.below(most) as usize + 1);
        let limits = GraphLimits {
            max_nodes: limit(ids + 2),
            max_edges: limit(ids * 2),
        };
        let mut subject = if lifecycle {
            Subject::Lifecycle(LifecycleGraph::with_limits(engine, limits).expect("supported"))
        } else {
            Subject::Plain(ConnectivityGraph::with_limits(engine, limits))
        };
        let largest = [1, 4, 64, 2_048][random.below(4) as usize];
        let cuts = 10 + random.below(50);
        let mut left = episode;
        while left > 0 {
            let group: Vec<Op> = (0..(random.below(largest) + 1).min(left))
                .map(|_| {
                    let (a, b) = (random.below(ids), random.below(ids));
                    match random.below(100) {
                        kind if kind < 8 => Op::Add(a),
                        kind if kind < 8 + cuts => Op::Cut(a, b),
                        _ => Op::Link(a, b),
                    }
                })
                .collect();
            left -= group.len() as u64;
            let mut overlay = PlanOverlay::default();
            let planned: Vec<_> = group
                .iter()
                .map(|&op| {
                    if sabotage {
                        overlay = PlanOverlay::default();
                    }
                    match &subject {
                        Subject::Plain(graph) => plan(&mut overlay, graph, op),
                        Subject::Lifecycle(graph) => plan(&mut overlay, graph, op),
                    }
                })
                .collect();
            for (index, (&op, planned)) in group.iter().zip(planned).enumerate() {
                let applied = match (&mut subject, op) {
                    (Subject::Plain(graph), Op::Add(node)) => graph.add_node(node),
                    (Subject::Plain(graph), Op::Link(a, b)) => graph.link(a, b),
                    (Subject::Plain(graph), Op::Cut(a, b)) => graph.cut(a, b),
                    (Subject::Lifecycle(graph), Op::Add(node)) => graph.add_node(node),
                    (Subject::Lifecycle(graph), Op::Link(a, b)) => graph.link(a, b),
                    (Subject::Lifecycle(graph), Op::Cut(a, b)) => graph.cut(a, b),
                };
                assert_eq!(
                    planned,
                    applied,
                    "{engine:?} lifecycle={lifecycle} seed={seed} {op:?} at {index} of {} {limits:?}",
                    group.len()
                );
                seen[match applied {
                    Ok(true) => 0,
                    Ok(false) => 1,
                    Err(GraphError::SelfLoop { .. }) => 2,
                    Err(GraphError::NodeLimitExceeded { .. }) => 3,
                    Err(_) => 4,
                }] += 1;
            }
            // Between groups, commands the planner does not know.
            if let Subject::Lifecycle(graph) = &mut subject {
                let (a, b) = (random.below(ids), random.below(ids));
                let _ = graph.set_node_active(a, random.below(2) == 0);
                let _ = graph.set_edge_enabled(a, b, random.below(2) == 0);
                if random.below(8) == 0 {
                    let _ = graph.remove_node(b);
                }
            }
        }
        done += episode;
    }
    seen
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let number = |index: usize| args[index].parse::<u64>().expect("a number");
    let (ops, first, shards) = (number(0), number(1), number(2));
    let sabotage = args.get(3).is_some_and(|arg| arg == "sabotage");
    let mut combination = 0;
    for engine in [EngineConfig::ClusterForest, EngineConfig::CompactBfs] {
        for lifecycle in [false, true] {
            let started = std::time::Instant::now();
            let seen: Vec<Seen> = std::thread::scope(|scope| {
                let workers: Vec<_> = (0..shards)
                    .map(|index| {
                        let seed = first + 1000 * combination + index;
                        let share = ops / shards + u64::from(index < ops % shards);
                        scope.spawn(move || shard(engine, lifecycle, share, seed, sabotage))
                    })
                    .collect();
                workers
                    .into_iter()
                    .map(|worker| worker.join().expect("planner and engine agree"))
                    .collect()
            });
            let total: Seen = std::array::from_fn(|i| seen.iter().map(|seen| seen[i]).sum());
            println!(
                "{engine:?} lifecycle={lifecycle} seeds={}..{} ops={} \
                 [changed, unchanged, self_loop, node_limit, edge_limit]={total:?} \
                 differences=0 seconds={:.1}",
                first + 1000 * combination,
                first + 1000 * combination + shards - 1,
                total.iter().sum::<u64>(),
                started.elapsed().as_secs_f64()
            );
            combination += 1;
        }
    }
}
