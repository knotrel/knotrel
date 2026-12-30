//! Which nodes can replicate ([ADR 0038] Compatibility and decision 8):
//! each states in its own registration the version of the replication
//! protocol it speaks and whether it works without an etcd token.
//! Replication can be enabled on a graph only when every live node allows
//! it, so never during a rolling upgrade from a release without it.
//!
//! A statement guards against an operator's error, not against a
//! compromised node.
//!
//! And where the replicas of a graph go ([ADR 0041] decision 2).
//!
//! [ADR 0041]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0041-replica-lifecycle-and-placement.md
//! [ADR 0038]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0038-per-graph-replication-protocol.md

use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;

use knotrel_cluster::{ClusterNodeId, NodeRegistration, Versioned};
use serde::{Deserialize, Serialize};

use super::ClusterNode;
use super::placement::Capacity;
use crate::ReplicaZones;

/// The version of the replication protocol this release speaks.
const PROTOCOL: u32 = 1;

/// What a node states about replication, in its
/// [advertisement](super::placement).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Support {
    /// The protocol version the node speaks.
    protocol: u32,
    /// Whether the node may work without an etcd token (ADR 0035): it does
    /// not run with `KNOTREL_CLUSTER_ETCD_AUTH=password`.
    token_less: bool,
}

impl Support {
    /// What this release states on a node with the etcd authentication
    /// mode `mode`.
    pub(crate) fn of(mode: crate::EtcdAuthMode) -> Option<Self> {
        Some(Self {
            protocol: PROTOCOL,
            token_less: mode != crate::EtcdAuthMode::Password,
        })
    }
}

/// Why no graph can be replicated now: the first node that prevents it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Blocked {
    /// The node speaks another version, or (`None`) no version: an older
    /// release, or an advertisement this one does not read.
    Protocol(ClusterNodeId, Option<u32>),
    /// The node may work without an etcd token.
    TokenLess(ClusterNodeId),
}

impl std::fmt::Display for Blocked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Protocol(node, _) => write!(
                f,
                "node {node} runs a release that cannot replicate with this one"
            ),
            Self::TokenLess(node) => write!(
                f,
                "node {node} does not run with KNOTREL_CLUSTER_ETCD_AUTH=password"
            ),
        }
    }
}

/// Whether every registered node speaks this release's protocol and uses an
/// etcd token.
///
/// # Errors
///
/// The first node, in the order given, that prevents replication.
pub(crate) fn every_node_can_replicate(
    nodes: &[Versioned<NodeRegistration>],
) -> Result<(), Blocked> {
    for node in nodes {
        let name = || node.value.node.clone();
        match super::placement::replication(&node.value.advertised) {
            Some(support) if support.protocol != PROTOCOL => {
                return Err(Blocked::Protocol(name(), Some(support.protocol)));
            }
            Some(support) if support.token_less => return Err(Blocked::TokenLess(name())),
            Some(_) => {}
            None => return Err(Blocked::Protocol(name(), None)),
        }
    }
    Ok(())
}

/// Which replicas of other nodes' graphs a node takes, in its
/// [advertisement](super::placement).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Hosting {
    /// `KNOTREL_CLUSTER_ZONE`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    zone: Option<String>,
    /// The replicas on the node.
    pub(super) held: u64,
    /// `KNOTREL_CLUSTER_MAX_REPLICAS`.
    max: u64,
}

/// What the replicas of a graph need.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Wanted<'a> {
    pub(crate) leader: &'a ClusterNodeId,
    /// How many new replicas.
    pub(crate) count: usize,
    /// The replicas that the graph has and keeps.
    pub(crate) kept: &'a BTreeSet<ClusterNodeId>,
    /// The accounted bytes of the graph.
    pub(crate) bytes: u64,
    pub(crate) zones: ReplicaZones,
}

/// Why the replicas of a graph have no place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NoPlace {
    /// Too few nodes take a replica of the graph's size.
    Room,
    /// Enough nodes do, but not in different zones, which are required.
    Zones,
}

impl std::fmt::Display for NoPlace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Room => "too few other nodes have room for a replica of the graph",
            Self::Zones => {
                "the nodes with room are not in different zones, which \
                 KNOTREL_CLUSTER_REPLICA_ZONES=required asks for"
            }
        })
    }
}

/// Chooses the nodes of the new replicas of a graph among `nodes`, passing
/// over those in `passed` (draining, or full when asked). One at a time: a
/// node in a zone that no copy of the graph is in, then the one with the most
/// memory left, the most replicas left, and the smaller identifier. A node
/// without a zone may share one with any other, so it never counts as being
/// in a different zone.
///
/// A greedy choice finds different zones whenever they exist, since each
/// replica needs only a zone not yet used.
///
/// # Errors
///
/// [`NoPlace`]; then no replica is placed.
pub(crate) fn choose(
    wanted: &Wanted<'_>,
    nodes: &[Versioned<NodeRegistration>],
    passed: &[ClusterNodeId],
) -> Result<BTreeSet<ClusterNodeId>, NoPlace> {
    let zone_of = |name: &ClusterNodeId| {
        let node = nodes.iter().find(|node| node.value.node == *name)?;
        super::placement::hosting(&node.value.advertised)?.zone
    };
    let holds = |name: &ClusterNodeId| name == wanted.leader || wanted.kept.contains(name);
    let copies = std::iter::once(wanted.leader).chain(wanted.kept);
    let mut used: Vec<Option<String>> = copies.map(zone_of).collect();
    let mut free: Vec<_> = nodes
        .iter()
        .filter(|node| !holds(&node.value.node) && !passed.contains(&node.value.node))
        .filter_map(|node| {
            let hosting = super::placement::hosting(&node.value.advertised)?;
            let bytes = Capacity::decode(&node.value.advertised)?.room().bytes;
            let bytes = bytes.unwrap_or(u64::MAX);
            let slots = hosting.max.saturating_sub(hosting.held);
            (slots > 0 && bytes >= wanted.bytes).then_some((node, hosting.zone, bytes, slots))
        })
        .collect();
    if free.len() < wanted.count {
        return Err(NoPlace::Room);
    }
    let mut chosen = BTreeSet::new();
    while chosen.len() < wanted.count {
        // Without the zone of every copy, no zone is known to be another one.
        let known = used.iter().all(Option::is_some);
        let shares = |zone: &Option<String>| !known || zone.is_none() || used.contains(zone);
        let best = (0..free.len())
            .min_by_key(|&at| {
                let (node, zone, bytes, slots) = &free[at];
                let room = Reverse((*bytes, *slots));
                (shares(zone), room, node.value.node.clone())
            })
            .ok_or(NoPlace::Room)?;
        let (node, zone, ..) = free.swap_remove(best);
        if wanted.zones == ReplicaZones::Required && shares(&zone) {
            return Err(NoPlace::Zones);
        }
        used.push(zone);
        chosen.insert(node.value.node.clone());
    }
    Ok(chosen)
}

impl ClusterNode {
    /// Which replicas this node takes now.
    pub(super) fn hosting(&self) -> Hosting {
        let max_graphs = self.inner.persistence.catalog().max_graphs();
        Hosting {
            zone: self.inner.zone.clone(),
            held: self.inner.replicas_held.load(Ordering::Relaxed),
            max: self.inner.max_replicas.unwrap_or(max_graphs),
        }
    }

    /// Notes how many replicas of other nodes' graphs this node has.
    pub(crate) fn holds_replicas(&self, count: u64) {
        self.inner.replicas_held.store(count, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::super::placement::advertisement;
    use super::*;
    use knotrel_cluster::{LeaseId, Revision};

    fn node(name: &str, advertised: String) -> Versioned<NodeRegistration> {
        Versioned {
            value: NodeRegistration {
                node: ClusterNodeId::new(name).unwrap(),
                lease: LeaseId::new(1),
                client_url: "https://n:8443".to_owned(),
                internal_url: "https://n:9443".to_owned(),
                advertised,
            },
            revision: Revision::new(1),
        }
    }

    fn stating(name: &str, protocol: u32, token_less: bool) -> Versioned<NodeRegistration> {
        let support = Support {
            protocol,
            token_less,
        };
        node(
            name,
            advertisement(Capacity::new(1, 10, None), Some(support), None),
        )
    }

    #[test]
    fn one_node_that_cannot_replicate_blocks_it() {
        let id = |name| ClusterNodeId::new(name).unwrap();
        let ready = stating("n1", 1, false);
        assert_eq!(
            every_node_can_replicate(&[ready.clone(), stating("n2", 1, false)]),
            Ok(())
        );
        for (other, why) in [
            (
                stating("n2", 2, false),
                Blocked::Protocol(id("n2"), Some(2)),
            ),
            (stating("n2", 1, true), Blocked::TokenLess(id("n2"))),
            // A 1.8 node, and one whose advertisement is not readable here.
            (
                node("n2", Capacity::new(1, 10, None).encode()),
                Blocked::Protocol(id("n2"), None),
            ),
            (node("n2", String::new()), Blocked::Protocol(id("n2"), None)),
        ] {
            assert_eq!(every_node_can_replicate(&[ready.clone(), other]), Err(why));
        }
    }

    /// Placement reads the capacity whether or not the node states its
    /// support.
    #[test]
    fn the_statement_does_not_change_the_capacity() {
        let capacity = Capacity::new(3, 10, None);
        let support = Support {
            protocol: 1,
            token_less: false,
        };
        let text = advertisement(capacity, Some(support), None);
        assert_eq!(Capacity::decode(&text), Some(capacity));
        assert_eq!(Support::of(crate::EtcdAuthMode::Password), Some(support));
        assert_eq!(advertisement(capacity, None, None), capacity.encode());
        assert!(!capacity.encode().contains("replication"));
    }

    /// A node with `free` bytes left, and `max` replicas of which one is
    /// held.
    fn host(name: &str, zone: Option<&str>, free: u64, max: u64) -> Versioned<NodeRegistration> {
        let hosting = Hosting {
            zone: zone.map(str::to_owned),
            held: 1,
            max,
        };
        let capacity = Capacity::new(1, 10, Some((free << 20, 0)));
        node(name, advertisement(capacity, None, Some(hosting)))
    }

    /// The nodes chosen for `count` replicas of a graph of 1 MiB that `n1`
    /// leads.
    fn chosen(
        nodes: &[Versioned<NodeRegistration>],
        count: usize,
        zones: ReplicaZones,
        kept: &[&str],
        passed: &[&str],
    ) -> Result<Vec<String>, NoPlace> {
        let id = |name: &&str| ClusterNodeId::new(*name).unwrap();
        let wanted = Wanted {
            leader: &id(&"n1"),
            count,
            kept: &kept.iter().map(id).collect(),
            bytes: 1 << 20,
            zones,
        };
        let passed: Vec<_> = passed.iter().map(id).collect();
        let chosen = choose(&wanted, nodes, &passed)?;
        Ok(chosen.iter().map(|node| node.as_str().to_owned()).collect())
    }

    #[test]
    fn replicas_go_to_the_nodes_with_the_most_room() {
        let preferred = ReplicaZones::Preferred;
        let nodes = [
            host("n1", None, 90, 9),
            host("n2", None, 5, 9),
            host("n3", None, 7, 9),
            host("n4", None, 7, 5),
            // No memory, no replica left, and a node of 1.8.
            host("n5", None, 0, 9),
            host("n6", None, 80, 1),
            node("n7", Capacity::new(1, 10, None).encode()),
        ];
        let one = |kept: &[&str], passed: &[&str]| chosen(&nodes, 1, preferred, kept, passed);
        assert_eq!(one(&[], &[]).unwrap(), ["n3"]);
        assert_eq!(one(&["n3"], &[]).unwrap(), ["n4"]);
        assert_eq!(one(&["n3"], &["n4"]).unwrap(), ["n2"]);
        assert_eq!(one(&["n3"], &["n4", "n2"]), Err(NoPlace::Room));
        let two = chosen(&nodes, 2, preferred, &[], &[]);
        assert_eq!(two.unwrap(), ["n3", "n4"]);
        assert_eq!(chosen(&nodes, 0, preferred, &[], &[]), Ok(vec![]));
    }

    #[test]
    fn copies_are_in_different_zones_where_they_can() {
        let (preferred, required) = (ReplicaZones::Preferred, ReplicaZones::Required);
        let nodes = [
            host("n1", Some("a"), 90, 9),
            host("n2", Some("a"), 80, 9),
            host("n3", Some("b"), 9, 9),
            host("n4", Some("b"), 8, 9),
            host("n5", None, 70, 9),
            host("n6", Some("c"), 2, 9),
        ];
        for zones in [preferred, required] {
            assert_eq!(chosen(&nodes, 2, zones, &[], &[]).unwrap(), ["n3", "n6"]);
            // The zones of the replicas that stay count too.
            assert_eq!(chosen(&nodes, 1, zones, &["n4"], &[]).unwrap(), ["n6"]);
        }
        let without_c = &nodes[..5];
        let both = chosen(without_c, 2, preferred, &[], &[]);
        assert_eq!(both.unwrap(), ["n2", "n3"]);
        assert_eq!(
            chosen(without_c, 2, required, &[], &[]),
            Err(NoPlace::Zones)
        );
    }

    /// A copy without a zone may be next to any other.
    #[test]
    fn an_unknown_zone_is_not_a_different_one() {
        let nodes = [host("n1", None, 9, 9), host("n2", Some("b"), 9, 9)];
        let place = |zones| chosen(&nodes, 1, zones, &[], &[]);
        assert_eq!(place(ReplicaZones::Preferred).unwrap(), ["n2"]);
        assert_eq!(place(ReplicaZones::Required), Err(NoPlace::Zones));
    }
}
