//! Which nodes can replicate ([ADR 0038] Compatibility and decision 8):
//! each states in its own registration the version of the replication
//! protocol it speaks and whether it works without an etcd token.
//! Replication can be enabled on a graph only when every live node allows
//! it, so never during a rolling upgrade from a release without it.
//!
//! A statement guards against an operator's error, not against a
//! compromised node.
//!
//! [ADR 0038]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0038-per-graph-replication-protocol.md

use knotrel_cluster::{ClusterNodeId, NodeRegistration, Versioned};
use serde::{Deserialize, Serialize};

/// The version of the replication protocol this release speaks: `None`
/// until it serves the fetch route (step 4 of ADR 0056).
const PROTOCOL: Option<u32> = None;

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
        PROTOCOL.map(|protocol| Self {
            protocol,
            token_less: mode != crate::EtcdAuthMode::Password,
        })
    }
}

/// Why no graph can be replicated now: the first node that prevents it.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "read from step 5 of ADR 0056 on")
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Blocked {
    /// The node speaks another version, or (`None`) no version: an older
    /// release, or an advertisement this one does not read.
    Protocol(ClusterNodeId, Option<u32>),
    /// The node may work without an etcd token.
    TokenLess(ClusterNodeId),
}

/// Whether every registered node speaks `protocol` and uses an etcd token.
///
/// # Errors
///
/// The first node, in the order given, that prevents replication.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "called from step 5 of ADR 0056 on")
)]
pub(crate) fn every_node_can_replicate(
    nodes: &[Versioned<NodeRegistration>],
    protocol: u32,
) -> Result<(), Blocked> {
    for node in nodes {
        let name = || node.value.node.clone();
        match super::placement::replication(&node.value.advertised) {
            Some(support) if support.protocol != protocol => {
                return Err(Blocked::Protocol(name(), Some(support.protocol)));
            }
            Some(support) if support.token_less => return Err(Blocked::TokenLess(name())),
            Some(_) => {}
            None => return Err(Blocked::Protocol(name(), None)),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::placement::{Capacity, advertisement};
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
            advertisement(Capacity::new(1, 10, None), Some(support)),
        )
    }

    #[test]
    fn one_node_that_cannot_replicate_blocks_it() {
        let id = |name| ClusterNodeId::new(name).unwrap();
        let ready = stating("n1", 1, false);
        assert_eq!(
            every_node_can_replicate(&[ready.clone(), stating("n2", 1, false)], 1),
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
            assert_eq!(
                every_node_can_replicate(&[ready.clone(), other], 1),
                Err(why)
            );
        }
    }

    /// Placement reads the capacity whether or not the node states its
    /// support, and until this release speaks a version it states none.
    #[test]
    fn the_statement_does_not_change_the_capacity() {
        let capacity = Capacity::new(3, 10, None);
        let support = Support {
            protocol: 1,
            token_less: false,
        };
        let text = advertisement(capacity, Some(support));
        assert_eq!(Capacity::decode(&text), Some(capacity));
        assert_eq!(Support::of(crate::EtcdAuthMode::Password), None);
        assert_eq!(advertisement(capacity, None), capacity.encode());
        assert!(!capacity.encode().contains("replication"));
    }
}
