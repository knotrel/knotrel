//! Node-to-node traffic on the internal listener
//! (`KNOTREL_CLUSTER_INTERNAL_LISTEN`).
//!
//! Two features talk to another node's internal listener: the destination
//! of a planned move pulls the graph from its source
//! ([`crate::migration::peer`]), and cluster-scope backup discovery asks
//! every node for its backups ([`crate::backup::discovery`]). Both go
//! through the one [`InternalClient`] of the node, so they share one
//! transport and one policy for reaching other nodes ([ADR 0046] decision
//! 3, condition 1).
//!
//! [ADR 0046]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0046-backup-discovery-over-the-internal-listener.md

mod client;

pub(crate) use client::{InternalClient, Peer, TransportError};
