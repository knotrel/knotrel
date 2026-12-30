//! Node-to-node traffic on the internal listener
//! (`KNOTREL_CLUSTER_INTERNAL_LISTEN`).
//!
//! Two features talk to another node's internal listener: the destination
//! of a planned move pulls the graph from its source
//! ([`crate::migration::peer`]), and cluster-scope backup discovery asks
//! every node for its backups ([`crate::backup::discovery`]). Both go
//! through the one [`InternalClient`] of the node, so they share one
//! transport and one TLS configuration ([ADR 0046] decision 3, condition
//! 1).
//!
//! `KNOTREL_CLUSTER_INTERNAL_TLS` chooses the transport ([ADR 0034]):
//!
//! - `off` (the default): plain HTTP, as in 1.7; the deployment protects
//!   the internal network ([ADR 0029] decision 3).
//! - `mutual`: TLS 1.3 with a certificate on both ends, each bound to its
//!   node's registration ([ADR 0033] decision 3): [`tls`] loads and reloads
//!   the material, [`server`] serves the listener, [`identity`] decides
//!   which node a certificate identifies, and the client refuses any plain
//!   URL.
//!
//! [ADR 0029]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md
//! [ADR 0033]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0033-node-identity-and-certificate-binding.md
//! [ADR 0034]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0034-internal-listener-mutual-tls.md
//! [ADR 0046]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0046-backup-discovery-over-the-internal-listener.md

mod client;
pub(crate) mod der;
pub(crate) mod identity;
pub(crate) mod server;
pub(crate) mod tls;

pub(crate) use client::{Channel, InternalClient, Peer, TransportError};
pub(crate) use identity::Refusal;
pub(crate) use server::PeerChain;
pub(crate) use tls::InternalTls;
