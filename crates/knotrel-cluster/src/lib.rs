//! The cluster control plane of Knotrel.
//!
//! **Experimental, new in 1.5.** This crate is part of cluster mode, which is
//! off by default and experimental. Its whole public API is
//! classified Experimental: it may change in a minor release
//! ([stability](https://github.com/knotrel/knotrel/blob/main/docs/stability.md)).
//!
//! Cluster mode distributes whole created graphs over several nodes, each
//! graph owned by one node at a time
//! ([ADR 0024](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0024-whole-graph-distribution.md)).
//! It is off by default, and a server without it never uses this crate. The
//! facts the nodes must agree on are kept in one external authority, an etcd
//! v3 cluster ([ADR 0025](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0025-etcd-control-plane.md)):
//!
//! - the **catalog** of created graphs: per graph its tenant, record, owner,
//!   ownership epoch and state ([`CatalogEntry`]);
//! - **node registrations**, each bound to the node's single lease
//!   ([`NodeRegistration`]);
//! - per graph, an **ownership claim** bound to its owner's lease, so it
//!   disappears when the owner releases it or the lease expires, and a new
//!   epoch for every claim ([`Claim`],
//!   [ADR 0026](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md));
//! - **migration records**, whose commit and abort exclude each other
//!   ([`MigrationRecord`],
//!   [ADR 0028](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md));
//! - **creation idempotency entries**, with the 1.4 window made cluster-wide
//!   ([`CreationEntry`],
//!   [ADR 0030](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md));
//! - **capacity reservations**, per node, of the creations placed on it that
//!   it has not confirmed yet ([`Reservation`], ADR 0030);
//! - the **transfer token** of each migration ([`TransferToken`],
//!   [ADR 0029](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md)).
//!
//! [`ControlPlane`] states these primitives as atomic transactions with
//! their preconditions. On top of them, the migration coordinator decides
//! each party's next step in a planned move, with the bounded write cutover
//! of ADR 0028 ([`DestinationMove`], [`SourceMove`], [`MigrationObserver`],
//! [`CutoverBound`]). [`MemoryControlPlane`] implements it in memory,
//! deterministically, with a [`ManualClock`] and fault injection, for tests.
//! [`EtcdControlPlane`] implements it on an etcd v3 cluster, over TLS with a
//! client certificate per node ([`EtcdConfig`]); its operations need a Tokio
//! runtime. Both check the preconditions with the same code.
//!
//! **etcd authentication (new in 1.8).** With
//! [`EtcdControlPlane::connect_with_auth`] and an [`EtcdAuth`], each node
//! also signs in to etcd as a user of its own, with a password file, and
//! sends its token with every request
//! ([ADR 0035](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md)).
//! etcd roles then keep node registrations and operator records apart.
//! [`ControlPlane::probe_auth`] detects authentication turned off
//! ([`AuthProbe`]); after an unexpected disable the client refuses every
//! other request, lease keep-alives included, until authentication is on
//! again.
//!
//! **Control-plane layout 2 (new in 1.8).** [`EtcdLayout2`]
//! implements [`ControlPlane`] on an etcd where each node is a user that can
//! write only its own keys, and the operator alone writes the shared records
//! ([#409](https://github.com/knotrel/knotrel/issues/409),
//! [ADR 0037](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0037-per-node-write-isolation.md)).
//! [`EtcdControlPlane::layout_version`] reads which layout etcd holds;
//! [`NodeSigningKey`] is the node's handover-signing key;
//! [`probe_max_txn_ops`] and [`max_nodes_for_max_txn_ops`] bound the node
//! count by etcd's `--max-txn-ops` (41 at 128); and
//! [`EtcdLayout2::check_write_role`] lets a node find its exclusion, whose
//! timing is [`EXCLUSION_WAIT`].
//!
//! **Replicated graphs (new in 1.9).** On layout 2 a catalog entry can hold a
//! [`ReplicaSet`]: the nodes with copies of the graph and those in sync. Its
//! leader changes it with a [`ReplicaSetChange`], and a [`PromotionRequest`],
//! which the operator assigns first, makes a replica the owner. A
//! [`NodeInventory`] of each node rebuilds the catalog on a new etcd
//! ([`CatalogRebuild`]).
//!
//! The crate depends on no other Knotrel crate: identifiers are plain
//! validated text, and graph records are opaque to it.
//!
//! ```no_run
//! use knotrel_cluster::{ControlPlane, EtcdConfig, EtcdControlPlane, LeaseTtl};
//!
//! # async fn run() -> Result<(), knotrel_cluster::ControlPlaneError> {
//! let config = EtcdConfig::new(
//!     vec!["https://etcd-0.internal:2379".into()],
//!     "/etc/knotrel/etcd-ca.pem",
//!     "/etc/knotrel/n1.pem",
//!     "/etc/knotrel/n1-key.pem",
//! );
//! let cp = EtcdControlPlane::connect(config)?;
//! let lease = cp.grant_lease(LeaseTtl::from_secs(10)?).await?;
//! # let _ = lease;
//! # Ok(())
//! # }
//! ```
//!
//! # Example
//!
//! A node registers, creates a graph, claims it at epoch 1 and confirms the
//! creation; a second claim must wait until the first is released, and takes
//! epoch 2.
//!
//! ```
//! use knotrel_cluster::{
//!     ClaimRequest, ClusterNodeId, Conflict, ControlPlane, ControlPlaneError, CreateOutcome,
//!     Epoch, GraphId, GraphState, LeaseTtl, MemoryControlPlane, NewGraph, NodeRegistration,
//!     ReservationRequest, Room, TenantId,
//! };
//! # fn ready<T>(future: impl std::future::Future<Output = T>) -> T {
//! #     let mut future = std::pin::pin!(future);
//! #     match future.as_mut().poll(&mut std::task::Context::from_waker(std::task::Waker::noop())) {
//! #         std::task::Poll::Ready(value) => value,
//! #         std::task::Poll::Pending => unreachable!("in-memory operations complete at once"),
//! #     }
//! # }
//!
//! let plane = MemoryControlPlane::new();
//! let cp = plane.connect();
//! let n1 = ClusterNodeId::new("n1")?;
//! let lease = ready(cp.grant_lease(LeaseTtl::from_secs(10)?))?.lease;
//! let registration = ready(cp.register_node(NodeRegistration {
//!     node: n1.clone(),
//!     lease,
//!     client_url: "https://n1.example:8080".into(),
//!     internal_url: "http://10.0.0.1:9090".into(),
//!     advertised: String::new(),
//! }))?;
//!
//! let graph = GraphId::new("g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90")?;
//! let created = ready(cp.create_graph(NewGraph {
//!     graph: graph.clone(),
//!     tenant: TenantId::named("acme")?,
//!     record: "{}".into(),
//!     owner: n1.clone(),
//!     creation: None,
//!     tenant_max_graphs: None,
//!     // Room for one more graph on n1, as read from its registration.
//!     reservation: ReservationRequest {
//!         bytes: 4096,
//!         registration: registration.revision,
//!         room: Room { graphs: Some(1), bytes: None },
//!     },
//!     replica_set: None,
//!     now_ms: 1_700_000_000_000,
//! }))?;
//! assert!(matches!(created, CreateOutcome::Created(_)));
//! assert_eq!(ready(cp.reservations(n1.clone()))?.len(), 1);
//!
//! let request = ClaimRequest { graph: graph.clone(), node: n1.clone(), lease, expected_epoch: Epoch::ZERO };
//! let claim = ready(cp.claim(request.clone()))?;
//! assert_eq!(claim.value.epoch, Epoch::new(1));
//! let entry = ready(cp.activate_graph(graph.clone(), n1.clone(), claim.value.epoch))?;
//! assert_eq!(entry.value.state, GraphState::Active);
//! // The confirmation ends the reservation.
//! assert!(ready(cp.reservations(n1.clone()))?.is_empty());
//!
//! // A re-claim while the claim lives is refused...
//! let again = ClaimRequest { expected_epoch: Epoch::new(1), ..request };
//! assert!(matches!(
//!     ready(cp.claim(again.clone())),
//!     Err(ControlPlaneError::Conflict(Conflict::ClaimHeld { .. }))
//! ));
//! // ...and takes a new epoch once it is released.
//! ready(cp.release(graph, n1, claim.value.epoch))?;
//! assert_eq!(ready(cp.claim(again))?.value.epoch, Epoch::new(2));
//! # Ok::<(), ControlPlaneError>(())
//! ```

mod auth;
mod error;
mod etcd;
mod ids;
mod memory;
// Layout 2's shared code (keys, values, reader rule, transitions), which
// the in-memory and etcd control planes both run.
pub(crate) use memory::layout2;
mod migration;
mod model;
mod plane;
mod rebuild;
mod rules;
mod token;
mod transfer_step;

#[cfg(test)]
mod tests;

pub use auth::{AuthProbe, EtcdAuth, EtcdAuthMode};
pub use error::{Conflict, ControlPlaneError};
pub use etcd::layout2::EtcdLayout2;
pub use etcd::layout2::cli::{OperatorCommandError, OperatorErrorKind, run_operator_command};
pub use etcd::layout2::exclusion::{EXCLUSION_DRIFT_PPM, EXCLUSION_LEASE_TTL, EXCLUSION_WAIT};
pub use etcd::layout2::node::{
    DEFAULT_MAX_TXN_OPS, Layout2Admission, NodeSigningKey, SigningKeyState, WriteRoleCheck,
    max_nodes_for_max_txn_ops, parse_max_txn_ops, probe_max_txn_ops,
};
pub use etcd::layout2::probe::MemberLimit;
#[cfg(feature = "test-support")]
pub use etcd::layout2::testing::{Layout2Operator, ProvisionedNode};
pub use etcd::layout2::upgrade::rebuild::{CatalogRebuild, read_catalog_rebuild};
pub use etcd::{
    EtcdAuthOutcome, EtcdAuthReason, EtcdConfig, EtcdControlPlane, EtcdObserver, EtcdOutcome,
    EtcdRpc,
};
pub use ids::{
    ClusterNodeId, CreationKey, Epoch, EtcdClusterId, GraphId, LeaseId, LeaseTtl, RequestDigest,
    Revision, TenantId,
};
pub use memory::{Fault, ManualClock, MemoryClient, MemoryControlPlane};
pub use migration::{
    ClaimTicket, CutoverBound, DestinationMove, DestinationStatus, MigrationObserver, Observed,
    SourceMove, SourceStatus, TakeOver, WriteGate,
};
pub use model::{
    CREATION_WINDOW_MS, CatalogEntry, Change, Claim, ClaimRequest, CreateOutcome, CreationEntry,
    CreationRequest, CutoverPosition, Drain, GraphPage, GraphState, LeaseGrant,
    MAX_ADVERTISED_BYTES, MAX_CREATION_ENTRIES_PER_TENANT, MAX_CREATION_KEY_BYTES,
    MAX_MOVE_REASON_BYTES, MAX_RECORD_BYTES, MAX_REPLICAS, MAX_RESERVATIONS_PER_NODE,
    MAX_URL_BYTES, MigrationRecord, MigrationState, MoveRequest, MoveRequestState, NewGraph,
    NewMigration, NewMoveRequest, NodeRegistration, PromotionRequest, ReplicaAck, ReplicaSet,
    ReplicaSetChange, Reservation, ReservationRequest, Room, TransferRequest, Versioned,
    WatchEvent, WatchScope,
};
pub use plane::{BoxFuture, ControlPlane, ControlPlaneResult, CreatedRegistration, Watcher};
pub use rebuild::{CopyContent, CopyPosition, InventoryCopy, InventoryState, NodeInventory};
pub use token::TransferToken;
pub use transfer_step::{TransferStep, TransferStepSignature, TransferStepStatement};
