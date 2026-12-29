//! Planned migration of a graph between cluster nodes (experimental, new in
//! 1.5; [ADR 0028] and [ADR 0029]).
//!
//! The coordinator, which decides when the move commits or aborts, lives in
//! `knotrel-cluster` ([`knotrel_cluster::DestinationMove`],
//! [`knotrel_cluster::SourceMove`]). This module moves the data:
//!
//! - [`transfer`]: the copy of a durable graph's checkpoint and log records,
//!   from a source export to a destination copy, over a transport given by
//!   the caller;
//! - [`listener`]: the source's internal listener, which serves the
//!   transfer over HTTP;
//! - [`peer`]: the destination's transport to that listener;
//! - [`source`]: the source's write cutover, which stops admitting writes,
//!   lets admitted ones finish and records the final position;
//! - [`image`]: the moves of `source_managed` graphs, as one snapshot;
//! - [`destination`]: the destination's side, which coordinates the move,
//!   copies, commits and takes the graph over;
//! - [`drain`]: a drained node's requests to move its graphs away
//!   (`POST /v1/cluster/nodes/{node}/drain`);
//! - [`recovery`]: the resolution of the moves a restarted node took part
//!   in;
//! - [`requests`]: the moves operators request
//!   (`POST /v1/cluster/graphs/{graph_id}/move`), carried out by their
//!   destination.
//!
//! [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md
//! [ADR 0029]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md

#[cfg(test)]
mod client_tests;
pub(crate) mod destination;
pub(crate) mod drain;
pub(crate) mod image;
pub(crate) mod listener;
#[cfg(test)]
mod mtls_tests;
pub(crate) mod peer;
pub(crate) mod recovery;
pub(crate) mod requests;
pub(crate) mod source;
#[cfg(test)]
pub(crate) mod test_support;
pub(crate) mod transfer;
pub(crate) mod via_source;
