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
//! - [`recovery`]: the resolution of the moves a restarted node took part
//!   in.
//!
//! Nothing starts a move yet: an operator route is planned (#161).
//!
//! [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md
//! [ADR 0029]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md

// Nothing starts a move yet: the operator route that calls
// `destination::migrate` is planned (#161).
#![cfg_attr(
    not(test),
    expect(dead_code, reason = "the operator route that starts a move is planned")
)]

pub(crate) mod destination;
pub(crate) mod image;
pub(crate) mod listener;
pub(crate) mod peer;
pub(crate) mod recovery;
pub(crate) mod source;
#[cfg(test)]
pub(crate) mod test_support;
pub(crate) mod transfer;
