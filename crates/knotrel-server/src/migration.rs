//! Planned migration of a graph between cluster nodes (experimental, new in
//! 1.5; [ADR 0028] and [ADR 0029]).
//!
//! The coordinator, which decides when the move commits or aborts, lives in
//! `knotrel-cluster` ([`knotrel_cluster::DestinationMove`],
//! [`knotrel_cluster::SourceMove`]). This module moves the data:
//!
//! - [`transfer`]: the copy of a durable graph's checkpoint and log records,
//!   from a source export to a destination copy, over a transport given by
//!   the caller.
//!
//! The internal listener that carries the transfer between nodes, and the
//! write cutover of the request path, are planned (#161).
//!
//! [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md
//! [ADR 0029]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md

// The internal listener (the next change of #161) is the first caller.
#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the internal listener calls it in the next change"
    )
)]

pub(crate) mod transfer;
