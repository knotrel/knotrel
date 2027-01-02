# knotrel-cluster

The cluster control plane of Knotrel.

[![License: ELv2](https://img.shields.io/badge/License-Elastic%202.0-blue.svg)](LICENSE.md)

**Experimental, new in 1.5.** This crate is part of cluster mode, which is
off by default and experimental. Its whole public API is
classified Experimental and may change in a minor release
([stability](https://github.com/knotrel/knotrel/blob/main/docs/stability.md)).

Cluster mode distributes whole created graphs over several Knotrel nodes,
each graph owned by one node at a time
([ADR 0024](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0024-whole-graph-distribution.md)).
It is off by default: a server without it never uses this crate, opens no
connection and reads no cluster setting. The facts the nodes must agree on
live in one external authority, an etcd v3 cluster
([ADR 0025](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0025-etcd-control-plane.md)).

## What the control plane holds

- **Catalog entries** of created graphs: tenant, record, owner, ownership
  epoch and state (`loading`, `active`, `deleting`).
- **Node registrations**, each bound to the node's single lease.
- **Ownership claims**, one per graph, bound to the owner's lease: a claim
  disappears when its owner releases it or its lease expires, and every
  claim takes a new epoch
  ([ADR 0026](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md)).
- **Migration records**, with a commit and an abort that exclude each other
  ([ADR 0028](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md)).
- **Creation idempotency entries**, with the window of a single server made
  cluster-wide
  ([ADR 0030](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md)).
- **Transfer tokens** of migrations
  ([ADR 0029](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md)).

## Pieces

- `ControlPlane`: every primitive as one atomic transaction, with its
  preconditions documented. An error says whether the transaction may have
  been applied, which the fencing rules depend on.
- `MemoryControlPlane`: a deterministic in-memory implementation with a
  controllable clock (`ManualClock`) and per-node fault injection (a cut-off
  connection, a request that is not delivered, an answer that is lost), for
  tests.
- `EtcdControlPlane`: the implementation on an etcd v3 cluster (3.5 or
  later). Each node authenticates with its own TLS client certificate, given
  by file path in `EtcdConfig`. Every write reads the values its
  preconditions depend on and commits only if none of them changed, so the
  preconditions are the same code as the in-memory implementation's. Claims
  and registrations are attached to the node's etcd lease. It talks to
  etcd's JSON gateway over HTTP/1.1, so building it needs no Protocol
  Buffers compiler. When etcd requires client certificates, its server
  certificate must allow client authentication too, because the gateway
  uses it to call etcd itself.
  `EtcdControlPlane::with_observer` reports each request it sends to an
  `EtcdObserver`: the gateway call (`EtcdRpc`), how it ended
  (`EtcdOutcome`) and how long it took, and each authentication with its
  reason (`EtcdAuthReason`) and outcome (`EtcdAuthOutcome`), for metrics.
- `EtcdAuth` and `EtcdControlPlane::connect_with_auth` (new in
  1.8): per-node etcd authentication. Each node signs in as its own
  etcd user with a password file and sends a token with every request;
  etcd roles keep node registrations and operator records apart. The client
  certificate must then have no common name. `ControlPlane::probe_auth`
  reports whether authentication is still on (`AuthProbe`); after it finds
  authentication turned off without the operator's rollback record, the
  client refuses every other request until it is on again.
- `EtcdLayout2` (new in 1.8): control-plane layout 2, where
  each node is an etcd user that writes only its own keys and the operator
  alone writes the shared records (#409, ADR 0037).
  `EtcdControlPlane::layout_version` reads which layout etcd holds;
  `NodeSigningKey` loads the node's Ed25519 handover-signing key;
  `probe_max_txn_ops` and `max_nodes_for_max_txn_ops` bound the node count
  by etcd's `--max-txn-ops` (41 nodes at its default of 128);
  `EtcdLayout2::check_write_role` lets a node find that the operator
  excluded it, and `EXCLUSION_WAIT` is the operator's wait after an
  exclusion.
- `ReplicaSet`, `ReplicaSetChange` and `PromotionRequest` (new in 1.9, layout 2
  only): the nodes that keep copies of a graph, which of them are in sync, and
  the promotion of one of them to owner, which the operator assigns first.
- `NodeInventory` and `CatalogRebuild` (new in 1.9): rebuilding the catalog on
  a new etcd from what the nodes have on disk, after the old etcd was lost.
- `DestinationMove`, `SourceMove` and `MigrationObserver`: the coordinator
  of a planned move. The destination opens the move, commits once its copy
  reaches the source's final position, and claims the next epoch only after
  the source's claim is gone. The source suspends writes for at most the
  cutover bound (`CutoverBound`, 5 s by default), then resumes after an
  abort or hands over after a commit. When the outcome cannot be read,
  writes stay suspended: the bound's expiry never gives the graph to
  another node. Each party reports the answer its node gives for the graph
  (`WriteGate`).

The crate depends on no other Knotrel crate: identifiers are validated text,
and graph records are opaque to it.

## License

Elastic License 2.0 (ELv2). See [LICENSE.md](LICENSE.md).
