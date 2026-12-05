# ADR 0025: etcd v3 as the cluster control plane

Status: Accepted on 2026-12-05 (knotrel/knotrel#292). The maintainer chose
etcd v3 (Q1) and a published binary that contains the cluster code, off by
default (Q6), on 2026-12-05. Issue:
[#161](https://github.com/knotrel/knotrel/issues/161).

Related: [ADR 0024](0024-whole-graph-distribution.md) (scope),
[ADR 0026](0026-ownership-epochs-and-fencing.md) (what the control plane
stores and how it fences).

## Context

Cluster mode ([ADR 0024](0024-whole-graph-distribution.md)) needs one
authority for these facts:

- which node owns each created graph, and under which epoch;
- which nodes belong to the cluster;
- the progress of each migration;
- the creation idempotency entries of ADR 0022, which must hold whichever
  node receives a retry.

That authority must offer linearizable reads, compare-and-set transactions,
leases with a time-to-live, and watches. Knotrel should not implement a
consensus algorithm of its own.

## Decision

1. **The control plane is an external etcd v3 cluster.** Knotrel uses its
   transactions on key revisions, its leases and its watches.
2. **A new crate, `knotrel-cluster`, holds the control-plane code.** It
   contains:
   - a `ControlPlane` trait that states the primitives above;
   - the etcd implementation;
   - a deterministic in-memory implementation with a controllable clock,
     used by the fault-injection tests.

   The server depends on it. `knotrel-core` and `knotrel-runtime` do not
   depend on the etcd client: the runtime receives ownership through a
   small interface of its own.
3. **The published binary contains the cluster code, off by default (Q6).**
   Without cluster mode, the binary starts and serves the single-node
   configuration with no etcd anywhere: it opens no connection, reads no
   cluster setting and waits for no control plane. A test starts the
   published binary without etcd and serves requests.
4. **Access to etcd** uses TLS with client certificates given by file path.
   etcd's access rules let each node write only its own keys
   ([ADR 0026](0026-ownership-epochs-and-fencing.md),
   [ADR 0029](0029-migration-transport-trust-boundary.md)).

## Alternatives considered

- **An embedded Raft library.** No external service, but Knotrel would own
  consensus code and its failure testing. Rejected.
- **The Kubernetes API (Lease objects).** It ties deployment to Kubernetes
  and is backed by etcd anyway. It can come later with the orchestration of
  [#163](https://github.com/knotrel/knotrel/issues/163).
- **ZooKeeper** adds a JVM service. **Consul**'s licence changed in 2023.
  Rejected.
- **A Cargo feature that the published binary leaves out.** Cluster users
  would need a custom build. Rejected (Q6).

## Consequences

- Cluster mode needs an etcd cluster, operated and secured by the user.
- The etcd client and its dependencies must pass `deny.toml`. The PR that
  adds them reports their cost in build time and binary size.
- The fault-injection tests run on the in-memory implementation, and a
  smaller set runs against a real etcd in CI.
