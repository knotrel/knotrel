# ADR 0025: etcd v3 as the cluster control plane

Status: Accepted on 2026-12-05 (knotrel/knotrel#292). The maintainer chose
etcd v3 on 2026-12-05 (Q1). Issue:
[#161](https://github.com/knotrel/knotrel/issues/161).
Decision 3 amended by the maintainer on 2026-12-07
([amendment](#amendment-of-2026-12-07)).
Decision 3 amended again on 2026-12-24 by
[ADR 0035](0035-per-node-etcd-authentication.md)
([amendment](#amendment-of-2026-12-24-adr-0035)).
Amended on 2026-12-29 by [ADR 0053](0053-rebuilding-the-catalog-and-releasing-copies.md): a data directory may move to another
etcd cluster, by the procedure described there only.

Related: [ADR 0024](0024-whole-graph-distribution.md) (scope),
[ADR 0026](0026-ownership-epochs-and-fencing.md) (what the control plane
stores and how it fences), [ADR 0032](0032-cluster-code-in-the-published-binary.md)
(packaging).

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
3. **Access to etcd** uses TLS with client certificates. The supported
   deployment uses a dedicated etcd whose client CA signs only Knotrel node
   certificates. Any node holding such a certificate can write any Knotrel
   key; per-node key isolation is deferred
   ([amendment](#amendment-of-2026-12-07),
   [ADR 0026](0026-ownership-epochs-and-fencing.md),
   [ADR 0029](0029-migration-transport-trust-boundary.md)).

## Amendment of 2026-12-07

Decided by the maintainer on 2026-12-07. Decision 3 first said that etcd's
access rules let each node write only its own keys. That cannot hold in 1.5:

- Knotrel uses etcd's JSON gateway, which does not use the client
  certificate's common name for etcd's user authentication. With
  authentication enabled, etcd refuses every Knotrel request (checked with
  etcd 3.6.5).
- Claims, catalog entries, tenant counts, moves, transfer tokens and
  reservations are written by whichever node creates, claims or moves a
  graph, so per-node rules could cover only node registrations.

Decision 3 now requires a dedicated etcd whose client CA signs only Knotrel
node certificates, and states that any node holding such a certificate can
write any Knotrel key. Per-node key isolation is deferred to
[#333](https://github.com/knotrel/knotrel/issues/333), together with native mTLS
([#223](https://github.com/knotrel/knotrel/issues/223)).

## Amendment of 2026-12-24 (ADR 0035)

The maintainer accepted [ADR 0035](0035-per-node-etcd-authentication.md).
Decision 3 now reads:

3. **Access to etcd** uses TLS with client certificates. Optionally
   (`KNOTREL_CLUSTER_ETCD_AUTH=password`), it also uses etcd's user
   authentication, with one etcd user per node named by its node ID:
   - The node authenticates on etcd's JSON gateway with a password and sends
     the token on every request.
   - Its etcd client certificate has no common name, because the gateway
     refuses certificates that have one when authentication is on.
   - Three roles let a node write every Knotrel key except operator
     records (`/knotrel/admin/`) and other nodes' registrations:
     - `knotrel-read`: read the prefix;
     - `knotrel-write`: write the prefix except `admin/` and `nodes/`;
     - `knotrel-node-<id>`: write the node's own registration.
   - Only the explicit migration mode (`transition`) runs without a token.
     A node that has seen authentication on stops serving if it is turned
     off, unless root first recorded an intended rollback.
   - etcd does not authorize lease keep-alives. Stopping, dispossessing or
     excluding a node therefore also revokes its lease as root
     ([ADR 0033](0033-node-identity-and-certificate-binding.md) decision 6).
   - The supported deployment keeps a dedicated etcd whose client CA signs
     only Knotrel node certificates.
   - Isolating claims, entries and moves per node is
     [ADR 0037](0037-per-node-write-isolation.md)
     ([#409](https://github.com/knotrel/knotrel/issues/409)).

The JSON gateway stays. A gRPC client is the alternative recorded in ADR 0035
decision 2.

## Alternatives considered

- **An embedded Raft library.** No external service, but Knotrel would own
  consensus code and its failure testing. Rejected.
- **The Kubernetes API (Lease objects).** It ties deployment to Kubernetes
  and is backed by etcd anyway. It can come later with the orchestration of
  [#163](https://github.com/knotrel/knotrel/issues/163).
- **ZooKeeper** adds a JVM service. **Consul**'s licence changed in 2023.
  Rejected.

## Consequences

- Cluster mode needs an etcd cluster, operated and secured by the user.
- The fault-injection tests run on the in-memory implementation, and a
  smaller set runs against a real etcd in CI.
