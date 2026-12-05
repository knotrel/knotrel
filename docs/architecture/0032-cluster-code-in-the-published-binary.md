# ADR 0032: cluster code in the published binary, off by default

Status: Accepted on 2026-12-05 (knotrel/knotrel#292). The maintainer chose
this packaging on 2026-12-05 (Q6), requiring that the published binary
start and serve the single-node configuration without etcd. Issue:
[#161](https://github.com/knotrel/knotrel/issues/161).

Related: [ADR 0024](0024-whole-graph-distribution.md) (opt-in cluster
mode), [ADR 0025](0025-etcd-control-plane.md) (control plane).

## Context

Cluster mode adds the `knotrel-cluster` crate and an etcd client with its
dependencies. Users who never turn cluster mode on must not depend on etcd
or see any change in behavior.

## Decision

1. **The published binary contains the cluster code, off by default.**
2. **Without cluster mode, the binary starts and serves the single-node
   configuration with no etcd anywhere.** It opens no connection, reads no
   cluster setting and waits for no control plane.
3. **The compatibility tests with 1.4 stay.** They run on this binary, and
   cover IDs, cursors, retries and HTTP answers. A test starts the binary
   without etcd and serves requests.

## Alternatives considered

- **A Cargo feature that the published binary leaves out.** Cluster users
  would need a custom build, and the published binary would not be the one
  tested in cluster mode. Rejected.

## Consequences

- The etcd client and its dependencies must pass `deny.toml`. The PR that
  adds them reports their cost in build time and binary size.
- Single-node users ship code they do not run. The qualification #189
  checks that this costs nothing measurable against v1.4.0.
