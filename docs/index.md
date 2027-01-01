---
layout: home
title: Knotrel Documentation
body_class: home
release: v1.9.0
---
<p class="eyebrow">Architecture</p>

## Where Knotrel fits

<img class="architecture-light" src="diagrams/architecture.svg" alt="Source-managed Knotrel architecture">
<img class="architecture-dark" src="diagrams/architecture-dark.svg" alt="Source-managed Knotrel architecture">

The authoritative source and feeder are external. In source-managed mode, the feeder imports a graph and delivers ordered updates; Knotrel answers queries against its in-memory state. A [reference PostgreSQL feeder](integrations/postgresql-feeder.md) (logical replication, since v0.9.0) shows a complete integration. In standalone mode, clients operate the graph directly. [Architecture details](architecture-site.md).

## Good to know

- **Volatile by design.** The graph lives in memory. After a restart, rebuild or resynchronize from the authoritative source. Since v1.4.0 (experimental, opt-in): [durable graphs](http-api.md#durable-graphs-experimental-new-in-14) keep their own write-ahead log, with [backup and restore](http-api.md#backup-and-restore-experimental-new-in-14).
- **One node by default.** Since v1.5.0 (experimental, opt-in): [cluster mode](http-api.md#cluster-mode-experimental-new-in-15) spreads whole created graphs over several nodes that agree on ownership through etcd, with planned moves and drains. Since v1.9.0 a durable graph can have [replicas](cluster-deployment.md#replicated-graphs) on other nodes; an operator decides when one takes over, and there is no automatic failover. See the [cluster deployment guide](cluster-deployment.md) and, for control-plane layout 2 (experimental, new in 1.8.0), the [cluster operations guide](cluster-operations.md). The Rust client [`knotrel-client`](rust-client.md) follows owner hints.
- **No built-in authentication by default.** Place Knotrel behind a trusted boundary or gateway; see the [deployment guide](deployment.md) and the [threat model](threat-model.md). Since v1.3.0 (experimental): optional [gateway-verified identity](http-api.md#authentication-opt-in). Since v1.9.0 (experimental): optional [TLS on the client listener](deployment.md#tls-on-the-client-listener), with clients identified by certificate.
{: .callouts}

Future work is tracked in [versioned GitHub issues](https://github.com/knotrel/knotrel/issues/183).
