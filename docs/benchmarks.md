---
layout: default
title: Benchmarks
---
# Benchmarks and performance

Knotrel publishes reproducible workloads and release comparison evidence in the [knotrel-benchmarks repository](https://github.com/knotrel/knotrel-benchmarks). Results depend on the graph, workload, engine, hardware and configuration; they are not a general performance guarantee.

<div class="actions doc-actions">
  <a class="button primary" href="https://knotrel.github.io/knotrel-benchmarks/"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M4 20V10M10 20V4M16 20v-7M22 20H2"/></svg>Performance site</a>
  <a class="button" href="https://github.com/knotrel/knotrel-benchmarks"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="m8 7-5 5 5 5M16 7l5 5-5 5M14 4l-4 16"/></svg>Benchmark repository</a>
</div>
<p class="actions-note">The performance site publishes release-to-release reports from 1.0.0, and engine comparisons on one build.</p>

## Current release

**v1.7.0** is the latest release with a performance qualification. v1.8.0 has none: its [release notes](releases/v1.8.0-release-notes.md#performance) give figures from short development runs on one Mac. v1.7.0 was measured against v1.6.0. Only the PostgreSQL feeder changed, so only the feeder was measured. Feeder catch-up under query load was measured side by side with v1.6.0 in 12 pairs, each version with its own feeder: v1.7.0 kept 82.4 % of its unloaded rate with 16 query clients (target 50 %) and 67.6 % with 64 (target 25 %), and every pair met both targets, so the exception carried since v1.5.0 is closed; pair by pair at 16 clients, v1.7.0 processed 52.9 % more events per second than v1.6.0 [+21.2, +73.2]. With the same server, the 1.7.0 feeder applies a backlog 63.3 % faster than the 1.6.0 feeder with 16 query clients and 48.5 % faster with 64; the catch-up is about a third shorter, and the queries completed over 2, 5 and 20 s are unchanged within 1.2 %. While the catch-up lasts, queries are slower: with 16 clients, 27.1 % fewer query requests per second and a p95 latency 49.7 % higher (median of the paired changes; 1.12 to 1.56 ms between the medians). Once the feeder is ready, query throughput and p99 latency stay within the targets (99.4–99.8 % and 97.6–101.0 % of v1.6.0). The [release notes](releases/v1.7.0-release-notes.md#performance-qualification) list every result, and the [report](https://github.com/knotrel/knotrel-benchmarks/blob/086745cef56702ab87b3f994c148e3398f379941/results/v1.7.0-qualification/REPORT.md) and the [decision record](https://github.com/knotrel/knotrel-benchmarks/blob/086745cef56702ab87b3f994c148e3398f379941/results/v1.7.0-qualification/DECISION.md) hold the full results.

The previous qualified release is **v1.6.0 versus v1.5.0**, complete with one continuing exception, now closed by v1.7.0; see the [v1.6.0 release notes](releases/v1.6.0-release-notes.md#performance-qualification) and the [performance history](https://github.com/knotrel/knotrel-benchmarks/blob/main/history/performance-history.md).

## Choosing an engine

v1.1.0 adds the experimental `cluster-forest` engine; `compact-bfs` stays the default. Its CF5 qualification compared it with `compact-bfs`, ETT and HDT on one build (`02cba68`), not one release with another. Start from [Choosing an engine](choosing-an-engine.md); the results by workload family, with their limitations, are on the [engine comparison page](https://knotrel.github.io/knotrel-benchmarks/engines/cluster-forest-cf5-02cba68.html).

## Compared with PostgreSQL and Neo4j

Knotrel 1.7.0 was compared with PostgreSQL 18 and Neo4j Community 2026.11 on the same generated graphs and operations, under a protocol fixed in advance. The result depends on the workload, and no summary statement prefers a system:

- **Read-only queries:** Knotrel was usually faster. On graphs with small components PostgreSQL can be faster.
- **Many durable writes together with queries:** Neo4j kept up better.
- **Loading a graph:** PostgreSQL was faster.

Everything ran on one laptop with macOS; nothing was measured on Linux or over a network. Knotrel ran with the experimental `cluster-forest` engine, not its default. The comparison was made by Knotrel's author.

Read the [results](https://knotrel.github.io/knotrel-benchmarks/external/ext-connectivity-v1.7.0.html) and the [paper with its highlights](https://knotrel.github.io/knotrel-benchmarks/external/ext-connectivity-v1.7.0-paper.html), or get the [data](https://doi.org/10.5281/zenodo.25598809) to check the numbers yourself.

## Explore the evidence

- [Performance site](https://knotrel.github.io/knotrel-benchmarks/): release-to-release reports from 1.0.0 against v0.9.0 to 1.7.0 against v1.6.0, and engine comparisons.
- [Campaigns](https://knotrel.github.io/knotrel-benchmarks/campaigns.html): every qualification campaign, with its plan, reports and evidence.
- [Performance history](https://github.com/knotrel/knotrel-benchmarks/blob/main/history/performance-history.md): earlier comparisons, each with its own conditions.
- [Benchmark repository](https://github.com/knotrel/knotrel-benchmarks): workloads, tooling and campaign evidence.
- [v0.8.0 release notes](releases/v0.8.0-release-notes.md#performance-qualification): v0.8.0 was not performance-qualified.

Do not combine measurements from different campaigns into a trend without checking their protocols and baselines.
