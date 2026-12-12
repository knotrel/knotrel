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

**v1.6.0** was measured against v1.5.0 on the paths that changed since v1.5.0: the HTTP request and feeder paths, through the `http` and `bytes` updates, and the cluster-mode answer to requests sent to a node that does not own the graph. The six request and feeder workloads pass, 12 of 12 measurements, with every throughput and p99 change within 1.5 % of v1.5.0 except one p99 that improved by 2.9 %. Feeder catch-up under 16 query clients was measured side by side with v1.5.0 in 12 pairs: v1.6.0 kept 49.5 % of its unloaded rate, below the 50 % target, so the v1.5.0 exception still applies; in the same run v1.5.0 kept 56.5 %, and the pair-by-pair difference at 16 clients (−3.7 % events/s [−13.6, +2.3]) is not resolved. In cluster mode, each 421 answer costs etcd about half the CPU of v1.5.0 with one client and about one sixteenth with 16 clients, where 21 168–21 721 answers per second are served against 5 327–5 480 with v1.5.0. The [release notes](releases/v1.6.0-release-notes.md#performance-qualification) list every result, and the [report](https://github.com/knotrel/knotrel-benchmarks/blob/0c2d6da9b1fc2b9f1a026efaa2e3ee8cf60f563f/results/v1.6.0-qualification/REPORT.md) and the [decision record](https://github.com/knotrel/knotrel-benchmarks/blob/0c2d6da9b1fc2b9f1a026efaa2e3ee8cf60f563f/results/v1.6.0-qualification/DECISION.md) hold the full results.

The previous qualified release is **v1.5.0 versus v1.4.0**, complete with one declared exception; see the [v1.5.0 release notes](releases/v1.5.0-release-notes.md#performance-qualification) and the [performance history](https://github.com/knotrel/knotrel-benchmarks/blob/main/history/performance-history.md).

## Choosing an engine

v1.1.0 adds the experimental `cluster-forest` engine; `compact-bfs` stays the default. Its CF5 qualification compared it with `compact-bfs`, ETT and HDT on one build (`02cba68`), not one release with another. Start from [Choosing an engine](choosing-an-engine.md); the results by workload family, with their limitations, are on the [engine comparison page](https://knotrel.github.io/knotrel-benchmarks/engines/cluster-forest-cf5-02cba68.html).

## Explore the evidence

- [Performance site](https://knotrel.github.io/knotrel-benchmarks/): release-to-release reports from 1.0.0 against v0.9.0 to 1.6.0 against v1.5.0, and engine comparisons.
- [Campaigns](https://knotrel.github.io/knotrel-benchmarks/campaigns.html): every qualification campaign, with its plan, reports and evidence.
- [Performance history](https://github.com/knotrel/knotrel-benchmarks/blob/main/history/performance-history.md): earlier comparisons, each with its own conditions.
- [Benchmark repository](https://github.com/knotrel/knotrel-benchmarks): workloads, tooling and campaign evidence.
- [v0.8.0 release notes](releases/v0.8.0-release-notes.md#performance-qualification): v0.8.0 was not performance-qualified.

Do not combine measurements from different campaigns into a trend without checking their protocols and baselines.
