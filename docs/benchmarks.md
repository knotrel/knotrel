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

**v1.5.0** was measured against v1.4.0 and its qualification is complete with one declared exception. No comparison with v1.4.0 is a regression and no correctness check failed. 1 000 empty graphs take 39.7 MiB of RSS against 881.5 MiB with v1.4.0, and write-ahead log segments are now removed after checkpoints. The declared exception: with 16 query clients the feeder kept 47.3 % of its unloaded rate, below the 50 % target, so under this load it can fall below half of its own rate; v1.4.0 kept 61.4 % in its own qualification, and run side by side in one session both versions kept 53.6 % (−1.0 % events/s [−10.1, +12.7], inconclusive, published as diagnostic evidence). Durable write throughput (−3.7 % [−9.8, +18.2]), the request p99 of single-operation HTTP batches and small-graph time to ready are not resolved; durable write p99 with 1 MiB checkpoints rose from 52.9 to 63.2 ms. In the new cluster mode, turning it on costs no measurable throughput on the owner's path; ownership of a moving graph passes in 41–88 ms (100 000 nodes), while a writer waits the 5 s of `Retry-After` before its retry. The [release notes](releases/v1.5.0-release-notes.md#performance-qualification) list every result, and the [report](https://github.com/knotrel/knotrel-benchmarks/blob/cf8add132f7b7915f9f7b0a1f53bdb2d0a581217/results/v1.5.0-qualification/REPORT.md), the [decision record](https://github.com/knotrel/knotrel-benchmarks/blob/cf8add132f7b7915f9f7b0a1f53bdb2d0a581217/results/v1.5.0-qualification/DECISION.md) and the [campaign](https://github.com/knotrel/knotrel-benchmarks/tree/cf8add132f7b7915f9f7b0a1f53bdb2d0a581217/results/v1.5.0-qualification) hold the full results and evidence.

The previous qualified release is **v1.4.0 versus v1.3.0**, accepted with exceptions; see the [v1.4.0 release notes](releases/v1.4.0-release-notes.md#performance-qualification) and the [performance history](https://github.com/knotrel/knotrel-benchmarks/blob/main/history/performance-history.md).

## Choosing an engine

v1.1.0 adds the experimental `cluster-forest` engine; `compact-bfs` stays the default. Its CF5 qualification compared it with `compact-bfs`, ETT and HDT on one build (`02cba68`), not one release with another. Start from [Choosing an engine](choosing-an-engine.md); the results by workload family, with their limitations, are on the [engine comparison page](https://knotrel.github.io/knotrel-benchmarks/engines/cluster-forest-cf5-02cba68.html).

## Explore the evidence

- [Performance site](https://knotrel.github.io/knotrel-benchmarks/): release-to-release reports from 1.0.0 against v0.9.0 to 1.5.0 against v1.4.0, and engine comparisons.
- [Campaigns](https://knotrel.github.io/knotrel-benchmarks/campaigns.html): every qualification campaign, with its plan, reports and evidence.
- [Performance history](https://github.com/knotrel/knotrel-benchmarks/blob/main/history/performance-history.md): earlier comparisons, each with its own conditions.
- [Benchmark repository](https://github.com/knotrel/knotrel-benchmarks): workloads, tooling and campaign evidence.
- [v0.8.0 release notes](releases/v0.8.0-release-notes.md#performance-qualification): v0.8.0 was not performance-qualified.

Do not combine measurements from different campaigns into a trend without checking their protocols and baselines.
