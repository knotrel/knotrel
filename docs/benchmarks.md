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

**v1.4.0** was measured against v1.3.0 and its qualification is **accepted with exceptions**. No correctness check failed. A `cluster-forest` update slowdown found before release was fixed, and feeder catch-up under query load now passes in the default configuration (61.4 % at 16 clients against 50 %). One result is slower than allowed and accepted: warmed sparse traversal on `compact-workspace`, +11.1 % [+6.3, +17.6] against a 10 % tolerance, with unchanged query code (a code-placement effect). A few HTTP and update results are not resolved, and hub feeds of 10 000 events stay outside the qualified scope. On the host tested, disk sync limited durable writes and group commit showed no throughput gain; an empty graph took about 0.85–0.87 MiB of RSS against a fixed accounting share of 64 KiB; `hdt` exceeded its graph budget by up to 1.1 %; how long it takes to reclaim write-ahead log space is not yet measured. The [release notes](releases/v1.4.0-release-notes.md#performance-qualification) list every exception, and the [decision record](https://github.com/knotrel/knotrel-benchmarks/blob/06dc7704bc819b3c2f4074cb36fdc75a6eacbf85/results/v1.4.0-qualification/DECISION.md) and the [campaign](https://github.com/knotrel/knotrel-benchmarks/tree/06dc7704bc819b3c2f4074cb36fdc75a6eacbf85/results/v1.4.0-qualification) hold the full results and evidence.

The previous qualified release is **v1.3.0 versus v1.2.0**, accepted with exceptions; see the [v1.3.0 release notes](releases/v1.3.0-release-notes.md#performance-qualification) and the [performance history](https://github.com/knotrel/knotrel-benchmarks/blob/main/history/performance-history.md).

## Choosing an engine

v1.1.0 adds the experimental `cluster-forest` engine; `compact-bfs` stays the default. Its CF5 qualification compared it with `compact-bfs`, ETT and HDT on one build (`02cba68`), not one release with another. Start from [Choosing an engine](choosing-an-engine.md); the results by workload family, with their limitations, are on the [engine comparison page](https://knotrel.github.io/knotrel-benchmarks/engines/cluster-forest-cf5-02cba68.html).

## Explore the evidence

- [Performance site](https://knotrel.github.io/knotrel-benchmarks/): release-to-release reports from 1.0.0 against v0.9.0 to 1.4.0 against v1.3.0, and engine comparisons.
- [Campaigns](https://knotrel.github.io/knotrel-benchmarks/campaigns.html): every qualification campaign, with its plan, reports and evidence.
- [Performance history](https://github.com/knotrel/knotrel-benchmarks/blob/main/history/performance-history.md): earlier comparisons, each with its own conditions.
- [Benchmark repository](https://github.com/knotrel/knotrel-benchmarks): workloads, tooling and campaign evidence.
- [v0.8.0 release notes](releases/v0.8.0-release-notes.md#performance-qualification): v0.8.0 was not performance-qualified.

Do not combine measurements from different campaigns into a trend without checking their protocols and baselines.
