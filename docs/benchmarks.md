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

**v1.4.0** was measured against v1.3.0: the qualification is **accepted with exceptions**, on candidate `15eb118`, whose release code it ships. The `cluster-forest` cells were re-measured on `15eb118` (9 PASS, 1 timer-limited of 10); the other results were measured on `be53ba3` and carried over unchanged paths. One deciding result is a REGRESSION accepted by name as a code-placement effect: the warmed sparse traversal V1 core cell, +11.1 % [+6.3, +17.6] against 10 % on `be53ba3` (+5.5 %, descriptive, on `15eb118`). Two inconclusive results, eleven timer-limited metrics and two unresolved or inconclusive HTTP results are accepted with disclosure; HTTP batch `b64` is PASS on `be53ba3` and UNRESOLVED in the descriptive repetition on `15eb118`, and both outcomes are published. All 23 deciding lifecycle cells pass, and hub 10k `events` stays unqualified. On the host tested, disk sync limited durable writes and no throughput gain from group commit was observed; an empty graph took about 0.85–0.87 MiB of RSS against a fixed accounting share of 64 KiB; `hdt` exceeded its observed graph budget by 1.1 %; no WAL segment removal was observed in the 60-second window, and the time to reclaim the space is still to be quantified. The [decision record](https://github.com/knotrel/knotrel-benchmarks/blob/06dc7704bc819b3c2f4074cb36fdc75a6eacbf85/results/v1.4.0-qualification/DECISION.md) and the [campaign](https://github.com/knotrel/knotrel-benchmarks/tree/06dc7704bc819b3c2f4074cb36fdc75a6eacbf85/results/v1.4.0-qualification) hold the plan, reports and evidence, and the [release notes](releases/v1.4.0-release-notes.md#performance-qualification) list every exception next to its verdict.

The previous qualified release is **v1.3.0 versus v1.2.0**, accepted with exceptions; see the [v1.3.0 release notes](releases/v1.3.0-release-notes.md#performance-qualification) and the [performance history](https://github.com/knotrel/knotrel-benchmarks/blob/main/history/performance-history.md).

## Choosing an engine

v1.1.0 adds the experimental `cluster-forest` engine; `compact-bfs` stays the default. Its CF5 qualification compared it with `compact-bfs`, ETT and HDT on one build (`02cba68`), not one release with another. Start from [Choosing an engine](choosing-an-engine.md); the results by workload family, with their limitations, are on the [engine comparison page](https://knotrel.github.io/knotrel-benchmarks/engines/cluster-forest-cf5-02cba68.html).

## Explore the evidence

- [Performance site](https://knotrel.github.io/knotrel-benchmarks/): release-to-release reports from 1.0.0 against v0.9.0 (1.3.0 against v1.2.0 is the latest published there; the 1.4.0 report is linked above), and engine comparisons.
- [Campaigns](https://knotrel.github.io/knotrel-benchmarks/campaigns.html): every qualification campaign, with its plan, reports and evidence.
- [Performance history](https://github.com/knotrel/knotrel-benchmarks/blob/main/history/performance-history.md): earlier comparisons, each with its own conditions.
- [Benchmark repository](https://github.com/knotrel/knotrel-benchmarks): workloads, tooling and campaign evidence.
- [v0.8.0 release notes](releases/v0.8.0-release-notes.md#performance-qualification): v0.8.0 was not performance-qualified.

Do not combine measurements from different campaigns into a trend without checking their protocols and baselines.
