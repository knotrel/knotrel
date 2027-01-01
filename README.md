# Knotrel

[![Version](https://img.shields.io/github/v/release/knotrel/knotrel?color=blue&label=version)](https://github.com/knotrel/knotrel/releases)
[![License: ELv2](https://img.shields.io/badge/License-Elastic%202.0-blue.svg)](LICENSE.md)
[![CI](https://github.com/knotrel/knotrel/actions/workflows/ci.yml/badge.svg)](https://github.com/knotrel/knotrel/actions/workflows/ci.yml)
[![Lint](https://github.com/knotrel/knotrel/actions/workflows/lint.yml/badge.svg)](https://github.com/knotrel/knotrel/actions/workflows/lint.yml)
[![Vulnerabilities](https://github.com/knotrel/knotrel/actions/workflows/vulnerabilities.yml/badge.svg)](https://github.com/knotrel/knotrel/actions/workflows/vulnerabilities.yml)
[![Coverage](https://codecov.io/gh/knotrel/knotrel/branch/main/graph/badge.svg)](https://codecov.io/gh/knotrel/knotrel)
[![Quality Gate](https://sonarcloud.io/api/project_badges/measure?project=knotrel_knotrel&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=knotrel_knotrel)
[![Security Rating](https://sonarcloud.io/api/project_badges/measure?project=knotrel_knotrel&metric=security_rating)](https://sonarcloud.io/summary/new_code?id=knotrel_knotrel)
[![Reliability Rating](https://sonarcloud.io/api/project_badges/measure?project=knotrel_knotrel&metric=reliability_rating)](https://sonarcloud.io/summary/new_code?id=knotrel_knotrel)

**Know whether your network stays connected as its topology changes.**

Knotrel is an in-memory engine for exact connectivity in undirected graphs.
Add or remove connections, take nodes offline and restore them, then check
whether two endpoints remain connected. Use it as a Rust library or an HTTP
service alongside your existing database.

**Latest release: [v1.9.0](https://github.com/knotrel/knotrel/releases/tag/v1.9.0)**
(stable contract: the public Rust API, the `/v1` HTTP API and feeder protocol,
the stable variables and metrics follow the [compatibility
policy](docs/compatibility.md) for the whole 1.x series). Node/edge lifecycle
is opt-in and supported on `compact-bfs` (and, since 1.1, on the
experimental `cluster-forest`). v1.9.0 answers queries of a durable graph
while a write is being synced to disk, and loads and restarts durable graphs
faster. It adds, all experimental and off by default, copies of a graph on other
cluster nodes, one of which an operator can make the owner when a node is lost,
and TLS on the client listener, with clients identified by certificate
([release notes](docs/releases/v1.9.0-release-notes.md)). v1.8.0 made durable
graphs load faster over several connections, added an experimental bulk import
of a whole graph, and made cluster mode safer with per-node etcd
authentication, mutual TLS between nodes and a control-plane layout where each
node writes only its own etcd keys
([v1.8.0 notes](docs/releases/v1.8.0-release-notes.md)). v1.7.0 made the
PostgreSQL feeder catch up with a backlog much faster while the server answers
queries: with 16 query clients it keeps 82 % of its unloaded rate, against
about half in v1.6.0
([v1.7.0 notes](docs/releases/v1.7.0-release-notes.md)). v1.6.0 made cluster
nodes own their graphs again within seconds after a graceful restart, lowered
the etcd cost of requests sent to the wrong node, and let `knotrel-client`
retry a request on another node when the first one is shutting down
([v1.6.0 notes](docs/releases/v1.6.0-release-notes.md)). v1.5.0 added, both
experimental and opt-in, cluster mode, which spreads created graphs over
several nodes that agree on ownership through etcd, with planned moves,
drains and the recovery of a lost node's graphs, and `knotrel-client`, the
official Rust client of the HTTP API
([v1.5.0 notes](docs/releases/v1.5.0-release-notes.md)).

## Architecture

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/architecture-dark.svg">
  <img src="docs/diagrams/architecture.svg" alt="Source-managed Knotrel architecture">
</picture>

A feeder connects an external authoritative source to the in-memory server.
See the [architecture guide](docs/architecture-site.md) and
[documentation site](https://knotrel.github.io/knotrel/).

## Quickstart: a failure and a recovery

Two routes connect a source to a destination:

```text
             A (2)
            /     \
Source (1)         Destination (4)
            \     /
             B (3)
```

Take A offline: B keeps the endpoints connected. Take B offline too: the
connection is lost. Restore A: the connection returns without recreating its
configured edges.

Download and extract the **v1.9.0** server for your platform from the
[release assets](https://github.com/knotrel/knotrel/releases/tag/v1.9.0),
[verify its checksum](#installing-a-release), and clone this repository for the
example. With Python 3.9 or newer, run from the repository root:

```sh
python3 examples/quickstart/network_demo.py /absolute/path/to/knotrel-server
# Windows: py examples/quickstart/network_demo.py C:\path\to\knotrel-server.exe
```

Expected output:

```text
Two available paths: connected=true
A offline; B still available: connected=true
A and B offline: connected=false
A restored: connected=true
PASS: all expected responses verified; temporary server will stop.
```

The [script](examples/quickstart/network_demo.py) checks every HTTP response,
starts its own server on an automatically assigned loopback port, and stops it
on completion or failure. It explicitly uses standalone mode, `compact-bfs`
and `KNOTREL_TOPOLOGY_LIFECYCLE=true`. No existing graph is modified. This is
volatile demo state: exiting the process loses the graph.

To build the current checkout instead, use
`cargo build --release --locked -p knotrel-server`, then pass
`target/release/knotrel-server` to the same script (`.exe` on Windows).
CI runs this exact script against the built server.

This demonstrates **topological connectivity**, not electrical power flow,
voltage, protection behavior or whether a customer actually has power. The
[power-grid tutorial](docs/tutorials/power-grid.md) provides a larger example.
In [road closures](examples/road-closures/README.md), a flood closes roads and
the script finds which villages can no longer reach the hospital.

## When Knotrel helps

- Devices and connections go out of service and return, while applications
  repeatedly ask whether endpoints still have a path between them.
- You need exact connectivity in the currently applied graph, with explicit
  versions and source synchronization rather than periodic recomputation.
- You want an embedded Rust library or a local HTTP service alongside your
  authoritative database.

For insertion-only graphs, union-find may suffice. For infrequent queries,
BFS or DFS over your existing data may be simpler. Knotrel does not provide
persistent graph storage, directed reachability or electrical simulation.

## Rust library

`knotrel-core` is synchronous and has no HTTP or async dependencies.

```toml
[dependencies]
knotrel-core = "1.9"
```

```rust
use knotrel_core::{ConnectivityGraph, EngineConfig};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut graph = ConnectivityGraph::new(EngineConfig::CompactBfs);

    graph.add_node(1)?;
    graph.add_node(2)?;
    graph.link(1, 2)?;

    assert!(graph.connected(1, 2)?);

    graph.cut(1, 2)?;
    assert!(!graph.connected(1, 2)?);

    Ok(())
}
```

See runnable Cargo examples in [`crates/knotrel-core/examples`](crates/knotrel-core/examples):
- `cargo run -p knotrel-core --example basic`
- `cargo run -p knotrel-core --example bulk_import`
- `cargo run -p knotrel-core --example engine_selection`

To talk to a running server from Rust instead, use `knotrel-client`
(experimental, new in 1.5): an asynchronous client with owner routing for
cluster mode. See [Using Knotrel from Rust](docs/rust-client.md), which also
explains when to pick which crate.

## Integration model

- **Your database or event source owns the authoritative graph.** Knotrel holds
  derived, reconstructible state in memory. (Experimental, new in
  1.4: graphs created with `mode: durable` keep their own write-ahead log; see
  [durable graphs](docs/http-api.md#durable-graphs-experimental-new-in-14).)
- **Restart means rebuild** (by default). All graph data is lost when the
  process exits, except for the experimental durable graphs and snapshots;
  restarting with another engine does not migrate data. In source-managed mode
  (`KNOTREL_MODE=source_managed`) an external feeder publishes a snapshot and
  then ordered events, and readiness reports `uninitialized` until it does.
- **The reference feeder is an example, not a production connector.**
  [`external_feeder`](crates/knotrel-server/examples/external_feeder.rs) and the
  [example container](examples/container/) demonstrate the protocol; adapting it
  to your source, retention and ownership rules is your responsibility.

See the [integration contract](docs/integration-contract.md) and the
[deployment runbook](docs/deployment.md) for sessions, leases, readiness states
and the restart/rebuild procedure.

> **Security boundary:** Knotrel has **no built-in authentication, authorization
> or TLS** by default. Anyone who can reach the listener can read and mutate the graph.
> Since v1.3.0 (experimental): `KNOTREL_AUTH=gateway-identity`
> authorizes each request from an identity that a trusted gateway verifies and
> forwards ([authentication](docs/http-api.md#authentication-opt-in)); it does not
> make untrusted exposure supported. Graph resources (`/v1/graphs`, same
> release, experimental) are scoped to the tenant of that identity
> ([graph resources](docs/http-api.md#graph-resources-experimental-new-in-13)).
> Since v1.9.0 (experimental): `KNOTREL_TLS=server` encrypts the listener, and
> `KNOTREL_AUTH=client-certificate` identifies known clients without a gateway
> ([TLS on the client listener](docs/deployment.md#tls-on-the-client-listener)). It
> listens on loopback by default and refuses a non-loopback address unless
> `KNOTREL_ALLOW_NON_LOOPBACK=true`. Run it inside a trusted deployment boundary,
> or behind an external gateway that you configure separately; no gateway is
> included or configured by Knotrel. A private network alone is not sufficient;
> see the [trust model](docs/http-api.md#trust-model) and the
> [threat model](docs/threat-model.md). Report vulnerabilities as described in
> [SECURITY.md](SECURITY.md).

## Choosing an engine

Select an engine with `KNOTREL_ENGINE` (server) or
[`EngineConfig`](crates/knotrel-core/src/configuration.rs) (library). No engine
is fastest for every topology and operation mix; measure your own workload.
**[Choosing an engine](docs/choosing-an-engine.md)** is the canonical guide:
when to try each engine, what the library and the server offer, verified
examples and how to go back to `compact-bfs`.

| Engine | Status | Costs (logical) | Consider it for | Design |
| --- | --- | --- | --- | --- |
| `compact-bfs` / `EngineConfig::CompactBfs` | **Default** | Queries $O(V + E)$ worst case; link/cut $O(\deg u + \deg v)$ amortized; memory $O(V + E)$ | General and mutation-heavy workloads; simplest, lowest memory | [ADR 0004](docs/architecture/0004-compact-core.md) |
| `ett` / `EngineConfig::EulerTour` | Experimental engine with a stable interface ([compatibility](docs/compatibility.md#22-stable-interface-experimental-engine)), opt-in | Queries $O(\log V)$; tree cuts may scan non-tree edges of the smaller side | Query-heavy workloads on tree-like topologies | [ADR 0005](docs/architecture/0005-experimental-euler-tour-forest.md), [0006](docs/architecture/0006-candidate-pruning.md) |
| `hdt` / `EngineConfig::Hdt` | Experimental engine with a stable interface ([compatibility](docs/compatibility.md#22-stable-interface-experimental-engine)), opt-in | Queries $O(\log V)$; updates $O(\log^2 V)$ amortized; memory $O(E + V \log V)$ | Dense graphs with frequent bridge cuts | [ADR 0008](docs/architecture/0008-experimental-hdt.md) |
| `cluster-forest` / `EngineConfig::ClusterForest` | **New in 1.1.0.** Experimental engine with a stable interface, opt-in; supports node and edge lifecycle | Queries $O(\log N)$; updates $O(\log^2 N)$ amortized by the project's derivation, not a published theorem; memory $O(V + E)$ | Query-heavy workloads where `compact-bfs` searches; dense bridge churn ([guide](docs/choosing-an-engine.md#when-to-try-cluster-forest)) | [ADR 0014](docs/architecture/0014-cluster-forest-backend.md) |

Library callers can also reuse traversal scratch space with the opt-in
`BfsWorkspace`, and compare against the original ordered-adjacency
`ReferenceGraph`. Bounds describe internal structures: external `u64` IDs use
hash maps with expected, not worst-case, $O(1)$ lookups, and logical memory does
not bound heap or RSS because capacity is retained after cuts. Amortized bounds
are not per-request latency guarantees. Release qualifications measure the
default `compact-bfs`; the four engines were compared with each other in the
v1.1.0 qualification (CF5, on build `02cba68`,
[engine comparison](https://knotrel.github.io/knotrel-benchmarks/engines/cluster-forest-cf5-02cba68.html)).
See [startup engine configuration](docs/architecture/0007-startup-engine-configuration.md).

### Node and edge lifecycle

Since v0.5.0, opt-in lifecycle supports reversible node activation, reversible
edge enabling and permanent node removal, **only on `compact-bfs`** (since 1.1,
also on the experimental `cluster-forest`). Select
`KNOTREL_TOPOLOGY_LIFECYCLE=true` for the server or `LifecycleGraph` in Rust.
The server rejects lifecycle with experimental `ett` or `hdt` engines.

See the [lifecycle contract](docs/topology-lifecycle.md) for operations,
configured versus effective edges, errors, costs and resource limits, and the
[HTTP API](docs/http-api.md) for request formats. HTTP node IDs are decimal
strings preserving the full `u64` range.

## Performance evidence

**[knotrel-benchmarks](https://github.com/knotrel/knotrel-benchmarks)** holds
the reproducible workloads, methodology and published reports: release
regression qualification, engine/competitor comparisons and algorithm
experiments, each labelled with the version and host it actually measured.
[Performance by version](https://github.com/knotrel/knotrel-benchmarks/blob/main/history/performance-by-version.md) summarizes, for
users, the latest measured release against the previous one
(v1.7.0 against v1.6.0; v1.8.0 and v1.9.0 have no performance qualification), with its limits, and the
[performance site](https://knotrel.github.io/knotrel-benchmarks/) publishes
the release reports from 1.0.0. Earlier comparisons are
kept separately in the [performance history](https://github.com/knotrel/knotrel-benchmarks/blob/main/history/performance-history.md);
they were separate campaigns and are not comparable with each other. The authoritative statements are in the release notes for
[v0.4.0](docs/releases/v0.4.0-release-notes.md#regression-qualification-against-v030)
and [v0.3.0](docs/releases/v0.3.0-release-notes.md#performance-qualification).
No speedup is claimed for either release. The v0.5.0 qualification
did not pass unconditionally: its regressions and unresolved or inconclusive
results are accepted by maintainer waivers for v0.5.0 only, as recorded in the
[release notes](docs/releases/v0.5.0-release-notes.md#performance-qualification);
no speedup is claimed. v0.6.0 reduces import memory
and makes core flagged imports and fresh-ID churn measurably faster, but its
qualification did not pass unconditionally; its non-PASS results are accepted
as disclosed limitations
([release notes](docs/releases/v0.6.0-release-notes.md#performance-qualification)).
v0.7.0 runs read-only requests in parallel: read-heavy
throughput is about 2× v0.6.0 with 4 clients, and 4.5–5× for queries during
imports or feeder events at 100k nodes. Its qualification was **accepted
with exceptions**, not passed unconditionally. Three inconclusive results
and two unqualified lifecycle requirements on a hub topology are accepted
for v0.7.0 only
([release notes](docs/releases/v0.7.0-release-notes.md#performance-qualification)).
v0.8.0 is not performance-qualified, by maintainer decision: no
performance statement is made for it; its new server features are opt-in
([release notes](docs/releases/v0.8.0-release-notes.md#performance-qualification)).
v0.9.0 was measured against v0.7.0 with the same method and thresholds: its
qualification is **accepted with exceptions**, for v0.9.0 only. Five results
are not PASS (one unresolved, four inconclusive), the two hub lifecycle
requirements stay unqualified, and feeder catch-up under heavy query load
(Q3) fails as a declared limitation; no speedup is claimed
([release notes](docs/releases/v0.9.0-release-notes.md#performance-qualification),
[performance by version](https://github.com/knotrel/knotrel-benchmarks/blob/main/history/performance-by-version.md)).
v1.0.0 was measured against v0.9.0 with the same method: its qualification
is **accepted with exceptions**, for v1.0.0 only. No deciding result is a
regression; four results are not PASS (one unresolved, three inconclusive),
the two hub lifecycle requirements stay unqualified, and feeder catch-up
under query load (Q3) fails as a declared limitation with an operational
envelope; no speedup is claimed
([release notes](docs/releases/v1.0.0-release-notes.md#performance-qualification),
[performance by version](https://github.com/knotrel/knotrel-benchmarks/blob/main/history/performance-by-version.md)).
v1.1.0 was checked against v1.0.0 by the regression checks of its CF5
campaign: its qualification is **accepted with exceptions** for the measured
build.
No check of the existing engines is a regression; five are left open (two
unresolved, one inconclusive, two timer-limited). Host swap activity was not
verifiable, and the results are accepted by the maintainer with this
limitation. They were measured on build `02cba68`; v1.1.0 adds documentation,
CI changes and a server dependency patch update, and the transfer of the
results to the 1.1.0 build is a separate maintainer decision. The
new experimental `cluster-forest` engine was compared with the other engines
on the same build: it is faster on some workloads and slower on others, two
lifecycle memory checks fail on a sparse 1 000-node graph (documented
limitation), and `compact-bfs` stays the default; no speedup of the existing
engines is claimed
([release notes](docs/releases/v1.1.0-release-notes.md#performance-qualification),
[performance by version](https://github.com/knotrel/knotrel-benchmarks/blob/main/history/performance-by-version.md),
[Choosing an engine](docs/choosing-an-engine.md)).
v1.2.0 was measured against v1.1.0 on its candidate `96c0689`, whose release
code it ships: its qualification is **accepted with exceptions**. No deciding
result is a regression. `connected` queries of `compact-bfs` take 97–99.8 %
less time on large random graphs, and server p99 under concurrent reads drops
from tens or hundreds of milliseconds to a few. Updates cost up to about 6 %
more. Four single-thread long-path query results are inconclusive and eleven
are timer-limited, accepted with disclosure; feeder catch-up under query load
with the experimental `KNOTREL_MAX_CONCURRENT_QUERIES=4` fails Q3 at 16
clients (48.9 % against 50 %), while the default configuration, the
recommended one, meets the thresholds
([release notes](docs/releases/v1.2.0-release-notes.md#performance-qualification),
[campaign](https://knotrel.github.io/knotrel-benchmarks/campaigns/v1.2.0-qualification.html),
[performance by version](https://github.com/knotrel/knotrel-benchmarks/blob/main/history/performance-by-version.md)).
v1.3.0 was measured against v1.2.0 on its candidate `051afb7`, whose release
code it ships: its qualification is **accepted with exceptions**. No deciding
result is a regression, and the existing server workloads, the authentication
overhead and the registry with 64 empty graphs pass. Feeder catch-up under
query load in the default configuration fails Q3 at 16 clients (47.9 %
against 50 %, accepted), while `KNOTREL_MAX_CONCURRENT_QUERIES=4` meets it
(53.9 %): to catch up a backlog under a similar query load, try `4` and
evaluate it on your deployment, since it can reduce query throughput. Two HTTP
batch results are unresolved and the lifecycle readiness result is
inconclusive, accepted with disclosure; their intervals leave open a relevant
worsening. Hub 10k `events` stays unqualified. In the loopback test with
100,000 nodes, reaching `ready` from a snapshot, including catching up the
feeder's events, took 1.07 to 1.50 times a full rebuild on three of four
engines
([release notes](docs/releases/v1.3.0-release-notes.md#performance-qualification),
[campaign](https://knotrel.github.io/knotrel-benchmarks/campaigns/v1.3.0-qualification.html)).
v1.4.0 was measured against v1.3.0 and its qualification is **accepted with
exceptions**. No correctness check failed. A `cluster-forest` update slowdown
found before release was fixed, and feeder catch-up under query load now
passes in the default configuration (61.4 % at 16 clients against 50 %). One
result is slower than allowed and accepted: warmed sparse traversal on
`compact-workspace`, +11.1 % [+6.3, +17.6] against a 10 % tolerance, with
unchanged query code (a code-placement effect). A few HTTP and update results
are not resolved, and hub feeds of 10 000 events stay outside the qualified
scope. On the host tested, disk sync limited durable writes and group commit
showed no throughput gain; an empty graph took about 0.85–0.87 MiB of RSS
against a fixed accounting share of 64 KiB; `hdt` exceeded its graph budget by
up to 1.1 %; how long it takes to reclaim write-ahead log space is not yet
measured
([release notes](docs/releases/v1.4.0-release-notes.md#performance-qualification),
[decision record](https://github.com/knotrel/knotrel-benchmarks/blob/06dc7704bc819b3c2f4074cb36fdc75a6eacbf85/results/v1.4.0-qualification/DECISION.md)).
v1.5.0 was measured against v1.4.0 and its qualification is complete with one
declared exception. No comparison with v1.4.0 is a regression and no
correctness check failed. 1 000 empty graphs take 39.7 MiB of RSS against
881.5 MiB with v1.4.0, and write-ahead log segments are now removed after
checkpoints. The declared exception: with 16 query clients the feeder kept
47.3 % of its unloaded rate, below the 50 % target, so under this load it can
fall below half of its own rate (v1.4.0 kept 61.4 % in its own qualification;
run side by side, both versions kept 53.6 %, an inconclusive diagnostic
result). Durable write throughput, the request p99 of single-operation HTTP
batches and small-graph time to ready are not resolved; durable write p99
with 1 MiB checkpoints rose from 52.9 to 63.2 ms. In the new cluster mode,
ownership of a moving graph passes in 41–88 ms (100 000 nodes), while a writer
waits the 5 s of `Retry-After` before its retry
([release notes](docs/releases/v1.5.0-release-notes.md#performance-qualification),
[report](https://github.com/knotrel/knotrel-benchmarks/blob/cf8add132f7b7915f9f7b0a1f53bdb2d0a581217/results/v1.5.0-qualification/REPORT.md),
[campaign](https://knotrel.github.io/knotrel-benchmarks/campaigns/v1.5.0-qualification.html)).
v1.6.0 was measured against v1.5.0 on the paths that changed. The default
request and feeder paths pass (12 of 12 measurements, all within 1.5 % except one p99 that improved by
2.9 %). With 16
query clients the feeder kept 49.5 % of its unloaded rate, below the 50 %
target, so the v1.5.0 exception still applies (v1.5.0 kept 56.5 % in the same
run; the difference is not resolved). In cluster mode, with 16 concurrent
clients, a node that does not own the graph serves about four times as many
421 answers per second as v1.5.0, at about one sixteenth of the etcd CPU per
answer
([release notes](docs/releases/v1.6.0-release-notes.md#performance-qualification),
[report](https://github.com/knotrel/knotrel-benchmarks/blob/0c2d6da9b1fc2b9f1a026efaa2e3ee8cf60f563f/results/v1.6.0-qualification/REPORT.md)).
v1.7.0 was measured against v1.6.0; only the PostgreSQL feeder changed. With
16 query clients the feeder kept 82.4 % of its unloaded rate (target 50 %)
and 67.6 % with 64 (target 25 %), so the exception carried since v1.5.0 is
closed. Against the v1.6.0 feeder it applies a backlog 63 % faster with 16
query clients and 49 % faster with 64, and the queries completed over 2, 5
and 20 s are unchanged. While the catch-up lasts, queries are slower (with 16
clients, p95 about 40–50 % higher); once the feeder is ready, query
throughput and p99 are within 1 % of v1.6.0
([release notes](docs/releases/v1.7.0-release-notes.md#performance-qualification),
[report](https://github.com/knotrel/knotrel-benchmarks/blob/086745cef56702ab87b3f994c148e3398f379941/results/v1.7.0-qualification/REPORT.md)).
v1.8.0 has no performance qualification against v1.7.0. Its release notes give
figures from short development runs on one Mac, with their limits
([release notes](docs/releases/v1.8.0-release-notes.md#performance)).
v1.9.0 has no performance qualification either, but it was measured side by side
with v1.8.0 on one Mac: one node, durable graphs, the `cluster-forest` engine, two
graphs. Queries that run during updates are much faster: their p95 went from
2.6–3.1 ms to 0.08–0.15 ms. Queries without updates and the median time of an
update are level. No result is worse beyond the 10 % margin (25 % for p99); CPU
per request is up to 8 % higher in one load
([release notes](docs/releases/v1.9.0-release-notes.md#performance),
[report](https://github.com/knotrel/knotrel-benchmarks/blob/63d739222893a767fddd7a379e583dd73280dd91/results/ext-connectivity-v1.9.0/report/REPORT.md)).

Knotrel 1.9.0 was also compared with PostgreSQL and Neo4j, on the same Mac, on
graphs where 1.7.0 had been weak. In most of those measurements it now does
better, but not in all: PostgreSQL still answers some queries sooner, uses
less CPU for some updates and restarts sooner on large graphs. Knotrel's
developer ran the comparison, and it is not a general ranking
([results and limits](https://knotrel.github.io/knotrel-benchmarks/external/ext-connectivity-v1.9.0.html)). The wider
[1.7.0 comparison](https://knotrel.github.io/knotrel-benchmarks/external/ext-connectivity-v1.7.0-paper.html)
covers more graphs ([data](https://doi.org/10.5281/zenodo.25598809)).

## Installing a release

**Versions.** `knotrel-core`, `knotrel-server` and the
[console](docs/console.md) share one version number (lockstep): each release
publishes all three with the same version, even a component that did not
change. Use the console with the server of the same version.

Download the archive and checksum for your platform from the
[GitHub Releases page](https://github.com/knotrel/knotrel/releases) and verify
the SHA-256 checksum before running.

```sh
# Verify checksum on Linux:
sha256sum -c knotrel-server-v1.9.0-x86_64-unknown-linux-gnu.tar.gz.sha256
# Or on macOS:
# shasum -a 256 -c knotrel-server-v1.9.0-aarch64-apple-darwin.tar.gz.sha256

# Extract and start on Linux (x86_64):
tar -xzf knotrel-server-v1.9.0-x86_64-unknown-linux-gnu.tar.gz
cd knotrel-server-v1.9.0-x86_64-unknown-linux-gnu
./knotrel-server

# Or on macOS (Apple Silicon):
# tar -xzf knotrel-server-v1.9.0-aarch64-apple-darwin.tar.gz
# cd knotrel-server-v1.9.0-aarch64-apple-darwin
# ./knotrel-server
```

On Windows (PowerShell):
```powershell
# Compare the displayed hash with the downloaded .sha256 file before extracting.
Get-FileHash -Algorithm SHA256 knotrel-server-v1.9.0-x86_64-pc-windows-msvc.zip
Get-Content knotrel-server-v1.9.0-x86_64-pc-windows-msvc.zip.sha256
Expand-Archive knotrel-server-v1.9.0-x86_64-pc-windows-msvc.zip -DestinationPath .
cd knotrel-server-v1.9.0-x86_64-pc-windows-msvc
.\knotrel-server.exe
```

## Configuration and operation

Configuration is read once at startup from environment variables; it cannot be
changed through requests. Invalid values and unknown `KNOTREL_` variables stop
startup; the console's `KNOTREL_CONSOLE_*` variables (and its two deprecated
aliases) are reserved and ignored, so one environment file can serve both.

| Variable | Default | Meaning |
| --- | --- | --- |
| `KNOTREL_ADDR` | `127.0.0.1:8080` | IP address and port; non-loopback needs `KNOTREL_ALLOW_NON_LOOPBACK=true` |
| `KNOTREL_ALLOW_NON_LOOPBACK` | `false` | `true` permits a non-loopback `KNOTREL_ADDR` (no auth/TLS; see [trust model](docs/http-api.md#trust-model)) |
| `KNOTREL_TLS` | `off` | Experimental (new in 1.9): `server` makes the listener accept only TLS, with `KNOTREL_TLS_CERT_FILE` and `KNOTREL_TLS_KEY_FILE` ([guide](docs/deployment.md#tls-on-the-client-listener)) |
| `KNOTREL_MODE` | `standalone` | `standalone` or `source_managed` (alternative spelling `source-managed`); the latter requires an external feeder |
| `KNOTREL_ENGINE` | `compact-bfs` | `compact-bfs`, experimental `ett` or `hdt` (or `cluster-forest`, since 1.1); see [Choosing an engine](docs/choosing-an-engine.md) |
| `KNOTREL_MAX_PENDING_JOBS` | `32` | Positive limit on queued plus running graph jobs |
| `KNOTREL_MAX_CONCURRENT_QUERIES` | unset | Experimental (new in 1.2): bounds how many all-query requests run at once, to leave CPU to a feeder catching up; unset is recommended; it can reduce query throughput ([bounded query concurrency](docs/http-api.md#bounded-query-concurrency-experimental-new-in-12)) |
| `KNOTREL_AUTH` | `none` | Experimental (new in 1.3): `gateway-identity` authorizes every request from identity headers set by a trusted gateway ([authentication](docs/http-api.md#authentication-opt-in)); `KNOTREL_AUTH_TRUSTED_PEERS` optionally restricts the peers that may send them. New in 1.9: `client-certificate` identifies each client by its certificate, without a gateway ([guide](docs/deployment.md#clients-identified-by-certificate)) |
| `KNOTREL_TENANT_MAX_GRAPHS` | `16` | Experimental (new in 1.3): graphs a tenant may own through [`/v1/graphs`](docs/http-api.md#graph-resources-experimental-new-in-13); see also `KNOTREL_TENANT_MAX_PENDING_JOBS` and `KNOTREL_TENANT_MAX_EXECUTING_JOBS` |
| `KNOTREL_SNAPSHOT_DIR` | unset | Experimental (new in 1.3), source-managed mode only: enables `POST /v1/snapshots` and restore of the newest snapshot at startup ([snapshots](docs/http-api.md#snapshots-opt-in)) |
| `KNOTREL_DATA_DIR` | unset | Experimental (new in 1.4): data directory for [persisted](docs/http-api.md#persisted-graphs-experimental-new-in-14) and [durable](docs/http-api.md#durable-graphs-experimental-new-in-14) graphs; `KNOTREL_MODE=durable` makes the default graph durable |
| `KNOTREL_BACKUP_DIR` | unset | Experimental (new in 1.4): backup directory, outside the data directory ([backup and restore](docs/http-api.md#backup-and-restore-experimental-new-in-14)) |
| `KNOTREL_BACKUP_STALL_TIMEOUT_MS` | `30000` | Experimental (new in 1.9): longest time one file operation on the backup directory may take |
| `KNOTREL_STORAGE_FORMAT_UPGRADE` | `false` | Experimental (new in 1.5): `true` allows rewriting a data directory into a newer storage format; without it, a directory that needs one refuses to start. Back up first: the previous release cannot open an upgraded directory ([storage format versions](docs/compatibility.md#71-storage-format-versions)) |
| `KNOTREL_CLUSTER` | `false` | Experimental (new in 1.5): `true` turns cluster mode on, with the `KNOTREL_CLUSTER_*` settings for this node's identity, advertised URL, internal listener and etcd control plane; it requires `KNOTREL_DATA_DIR` and `KNOTREL_STORAGE_FORMAT_UPGRADE=true` ([cluster mode](docs/http-api.md#cluster-mode-experimental-new-in-15)). New in 1.8: `KNOTREL_CLUSTER_ETCD_AUTH` and `KNOTREL_CLUSTER_ETCD_PASSWORD_FILE` turn on per-node etcd authentication ([etcd authentication](docs/cluster-deployment.md#etcd-authentication)), and `KNOTREL_CLUSTER_INTERNAL_TLS=mutual` with `KNOTREL_CLUSTER_INTERNAL_CA_FILE`, `_CERT_FILE` and `_KEY_FILE` turns on native mutual TLS between nodes ([internal mutual TLS](docs/cluster-deployment.md#internal-mutual-tls)), and control-plane layout 2, where each node can write only its own etcd keys, adds `KNOTREL_CLUSTER_SIGNING_KEY_FILE` and `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` ([layout 2](docs/cluster-deployment.md#control-plane-layout-2)), set up and upgraded with the experimental operator commands `knotrel-server cluster ...` ([cluster operations](docs/cluster-operations.md)). New in 1.9: a durable graph can have [replicas](docs/cluster-deployment.md#replicated-graphs) on other nodes, off by default; `KNOTREL_CLUSTER_ZONE`, `KNOTREL_CLUSTER_MAX_REPLICAS` and `KNOTREL_CLUSTER_REPLICA_*` say where they go and how far they may fall behind |
| `KNOTREL_MEMORY_BUDGET` | unset | Experimental (new in 1.4): global budget of accounted bytes, not an RSS limit; unset turns memory accounting off ([memory budgets and residency](docs/http-api.md#memory-budgets-and-residency-experimental-new-in-14)) |
| `KNOTREL_RATE_LIMIT` | `off` | Experimental (new in 1.4): requests per authenticated identity, `<n>/s` or `<n>/min`; requires `KNOTREL_AUTH=gateway-identity` or `client-certificate` ([rate limits](docs/http-api.md#rate-limits)); see also `KNOTREL_AUDIT` |
| `KNOTREL_FEEDER_RESERVED_JOBS` | `4` | Source-managed mode: admission permits reserved for feeder events, barriers and gaps, which queries never use (since v0.9.0) |
| `KNOTREL_MAX_NODES` | `100000` | Maximum registered nodes; zero allowed; `unlimited` opts out |
| `KNOTREL_MAX_EDGES` | `500000` | Maximum live edges (registered edges with lifecycle support); zero allowed; `unlimited` opts out |
| `KNOTREL_TOPOLOGY_LIFECYCLE` | `false` | `true` enables node activation, edge enabling and node removal; requires `KNOTREL_ENGINE=compact-bfs` (or `cluster-forest`, since 1.1; startup fails with `ett` or `hdt`); see the [lifecycle contract](docs/topology-lifecycle.md) |
| `KNOTREL_INSPECTION` | `false` | `true` enables the read-only inspection routes (`GET /v1/nodes`, `/v1/nodes/{node}`, `/v1/nodes/{node}/edges`, `/v1/edges`) used by the console's data browser; since v0.8.0; see [Inspection](docs/http-api.md#inspection-opt-in) |
| `RUST_LOG` | `info` | Logging filter |

The table lists the common variables. The server reads 39 `KNOTREL_*`
variables; the complete list, with limits such as timeouts, connection and
body bounds and the deduplication window, is in
[Startup configuration](docs/http-api.md#startup-configuration-and-engine-selection).

For example, to opt into the experimental forest:

```sh
KNOTREL_ENGINE=ett KNOTREL_MAX_PENDING_JOBS=16 \
  cargo run --release --locked -p knotrel-server
curl -sS http://127.0.0.1:8080/v1/info
```

Further timeouts and size limits are listed under
[startup configuration](docs/http-api.md#startup-configuration-and-engine-selection).

- **Probes:** `GET /health` is liveness only. `GET /ready` reports `ready`, or
  503 `starting`, `draining` or `unavailable`; in source-managed mode also
  `uninitialized`, `loading`, `catching_up`, `stale` or `desynchronized`.
- **Shutdown:** on Unix, SIGINT or SIGTERM makes the server unready, rejects new
  graph work with 503 `shutting_down`, lets admitted requests finish and exits
  0; it exits 2 if the drain deadline expires, and a second signal forces exit
  130. On Windows, shutdown uses Ctrl+C or platform termination. See
  [lifecycle details](docs/http-api.md#lifecycle-health-and-shutdown).
- **Cardinality limits:** a rejected operation changes nothing, including
  implicitly created endpoints. Duplicate vertices and edges remain successful
  no-ops; cuts free edge capacity but retain vertices. Limits are not RAM
  limits. Embedded callers use `ConnectivityGraph::with_limits`; see
  [ADR 0009](docs/architecture/0009-graph-limits.md) for embedder and migration
  notes.
- **Inspection:** `GET /v1/info` reports the fixed engine and limits
  without entering the graph queue. `GET /v1/stats` returns a coherent snapshot
  of counts, remaining capacity and a decimal-string `state_version` that
  advances once per effective operation and resets on restart; it can return
  503 `busy`. See the
  [snapshot contract](docs/http-api.md#live-graph-snapshot-versus-instance-information).

## Operational console

A browser console (since v0.8.0; same version as the server) explores, queries and
diagnoses one server: node and edge browser, workbench, performance from
metrics. See [the console documentation](docs/console.md).

![Knotrel Console: node browser with a node selected, its neighbors and a connectivity check](docs/images/console/browser.jpg)

## Documentation

- [HTTP API](docs/http-api.md) and [OpenAPI specification](docs/openapi.yaml): operations, batch semantics, limits and errors.
- [Using Knotrel from Rust](docs/rust-client.md) (`knotrel-client`, experimental, new in 1.5): the Rust client, its configuration, retries and errors, and when to use `knotrel-core` instead.
- [Power-grid tutorial](docs/tutorials/power-grid.md): runnable topology demonstration of connectivity loss and restoration over the HTTP API.
- [Examples](examples/README.md): road closures during a flood, a durable graph that survives a crash, a three-node cluster, and more.
- [Node and edge lifecycle contract](docs/topology-lifecycle.md): opt-in activation, enabling and removal semantics, costs and limits.
- [Integration contract](docs/integration-contract.md): source-managed mode, feeder sessions, imports, events and readiness.
- [Deployment runbook](docs/deployment.md): example container, reference feeder, restart and rebuild.
- [Operational console](docs/console.md) (since v0.8.0; same version as the server): browser UI, container image and static archive for operating one server; [console release procedure](docs/releases/console-release.md).
- [PostgreSQL reference feeder](docs/integrations/postgresql-feeder.md) (since v0.9.0): keeps Knotrel synchronized with two PostgreSQL tables through logical replication; [feeder and Compose example](integrations/postgres-feeder/README.md).
- [Compatibility policy](docs/compatibility.md) and [stability classes](docs/stability.md) (since v0.9.0): what may change between releases, and how.
- [Threat model](docs/threat-model.md) (since v1.0.0): threats per trust boundary for the supported exposure, each mitigation with the test that validates it, and residual risks. Vulnerability reporting: [SECURITY.md](SECURITY.md).
- [Reproducible release builds](docs/releases/reproducible-build.md) (since v1.0.0): how to rebuild a release binary from its tag and compare it, Linux and macOS only.
- [Architecture decisions](docs/architecture/0001-foundation.md): contracts, costs and scope, starting with ADR 0001.
- [v1.9.0 release notes](docs/releases/v1.9.0-release-notes.md), [v1.8.0](docs/releases/v1.8.0-release-notes.md), [v1.7.0](docs/releases/v1.7.0-release-notes.md), [v1.6.0](docs/releases/v1.6.0-release-notes.md), [v1.5.0](docs/releases/v1.5.0-release-notes.md), [v1.4.0](docs/releases/v1.4.0-release-notes.md), [v1.3.0](docs/releases/v1.3.0-release-notes.md), [v1.2.0](docs/releases/v1.2.0-release-notes.md), [v1.1.0](docs/releases/v1.1.0-release-notes.md), [v1.0.0](docs/releases/v1.0.0-release-notes.md), [v0.9.0](docs/releases/v0.9.0-release-notes.md), [v0.8.0](docs/releases/v0.8.0-release-notes.md), [v0.7.0](docs/releases/v0.7.0-release-notes.md), [v0.6.0](docs/releases/v0.6.0-release-notes.md), [v0.5.0](docs/releases/v0.5.0-release-notes.md), [v0.4.0](docs/releases/v0.4.0-release-notes.md) and [v0.3.0](docs/releases/v0.3.0-release-notes.md) release notes: scope, qualification outcomes, platform coverage and limitations.
- [v0.2.0](docs/releases/v0.2.0-release-notes.md) and [v0.1.0](docs/releases/v0.1.0-release-notes.md) release notes, and the [v0.1.0 scope](docs/releases/v0.1.0-scope.md).
- [Release procedure](docs/releases/release-procedure.md): verification, packaging and authorized publication.
- [Contributing](CONTRIBUTING.md): quality and documentation requirements.
- [knotrel-benchmarks](https://github.com/knotrel/knotrel-benchmarks): workloads, methodology and reports. Keep its clone beside this repository to run it locally.

Authentication by a trusted gateway, several graphs per process, persistence
and cluster mode are opt-in and experimental ([stability](docs/stability.md)).
A graph is never split across processes: cluster mode places whole graphs on
nodes.

## Development and quality gates

| Crate | Responsibility |
| --- | --- |
| `knotrel-core` | Synchronous graph operations and exact connectivity |
| `knotrel-storage` | Durable storage: snapshots, write-ahead log, checkpoints, catalog and backups (experimental) |
| `knotrel-cluster` | Control plane of cluster mode on etcd (experimental) |
| `knotrel-runtime` | Graph runtime between the engines and the HTTP layer (experimental) |
| `knotrel-server` | Axum HTTP API, validation and bounded blocking graph work |
| `knotrel-client` | Asynchronous Rust client of the HTTP API, with owner routing for cluster mode (experimental) |

Rust **1.100.0**, edition **2024**, and Cargo resolver **3** are pinned for the
workspace and server. The `knotrel-core` minimum supported Rust version (MSRV)
is **1.98.1**. The toolchain file installs Clippy and rustfmt when using rustup.
Cargo.lock records the resolved dependency versions.

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo clippy --workspace --all-targets --locked --features knotrel-server/test-support -- -D warnings
cargo test --workspace --locked
cargo test --workspace --locked --features knotrel-server/test-support
cargo +1.98.1 test --locked -p knotrel-core
RUSTDOCFLAGS='-D warnings' cargo doc --workspace --no-deps --locked
# Run in a disposable checkout: this script removes target/package.
./scripts/verify-source-packages.sh
./scripts/smoke-test-release-binary.sh
```

Public items require English Rustdoc. Nontrivial private algorithms also require
documentation of invariants, correctness and complexity. Workspace lints enforce
missing docs and forbid unsafe code; each crate inherits them explicitly.
CI builds and tests on Linux, Windows and macOS; formatting, Clippy and Rustdoc
gates run on Linux.

## Development planning

Planned work and release targets are tracked in [GitHub issues](https://github.com/knotrel/knotrel/issues/183). Use version and priority labels to select upcoming work. Historical release evidence remains in the release documentation.
