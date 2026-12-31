# Deployment runbook: container and external feeder

This runbook covers one supported shape: a single `knotrel-server` process in
**source-managed** mode, run in a container, fed by one external feeder. The
container image and the reference feeder are **examples**. The image is not a
published release artifact, and the feeder is not a supported production
connector.

It restates behavior defined in the [HTTP API](http-api.md) and the
[integration contract](integration-contract.md); it adds no guarantee of its
own. Configuration is read once at startup; changing it requires a restart.

Several nodes sharing graphs through etcd (cluster mode, experimental, new in
1.5) have their own conditions and settings: see the
[cluster deployment guide](cluster-deployment.md).

## Assumptions

- **Security.**
  - By default Knotrel has no TLS, authentication or authorization
    ([trust model](http-api.md#trust-model)). [TLS](#tls-on-the-client-listener)
    is optional (experimental, new in 1.9). The optional
    [gateway-verified identity](#gateway-verified-identity) (experimental,
    new in 1.3) relies on a gateway.
  - Publish the port only on `127.0.0.1` or a trusted network. Anyone who can
    reach it can mutate the graph and take over the feeder session.
  - The image sets `KNOTREL_ALLOW_NON_LOOPBACK=true` because the server must
    bind `0.0.0.0` inside the container. Exposure is therefore controlled by
    the `docker run -p` binding.
- **Resources.**
  - Memory grows with graph size. Set a container memory limit (`--memory`)
    and the existing request and graph limits
    ([resource bounds](http-api.md#resource-bounds),
    [startup configuration](http-api.md#startup-configuration-and-engine-selection)).
  - Node and edge lifecycle support (`KNOTREL_TOPOLOGY_LIFECYCLE=true|false`,
    default `false`; [lifecycle](http-api.md#node-and-edge-lifecycle-opt-in);
    requires `KNOTREL_ENGINE=compact-bfs`, or `cluster-forest` from 1.1;
    startup fails with `ett` or `hdt`)
    keeps a catalog of the registered topology in addition to the engine.
    Structurally this is about twice the plain engine's storage for an
    all-active graph; that is an estimate, and measured values are in the
    v0.6.0 qualification evidence. Engine compaction (after many removals)
    and imports need transient memory beyond the steady state. On candidate
    `48bc82f` with 100,000 nodes, compaction peaked at 40.7 MiB of net live
    heap against a 33.5 MiB steady maximum. A 100,000-node HTTP import peaked
    at 31–33 MiB (create) and 50 MiB (replace, old graph still live) for a
    final graph of about 23 MiB; v0.5.0 peaked at 111–130 MiB. With `false`
    no catalog is allocated. Size `--memory` with the sizing below.
  - **Memory sizing.** Set the container limit to at least the sum of these
    terms, plus headroom, because process RSS has no hard bound (allocator
    retention):

    | Term | Bound | At 100,000 nodes, defaults |
    | --- | --- | --- |
    | Steady graph (engine, plus the catalog with lifecycle on) | grows with the graph; capped by `KNOTREL_MAX_NODES` and `KNOTREL_MAX_EDGES` | about 23 MiB final graph; 33.5 MiB steady maximum in the compaction test |
    | Compaction | transient, under the graph lock | peak 40.7 MiB net live heap |
    | Replace import | old graph (live until just after publication) + import body + decoded request + new graph; one import at a time | peak 50 MiB measured for a 100,000-node replace |
    | Import body | up to `KNOTREL_MAX_IMPORT_BODY_BYTES` (default 64 MiB, at most 512 MiB); a declared `Content-Length` is reserved in full before the body arrives | up to 64 MiB |
    | Malformed import | a body that fails the streaming parse is parsed again by the former parser, with the v0.5.0 working set ([resource model](topology-lifecycle.md)), once per failed import | up to 111–130 MiB (the v0.5.0 peak of a 100,000-node import) |
    | Buffered bodies on the other routes | read before admission, 1 MiB each: up to `KNOTREL_MAX_CONNECTIONS × 1 MiB` | up to **1 GiB** with the default 1024 connections |

    The last term dominates small limits: with the defaults it alone exceeds
    a 512 MiB limit. For a small container lower `KNOTREL_MAX_CONNECTIONS`
    (128 connections bound it to 128 MiB) and, if imports are smaller,
    `KNOTREL_MAX_IMPORT_BODY_BYTES`. Worked example for the `--memory 512m`
    container below, 100,000 nodes, lifecycle on, `KNOTREL_MAX_CONNECTIONS=128`:
    old and new graph about 70 MiB, import body 64 MiB, malformed-import
    working set up to 130 MiB, buffered bodies up to 128 MiB, about 390 MiB
    in all, leaving about 120 MiB of headroom for allocator retention. These
    figures are measurements of one graph shape and an upper-bound sum, not a
    guarantee: check RSS with the container runtime's memory statistics
    under your own graph and load.
  - **Memory budgets (experimental, new in 1.4).** `KNOTREL_MEMORY_BUDGET`
    bounds the *accounted bytes* of all graphs (engine containers, the
    inspection index and 64 KiB per graph), not RSS: buffered bodies, import
    bodies and allocator retention are outside it. Set it below the
    container limit, leaving room for the terms above that it does not
    cover. Over budget, reads go on and growing writes are refused
    (`memory_budget_exceeded`, `memory_busy`); see
    [memory budgets](http-api.md#memory-budgets-and-residency-experimental-new-in-14)
    and the `knotrel_memory_*` metrics. Off by default.
  - There is **no durable graph persistence**. The graph, generation,
    revision, source frontier and deduplication history exist only in process
    memory and are lost on any restart. No volume is needed for graph state.
- **Ownership.**
  - Exactly one feeder session owns the graph, fenced by session/epoch and a
    lease of 1000–60000 ms.
  - A second feeder takes over the session; feeders are not load-balanced.
- **Source retention.**
  - After a restart or desynchronization, the **source** must be able to
    supply a complete authoritative snapshot for a rebuild by import. With
    lifecycle support that snapshot must include every node and edge flag,
    inactive nodes, disabled edges and isolated nodes: entries without flags
    are imported active and enabled
    ([integration contract §9.6](integration-contract.md)).
  - The source must retain events beyond the acknowledged frontier until they
    are acknowledged.
  - Normal eviction of old entries from the deduplication window
    (`KNOTREL_DEDUP_WINDOW_SIZE`, default 10000) requires no action and no
    rebuild; the ordered stream continues.
  - A rebuild is required only when an uncertain outcome must be resolved for
    an event no longer retained in that history: a timeout or lost
    acknowledgement whose exact retry returns 409 `unverifiable_duplicate`.
    Knotrel cannot then attribute the earlier outcome, so the recovery is a
    replacement import, not a skip or a blind resend
    ([integration contract §9.4](integration-contract.md)).
  - Reuse of an event ID beyond the retained window is not detected.

## Build

From the `knotrel` repository root:

```sh
docker build -f examples/container/Dockerfile -t knotrel-server:example .
cargo build --release --locked -p knotrel-server --example external_feeder
```

Files:
- [`Dockerfile`](../examples/container/Dockerfile): multi-stage build. A
  digest-pinned Rust bootstrap image installs Rust 1.100.0 for the server build.
  The runtime image runs as uid/gid `10001`, sets `KNOTREL_MODE=source_managed`
  and `KNOTREL_ADDR=0.0.0.0:8080`, and has a `/health` `HEALTHCHECK`.
- [`Dockerfile.dockerignore`](../examples/container/Dockerfile.dockerignore):
  BuildKit applies it because the build context is the repository root. It
  admits only `Cargo.toml`, `Cargo.lock` and `crates/`.

## Start

```sh
docker run -d --name knotrel -p 127.0.0.1:8080:8080 \
  -e KNOTREL_MAX_CONNECTIONS=128 \
  --memory 512m --stop-timeout 15 knotrel-server:example
curl -s -w ' %{http_code}\n' http://127.0.0.1:8080/health   # {"status":"ok"} 200
curl -s -w ' %{http_code}\n' http://127.0.0.1:8080/ready    # {"status":"uninitialized"} 503
```

Add other `-e KNOTREL_…` variables at `docker run` time. Do not use `--rm` if
you need the exit code after stopping. An unknown `KNOTREL_*` variable stops the
server at startup, except the console's: the server ignores every
`KNOTREL_CONSOLE_*` variable (and the console's deprecated aliases
`KNOTREL_UPSTREAM` and `KNOTREL_UPSTREAM_TIMEOUT`), so one environment file
can serve the server and the [console](console.md#container-configuration).

## Probes and states

- `/health` reports process liveness. It returns 200 in every state,
  including `stale`, `desynchronized` and `draining`.
- `/ready` returns 200 only when the graph is synchronized
  ([probes](http-api.md#probes)).
- Route traffic on `/ready`; restart the container only on `/health`.

**Metrics (opt-in).** Add `-e KNOTREL_METRICS_ENABLED=true` to serve
`GET /metrics` in Prometheus text format on the same port
([metrics](http-api.md#metrics-opt-in)). It is **unauthenticated** and
exposes operational state: route counts, backlog, rejection and
uncertain-outcome counts, graph node and edge counts, graph-job queue,
lock-wait and execution times, graph-operation and feeder-event outcome
counts, feeder rejection and desynchronization counts, feeder lease time
remaining, time since the last applied event or import, import progress,
results and phase durations, readiness and build version. Scrape it only from inside the same trusted boundary that may reach
the API. Neither Knotrel nor this image adds authentication for it, and TLS
only with [`KNOTREL_TLS=server`](#tls-on-the-client-listener).
A minimal Prometheus scrape job:

```yaml
scrape_configs:
  - job_name: knotrel
    static_configs:
      - targets: ["127.0.0.1:8080"]
```

`knotrel_readiness_state` mirrors `/ready`; it does not replace the probes.
`knotrel_feeder_last_applied_age_seconds` measures how long the graph has
been idle, not how far it lags the source: an idle source legitimately makes
it large. `knotrel_feeder_lease_remaining_seconds` reads `0` in the lease's final
millisecond, when feeder calls may already be refused, and goes negative once
the lease has expired for every check, including `/ready`.
`knotrel_imports_total{result="published"}` counts imports that became live,
including those whose caller timed out; a `503` import response is not by
itself a failed import. `result="abandoned"` counts imports whose caller went
away during the body upload, or whose worker never ran, before any worker
outcome existed.
`knotrel_catchup_duration_seconds{kind}` (`initial`, `replacement`) records the
elapsed time from import publication to the first `synchronized` barrier of
that generation; it includes any time spent `stale` during catch-up, and is
neither source lag nor proof of ongoing freshness.
Metrics reset on every restart, like the graph. Their overhead has not yet
been qualified (see the
[observability contract](observability-contract.md#6-m62-handoff)), so
enabling them in latency-sensitive deployments is at the operator's
discretion.

**Source-relative lag is not reported.** `catching_up` and `stale` are states,
not lag measurements. `ready` means the last barrier was verified and the
feeder lease is current. It does not mean the graph is within any time or
event distance of the source.

| `/ready` | Meaning | Operator action |
|---|---|---|
| 503 `uninitialized` | Started; no baseline imported | Start the feeder: it imports with `create_only`. |
| 503 `loading` | Initial import being built | Wait. On failure or cancellation it returns to `uninitialized`. |
| 503 `catching_up` | Image published; awaiting a verified barrier | Wait for the feeder to stream and declare its barrier. |
| 200 `ready` | Barrier verified; lease current | None. Readiness holds only while the feeder keeps heartbeating. |
| 503 `stale` | Feeder lease expired without renewal | Restart the feeder. A heartbeat alone does not restore `ready`; recovery needs a new session epoch plus a barrier, or a restart and rebuild. |
| 503 `desynchronized` | Unrepairable gap, conflicting duplicate, predecessor mismatch or source epoch reset | Rebuild by replacement import (`mode: "replace"` with `If-Match`), or restart and rebuild. Never skip events. |
| 503 `draining` | Shutdown in progress | None. It cannot be reversed. |

When a feeder exits, it stops heartbeating. After the lease expires (10 s for
the reference feeder), `/ready` becomes 503 `stale`. Readiness is therefore
claimed only at the instant it is probed.

Recovery procedures: [HTTP API, recovery procedures](http-api.md#recovery-procedures).

## Feed

```sh
./target/release/examples/external_feeder --addr 127.0.0.1:8080
```

The reference feeder performs the full lifecycle:
1. discovery through `/v1/info`;
2. session with a 10,000 ms lease and heartbeats every 2 s;
3. `create_only` import;
4. events;
5. barrier.

It then stops heartbeating and exits. It asserts that `/ready` is 503 at
start, so it needs a freshly started, unfed server. In `--addr` mode it does
not restart the server; restarts are driven externally as below.

If a feeder must catch up a backlog while clients keep querying, as after an
outage, consider the experimental `KNOTREL_MAX_CONCURRENT_QUERIES` (new in
1.2). It is measured at `4` on 8 CPUs, and it costs query throughput
([bounded query concurrency](http-api.md#bounded-query-concurrency-experimental-new-in-12)).

## Stop and drain

```sh
docker stop knotrel                                  # SIGTERM
docker inspect -f '{{.State.ExitCode}}' knotrel      # 0
```

- `--stop-timeout` (15 s here) must exceed `KNOTREL_SHUTDOWN_TIMEOUT_MS`
  (default 10 s). Otherwise Docker sends SIGKILL during the drain.
- The server switches `/ready` to `draining`, finishes admitted work and exits
  ([graceful shutdown](http-api.md#graceful-shutdown)).

| Exit status | Meaning |
|---|---|
| 0 | Drained cleanly |
| 1 | Configuration or bind error |
| 2 | Drain deadline exceeded |
| 130 | Second signal during the drain |

## Restart and rebuild

```sh
docker restart knotrel
curl -s http://127.0.0.1:8080/ready   # {"status":"uninitialized"}: state was lost
./target/release/examples/external_feeder --addr 127.0.0.1:8080
```

After any restart:
- the server has a new `instance_id` and an empty graph;
- the feeder must rediscover through `/v1/info` and perform an authoritative
  `create_only` import from the source.

With a [snapshot directory](#snapshot-directory) the graph is instead restored
from the newest valid snapshot; the feeder resumes after its position or
replaces it ([integration contract §8.3](integration-contract.md#83-publication-from-a-snapshot-at-startup-v130-experimental)).

## Snapshot directory

Experimental, new in 1.3 ([http-api.md](http-api.md#snapshots-opt-in)).
Source-managed mode only:

```sh
mkdir -p /srv/knotrel/snapshots && sudo chown 10001:10001 /srv/knotrel/snapshots
docker run -d --name knotrel -p 127.0.0.1:8080:8080 \
  -e KNOTREL_MODE=source_managed -e KNOTREL_SNAPSHOT_DIR=/snapshots \
  -v /srv/knotrel/snapshots:/snapshots --stop-timeout 15 knotrel-server:example
curl -s -X POST http://127.0.0.1:8080/v1/snapshots   # after the feeder's first import
```

The example image runs as UID 10001, so the mounted directory must be
writable by that user.

- **One owner.** The server creates the directory if missing and takes an
  exclusive advisory lock on `store.lock` at startup. A second server, or any
  other process holding the lock, makes startup fail; the operating system
  releases the lock when the process exits, so there is no stale lock to clean
  up. Never point two servers at one directory.
- **Files.** `snapshot-<id>.knrs` files plus temporary files during a
  publication. The two newest valid snapshots are kept; budget disk for three
  snapshots (two kept plus one being written).
- **Permissions.** The server's user needs read, write and execute on the
  directory. Snapshots are not encrypted and hold every node and edge ID:
  protect the directory like the source data (file-system permissions, an
  encrypted volume if required).
- **Failures.** A full disk or a permission error answers 503
  `snapshot_failed`; earlier snapshots and the in-memory graph are unchanged.
  `knotrel_snapshot_operations_total{outcome="failure"}` counts them.
- **Restore.** At startup the newest valid snapshot is restored in the
  background (`/ready` 503 `loading`, then `stale`/`catching_up` until the
  feeder's barrier). A corrupt, incompatible or unreadable snapshot is logged
  and counted (`knotrel_snapshot_operations_total{operation="restore",outcome="fallback"}`),
  and the graph starts `uninitialized` as without snapshots; no file is
  deleted. The engine may be changed between restarts.

## Data directory

Experimental, new in 1.4 ([http-api.md](http-api.md#persisted-graphs-experimental-new-in-14),
[ADR 0022](architecture/0022-persistent-catalog-and-idempotent-creation.md)).
It persists the graphs created through `POST /v1/graphs` with
`mode: source_managed`:

```sh
mkdir -p /srv/knotrel/data && sudo chown 10001:10001 /srv/knotrel/data
docker run -d --name knotrel -p 127.0.0.1:8080:8080 \
  -e KNOTREL_DATA_DIR=/data \
  -v /srv/knotrel/data:/data --stop-timeout 15 knotrel-server:example
```

- **One owner, and not with `KNOTREL_SNAPSHOT_DIR`.** Same lock rules as the
  snapshot directory (`store.lock`). Setting both variables fails startup; in
  source-managed mode the default graph's snapshots go to
  `graphs/default/snapshots/`. To move a 1.3 snapshot directory, stop the
  server and move its files there.
- **Files.** `catalog-<sequence>.knrc` (the catalog, rewritten whole on every
  creation, record update and deletion) and `graphs/<graph_id>/`.
- **Startup.** Deletions published before a crash are finished, directories
  without a catalog entry are removed, and every catalogued graph comes back
  empty and `uninitialized` with its record, to be rebuilt by its feeder.
  Startup fails on a locked, unreadable or corrupt directory: restore the
  directory from a copy rather than deleting the catalog, which would lose
  every persisted graph.
- **Permissions.** The catalog holds tenant names and metadata, unencrypted:
  protect the directory like the data.
- **Storage format upgrades.** A release that needs a newer format than the
  directory holds refuses to start, naming the format, the version found and
  the version required. It never upgrades the directory on its own, because
  the previous release cannot open an upgraded directory. To upgrade:
  1. with the previous release still running, back up every durable and
     snapshot graph ([Backup and restore](#backup-and-restore)) and copy the
     backup sets off the host;
  2. stop the server; if you can, also keep a copy of the stopped data
     directory;
  3. start the new release once with `KNOTREL_STORAGE_FORMAT_UPGRADE=true`
     (experimental, new in 1.5). The upgrade runs before the directory is
     opened, and the log names each format it rewrote. If it is
     interrupted, start the same release again: it finishes the upgrade,
     with or without the setting;
  4. remove the setting for later starts, so that no future upgrade happens
     without a decision.

  To roll back, restore the backups with the previous release into a fresh
  data directory; what was written after them is lost. Outside cluster mode
  no format of 1.5 needs an upgrade: a 1.4 data directory opens as it is.
  Cluster mode (experimental) upgrades the catalog at its first start, which
  is why it requires `KNOTREL_STORAGE_FORMAT_UPGRADE=true`
  ([compatibility.md](compatibility.md#71-storage-format-versions)).

## Backup and restore

Experimental, new in 1.4 ([http-api.md](http-api.md#backup-and-restore-experimental-new-in-14),
[ADR 0021](architecture/0021-backup-restore-and-format-upgrade.md)). Backs up
and restores catalogued `durable` and `external/snapshot` graphs of the data
directory, one graph per backup, while the server keeps serving.

```sh
mkdir -p /srv/knotrel/backups && sudo chown 10001:10001 /srv/knotrel/backups
docker run -d --name knotrel -p 127.0.0.1:8080:8080 \
  -e KNOTREL_DATA_DIR=/data -e KNOTREL_BACKUP_DIR=/backups \
  -v /srv/knotrel/data:/data -v /srv/knotrel/backups:/backups \
  --stop-timeout 15 knotrel-server:example
```

- **Placement.** `KNOTREL_BACKUP_DIR` must not be inside the data directory
  or contain it (startup fails). Put it on another volume, ideally another
  disk, and copy finished sets off the host: a backup on the same disk does
  not survive the disk. The nodes of a cluster may
  [share one](cluster-deployment.md#sharing-the-backup-directory).
- **Take a backup.** `POST /v1/graphs/<graph_id>/backups` with the
  `graph-admin` role, optionally `{"backup_id": "orders-2026-12-03"}`. The
  201 reports `checkpoint_position`, `end_position` (E) and `completed_at`:
  the backup holds every write acknowledged up to E. Writes continue meanwhile.
  One backup per graph at a time.
- **Copy it off the host.** A set is the directory `<backup_id>/`; its
  `MANIFEST` is written last, so copy only sets that have one, and copy the
  whole directory. `GET /v1/backups` lists only complete sets. Copy a set back
  into `KNOTREL_BACKUP_DIR` under the same name to restore it.
- **Check what you have.** `GET /v1/backups?graph_id=<graph_id>` lists a
  graph's backups, newest first, with their positions and times;
  `knotrel_backup_last_success_timestamp_seconds` alerts on a missed backup.
- **Restore.** `POST /v1/backups/<backup_id>/restore` creates a new graph from
  the backup, at E, with a new `GraphId`; the original graph, if still
  present, is untouched. Clients must be pointed at the new ID. On a rebuilt
  node, `{"keep_graph_id": true}` restores under the original ID, which is
  refused while any catalogued graph holds it. Every file is verified before
  anything is written: a damaged or incomplete set is refused and creates
  nothing. Send an `Idempotency-Key` so that a retry after a lost response
  does not restore twice.
- **After a restore.** A durable graph takes writes at once from E; writes
  acknowledged after E are lost (no point-in-time recovery). A snapshot graph
  waits for its feeder: start a feeder session and let it catch up from the
  snapshot's source position to a barrier before it is ready.
- **Crash during a restore.** Nothing is published before the catalog is:
  the next startup removes the partial graph directory, and the restore can
  be sent again.
- **Put a graph back in place.** `POST /v1/graphs/<graph_id>/replace`
  with `{"backup_id": "<backup_id>"}` replaces the graph's data with a backup
  of that same graph and keeps its `GraphId` and record. Clients keep their
  URLs. The graph serves until the swap, writes admitted before it complete
  first, and a crash during it leaves complete files: the previous ones,
  which the next startup restores, or the restored ones. Retry on 409
  `snapshot_in_progress` (a checkpoint or snapshot was being published).
  A durable graph's state version keeps growing. An `external/snapshot`
  graph (new in 1.5) starts a new generation at the backup's source position
  and is not ready until its feeder reaches a barrier: the feeder keeps its
  session, gets `stale_generation` for its old generation, and resumes from
  the position the graph reports.
- **Upgrades.** 1.4 rewrites no file of a 1.3 directory, and 1.5 none of a
  1.4 directory ([compatibility.md](compatibility.md#71-storage-format-versions)).
  A release that needs a newer format rewrites files only after the opt-in
  described in [Data directory](#data-directory). A file
  of a version this release does not read, for example one written by a
  newer release, stops startup with the file, the version found and the
  versions supported; it is never skipped or rewritten. Take backups before
  an upgrade: a backup is restored by its own release and newer ones, and a
  newer release's backup is refused (409 `backup_unsupported_version`).
- **Retention.** The server never deletes backups. Remove old sets with the
  usual file tools; a set being written has no `MANIFEST` yet.
- **Permissions.** A set holds the graph's data and record (tenant, name,
  metadata), unencrypted: protect it like the data directory. Each tenant
  sees and restores only its own backups; a backup copied in from another
  server keeps the tenant recorded in it.

## TLS on the client listener

Experimental, new in 1.9
([ADR 0036](architecture/0036-client-listener-tls.md)). Use it when clients
reach Knotrel without a gateway over a network that others may read. It
encrypts the traffic and lets clients check the server's name. **By itself it
does not identify clients:** keep the listener reachable only by clients you
trust, or [require a certificate](#clients-identified-by-certificate). For
clients you do not trust, use a [gateway](#gateway-with-tls-and-authentication).

```sh
KNOTREL_TLS=server
KNOTREL_TLS_CERT_FILE=/etc/knotrel/tls/cert.pem   # the server's certificate, then its intermediates
KNOTREL_TLS_KEY_FILE=/etc/knotrel/tls/key.pem     # readable only by the server's user
```

- **The certificate** must name the host that clients use, and clients must
  trust its CA. The server checks that the key matches the certificate. It does
  not check the name, the issuer or the expiry date: watch the expiry yourself.
- **Switch everything at the same time.** The port stops answering plain HTTP,
  so clients, health checks and Prometheus change to `https://` together with
  the server. In cluster mode, `KNOTREL_CLUSTER_ADVERTISE_URL` becomes
  `https://` too. The health check built into the example image uses plain
  HTTP: replace it.
- **Keep connections open** and use them for many requests. TLS adds little to
  a request on an open connection, and much more to one that opens its own: in
  [our measurement](https://github.com/knotrel/knotrel-benchmarks/blob/main/results/v1.9.0-client-tls/REPORT.md),
  up to 0.05 ms and about 1 to 2 ms for a small request, on one machine and
  without a real network.
- **The reference PostgreSQL feeder cannot connect**, because it does not
  support TLS.
- **The console** connects with `KNOTREL_CONSOLE_UPSTREAM=https://...`, but
  does not verify the server's certificate. Run it next to the server, or on a
  network you trust.
- **Not with gateway identity.** `KNOTREL_AUTH=gateway-identity` with
  `KNOTREL_TLS=server` fails startup.

**Renewing the certificate.** Replace the two files; no restart is needed. The
server reads them every 30 seconds. New connections use the new certificate,
and open ones keep the old one until they close. If the files do not load, for
example because only one of them was replaced, the server keeps the previous
certificate, logs a warning and counts
`knotrel_tls_reloads_total{result="failure"}`. It tries again 30 seconds
later.

**Check it:**

```sh
curl --cacert ca.pem https://knotrel.example.com:8080/ready
```

`knotrel_tls_handshake_failures_total` counts connections closed without a
completed handshake. If it grows right after the switch, some client probably
still uses plain HTTP or does not trust the CA.

### Clients identified by certificate

Experimental, new in 1.9
([ADR 0055](architecture/0055-client-certificate-identity.md)). Use it
when a few services you know reach Knotrel without a gateway, and each should
have its own rights. It does not make the listener safe for untrusted clients:
for them, use a [gateway](#gateway-with-tls-and-authentication).

You need a CA of your own that signs the clients' certificates. Add to the TLS
settings above:

```sh
KNOTREL_AUTH=client-certificate
KNOTREL_TLS_CLIENT_CA_FILE=/etc/knotrel/tls/client-ca.pem
KNOTREL_AUTH_CERTIFICATE_MAP_FILE=/etc/knotrel/certificate-map.json
```

- **Each client certificate** needs the extended key usage `clientAuth` and a
  DNS name or a URI, such as a SPIFFE ID, as subject alternative name. The
  common name is not used.
- **The [map](http-api.md#client-certificates)** gives each name a subject, an
  optional tenant and roles. Give each service only the roles it needs. Only
  the operator should be able to write the map and the CA file: they decide who
  gets in.
- **What cannot connect:** the [console](console.md), and the reference
  PostgreSQL feeder, which does not support TLS. **Prometheus** can, with a
  certificate that has the role `metrics`, set as `cert_file` and `key_file` in
  its `tls_config`.

**Check it:**

```sh
curl --cacert ca.pem --cert client.pem --key client-key.pem https://knotrel.example.com:8080/v1/info
```

A refused handshake means that the certificate is missing, expired, not for
clients, or from another CA. A 401 means that it is valid but not in the map,
or revoked; the server's log names the reason.

**Health checks.** The probes need a certificate too, so a Kubernetes HTTP
probe cannot work. Use an exec probe with its own certificate, whose only role
is `probe`. The image must contain an HTTPS client, such as `curl`:

```yaml
readinessProbe:
  exec:
    command:
      - curl
      - --fail
      - --silent
      - --show-error
      - --max-time
      - "3"
      - --cacert
      - /etc/knotrel/probe/ca.pem
      - --cert
      - /etc/knotrel/probe/client.pem
      - --key
      - /etc/knotrel/probe/client-key.pem
      - --connect-to
      - "::127.0.0.1:8080"
      - https://knotrel.example.com:8080/ready
  timeoutSeconds: 5
```

For liveness, use the same command with `/health`. `--connect-to` reaches the
server in its own pod while still checking the name in its certificate. Renew
the probe's certificate in time: once it expires, the probes fail and
Kubernetes restarts the pod.

A TCP probe needs no certificate, but it only shows that the port is open. It
does not show that the server is ready, so do not route traffic by it alone.

**Changing the client CA** without an interruption:

1. Put the old and the new CA certificates in the client CA file.
2. Give every client a certificate of the new CA.
3. Remove the old CA from the file.

**Taking access away.** Every change of the two files applies within 30
seconds, on open connections too; no restart is needed. Replace a file whole,
by renaming a new one over it. A request already running is completed.

- *A service:* remove its entry from the map.
- *A stolen or lost certificate, while the service goes on:* give the service a
  certificate with a **new key**, then add the old key's fingerprint to
  `revoked_keys` in the map:

  ```sh
  openssl x509 -in old-client.pem -noout -pubkey | openssl pkey -pubin -outform DER | openssl dgst -sha256
  ```

  This is the fingerprint of the public key, not the one that
  `openssl x509 -fingerprint` prints, which a thief could change. Keep the entry
  until the certificate has expired.

**Check that the change was applied.** If a file does not load, the server keeps
the previous one, and with it the access you meant to remove. It logs a warning
and counts `knotrel_client_certificate_reloads_total{result="failure"}`: alert
on it.

There is no support for revocation lists (CRL) or OCSP. Certificates that live
for days, renewed automatically, limit what a stolen one is worth.

## Gateway with TLS and authentication

By default Knotrel has no TLS or authentication of its own. The supported way to expose
it beyond a trusted host is a gateway in front of it, with Knotrel reachable
only by that gateway. [`examples/gateway/`](../examples/gateway/compose.yaml)
is a validated example (roadmap 0.9.5):

```sh
examples/gateway/setup.sh        # TLS certificate and credentials, into .generated/ (ignored by git)
docker compose -f examples/gateway/compose.yaml up --build
examples/gateway/smoke-test.sh   # the checks below; also run by the gateway CI workflow
```

- **Knotrel is loopback-only.** It binds `127.0.0.1:9080`
  (`KNOTREL_ALLOW_NON_LOOPBACK=false`). The console and the gateway share its
  network namespace (`network_mode: service:knotrel`); the console listens on
  `127.0.0.1:8080` there (`KNOTREL_CONSOLE_LISTEN`), so only the gateway's
  TLS listener (8443, published on the host's loopback) is reachable.
- **TLS** 1.2 or 1.3 only; plain HTTP and older protocol versions are refused.
  The example's certificate comes from a local CA generated by `setup.sh`,
  whose key is deleted after signing; the gateway mounts only its own
  certificate and key. Use your own certificates in production.
- **Authentication at the gateway, authorization at the gateway and in
  Knotrel** (HTTP Basic over TLS, separate credential files; Knotrel runs with
  `KNOTREL_AUTH=gateway-identity` and enforces the roles the gateway forwards,
  see [gateway-verified identity](#gateway-verified-identity)):

  | Credential | Allowed by the gateway | Roles forwarded to Knotrel |
  | --- | --- | --- |
  | operator | console UI, `/v1/*` except the feeder routes, `/metrics`, probes | `read,inspect,mutate,metrics,probe`, tenant `example` |
  | feeder | `/v1/feeder/*`, probes | `feeder-control,feeder-data,import,probe`, no tenant |

  A credential cannot use the other's routes. Behind the gateway the console
  still applies its own route allowlist and `Host`/`Origin` checks.
- **What the smoke test checks:** TLS with valid credentials; refusal without
  or with wrong credentials; operator queries and mutations; the operator
  refused on feeder routes and the feeder refused on the operator API, while
  feeder requests reach Knotrel; the console and its API through the
  gateway; plain HTTP refused; TLS 1.2 and 1.3 negotiated, and the gateway's
  effective configuration allowing nothing older (a client probe cannot show
  that refusal, since current clients refuse TLS 1.1 themselves); no CA key in
  the gateway; Knotrel unreachable from the host, and Knotrel and the console
  unreachable from another container on the Compose network. For the
  gateway-verified identity: Knotrel reports `gateway-identity`; forged
  client `X-Knotrel-Auth-*` values (malformed, duplicated, or roles that would
  be refused) never reach Knotrel on the API, mutation, probe and metrics
  routes; another reserved header fails closed (401 from Knotrel); inside the
  namespace Knotrel refuses the feeder's identity on `/v1/info` (403) and a
  probe without identity (401). Knotrel reports its rate limit
  (`KNOTREL_RATE_LIMIT=6000/min` in the example), and with
  `KNOTREL_AUDIT=changes` (JSON logs, `LOG_FORMAT=json`) the operator's
  mutation is audited under the identity the gateway verified, never under a
  forged one. Through the console: the operator's identity
  reaches Knotrel (statistics and the graph list answer 200), forged client
  identity values are overwritten, and another reserved header is dropped by
  the console instead of reaching Knotrel. A second phase restarts Knotrel with
  `KNOTREL_EXAMPLE_AUTH=none` (rate limit and audit off, as they require the
  extension) and checks that identity headers are ignored, that no rate limit is reported, and
  that the console API works through the gateway. Credentials are passed to
  curl in files, not on its command line.
- **Console with gateway identity** (since v1.3.0, [#226](https://github.com/knotrel/knotrel/issues/226)):
  the gateway overwrites the identity headers on the console location too, and
  the console, with `KNOTREL_CONSOLE_FORWARD_GATEWAY_IDENTITY: 'on'` set
  explicitly in the example (it is off by default), relays exactly those three
  to Knotrel. The console listens on
  loopback inside the shared namespace, so only the gateway reaches it
  ([console requirements](console.md#gateway-verified-identity)).
- **Limit of the example:** HTTP Basic with static files is an example, not a
  recommendation: use the organization's identity provider at the gateway.

### Gateway-verified identity

Experimental, new in 1.3 ([ADR 0017](architecture/0017-authentication-and-trust-boundary.md);
wire contract: [authentication](http-api.md#authentication-opt-in)). With
`KNOTREL_AUTH=gateway-identity`, Knotrel authorizes every request, probes and
metrics included, from the identity a gateway has verified and forwards in
`X-Knotrel-Auth-Subject`, `X-Knotrel-Auth-Roles` and optionally
`X-Knotrel-Auth-Tenant`. It is off by default.

**Requirements.** Knotrel cannot tell a gateway from a client: whoever can
send these headers to its listener can claim any identity. Both conditions
are therefore mandatory, and the startup log repeats them:

1. **The gateway overwrites every identity header on every request it
   forwards**, on every route, probes and the console included, whether or
   not the client sent one. Setting the headers only after a successful login,
   or appending them, lets a client forge an identity. The console location
   counts when the console relays identity: with
   `KNOTREL_CONSOLE_FORWARD_GATEWAY_IDENTITY=on` it relays the three headers
   it receives to Knotrel ([console](console.md#gateway-verified-identity)). With nginx,
   `proxy_set_header` replaces the client's value (an empty value removes the
   header); remember that nginx inherits `proxy_set_header` only into
   locations that set none, so include the identity headers in every
   location ([`identity-headers.conf`](../examples/gateway/identity-headers.conf)).
2. **The listener is reachable only from trusted peers, in practice the
   gateway**: loopback in a network namespace shared only with the gateway
   (as in the example) or a network policy that admits only the gateway. A process that connects directly can send
   any identity. The same holds for the console container's listener when
   the console relays identity headers
   ([how](console.md#making-the-console-reachable-only-by-the-gateway)).

Knotrel adds two safeguards that do not replace the conditions: any
`X-Knotrel-Auth-*` header sent twice, any unknown header with that prefix and
any malformed value answer 401, so a gateway that appends instead of
overwriting, or a client header it does not know about, fails closed; and
`KNOTREL_AUTH_TRUSTED_PEERS` (optional) refuses connections whose peer
address is outside the listed addresses or CIDR ranges. The allowlist uses the
TCP peer, never `X-Forwarded-For`; it is useful when the gateway connects over
a network from a fixed address and adds nothing on loopback in a shared
namespace, where every peer is `127.0.0.1`.

A minimal nginx mapping, as in the example:

```nginx
map $remote_user $knotrel_auth_roles {
    default  "";                                        # unknown user: no roles, 403
    operator "read,inspect,mutate,metrics,probe";
    feeder   "feeder-control,feeder-data,import,probe";
}
map $remote_user $knotrel_auth_tenant {
    default  "";                                        # no tenant: no graph resources
    operator "example";
}
# in every location that proxies to Knotrel or to the console:
proxy_set_header X-Knotrel-Auth-Subject $remote_user;
proxy_set_header X-Knotrel-Auth-Roles   $knotrel_auth_roles;
proxy_set_header X-Knotrel-Auth-Tenant  $knotrel_auth_tenant;
```

- **Roles** grant exactly one action each: `probe`, `metrics`, `read`,
  `inspect`, `mutate` (with `read` for mutations), `feeder-control`,
  `feeder-data`, `import`, `graph-admin`, `tenant-admin`, and, only in
  cluster mode, `cluster-admin` ([role table](http-api.md#roles-and-actions)).
  Without cluster mode `cluster-admin` is an unknown role and answers 401.
  Separate feeder roles close the feeder takeover by a query client inside
  the boundary ([threat model](threat-model.md) G3) without relying only on
  the gateway's routing.
- **Tenants and graph resources** (experimental, `/v1/graphs`,
  [graph resources](http-api.md#graph-resources-experimental-new-in-13)):
  the gateway's `X-Knotrel-Auth-Tenant` is the only source of the tenant that
  owns a graph, so set it per credential (never from client input); a
  principal without a tenant cannot use these routes. `graph-admin` creates,
  changes and deletes graphs; `tenant-admin` lets an operator act on another
  tenant's graphs with the `tenant` parameter and should be given only to
  administrators. Bound each tenant with `KNOTREL_TENANT_MAX_GRAPHS` (default
  16). Tenants and the descriptive `environment` field do not isolate
  production from other workloads: use separate deployments and credentials
  for that.
- **Cluster administration** (experimental, new in 1.5, cluster mode only):
  `cluster-admin` grants the routes under `/v1/cluster/`, which show every
  node and every tenant's graphs with their owners and move, drain and adopt
  graphs
  ([cluster administration](http-api.md#cluster-administration-cluster-mode-experimental)).
  Give it only to the cluster's operators. The role exists only in cluster
  mode: without it, a gateway that sends `cluster-admin` gets 401
  `unauthenticated`, as for any unknown role.
- **Probes need an identity.** An orchestrator that probes Knotrel directly
  must send `X-Knotrel-Auth-Subject` and `X-Knotrel-Auth-Roles: probe` from
  inside the trusted boundary (the example's Compose health check does), or
  probe through the gateway.
- **Errors:** 401 `unauthenticated`, 403 `forbidden`; neither the response
  nor the log contains the subject, tenant, roles or any header value.
- **Rate limits and audit** (experimental, new in 1.4): add
  `KNOTREL_RATE_LIMIT` (and optionally `KNOTREL_RATE_LIMIT_BURST`) for a
  request budget per identity `(tenant, subject)`, and `KNOTREL_AUDIT=changes`
  for one audit event per change or refusal on the `knotrel::audit` log target
  ([rate limits](http-api.md#rate-limits), [audit output](http-api.md#audit-output)).
  Both need this mode. Probes, metrics and feeder routes are never rate
  limited. Size the rate from the clients' expected load; a rate limit at the
  gateway (per client address or credential) remains useful for traffic that
  never authenticates, which Knotrel answers with 401 at no token cost.
- **Not covered:** this mode does not make direct untrusted exposure (E4)
  supported and does not add TLS between the gateway and Knotrel:
  [TLS on the client listener](#tls-on-the-client-listener) cannot be combined
  with it.

### Supported deployment for untrusted clients

Experimental, new in 1.4 (issue [#185](https://github.com/knotrel/knotrel/issues/185),
criteria M8.2–M8.5). Clients that are not trusted (for example users of a
public application) may use Knotrel **only through a gateway, and only when
every condition below holds.** Exposing the Knotrel listener itself to them
(E4) stays unsupported in every configuration.

1. **Gateway-verified identity** (`KNOTREL_AUTH=gateway-identity`) with both
   [requirements](#gateway-verified-identity): the gateway overwrites every
   `X-Knotrel-Auth-*` header on every forwarded request, and only the gateway
   can reach the listener. The gateway authenticates every request with a
   standard mechanism (OIDC, client certificates, …) and terminates TLS.
2. **Least-privilege roles and tenants per credential**: untrusted clients get
   only the roles they need (typically `read`, perhaps `inspect`); never
   `feeder-control`, `feeder-data`, `import`, `graph-admin`, `tenant-admin`
   or (in cluster mode) `cluster-admin`. The feeder uses its own credential, reachable only from the trusted side.
3. **A rate limit per identity** (`KNOTREL_RATE_LIMIT`), sized for the
   expected load, plus a rate or connection limit at the gateway for traffic
   that does not authenticate.
4. **Audit output** (`KNOTREL_AUDIT=changes` at least), shipped to a log
   pipeline that retains and protects it.
5. **The default resource bounds or tighter ones**: finite
   `KNOTREL_MAX_NODES` and `KNOTREL_MAX_EDGES`, the 1 MiB body and 1024-operation
   batch limits, `KNOTREL_MAX_PENDING_JOBS`, `KNOTREL_MAX_CONNECTIONS`, the
   header and request timeouts, and the per-tenant quotas
   ([resource bounds](http-api.md#resource-bounds)); body limits and timeouts at
   the gateway as well.

**Residual limits, stated explicitly:**

- **CPU time and graph-lock time per request are not bounded.** The rate
  limit bounds how many requests an identity sends, not what each one costs:
  a batch of 1024 operations, a costly query on a large graph or an import
  holds the graph lock (exclusively, for writes) while it runs, and every
  request of that graph waits behind it until `KNOTREL_REQUEST_TIMEOUT_MS`.
  Mitigations are deployment choices: small graphs per tenant, few clients
  with `mutate`, `KNOTREL_MAX_CONCURRENT_QUERIES`, and the gateway's own
  limits ([threat model](threat-model.md) G2).
- The identity table of the rate limiter is global (10 000 identities): a
  tenant with many active identities can delay the first request of a new
  identity of another tenant, for at most `burst / rate`.
- Audit events are log output, not a tamper-evident record.
- Untrusted clients that reach the console reach it through the same
  gateway; the console's own requirements apply
  ([console](console.md#gateway-verified-identity)).

## Upgrade between minor versions

Without a data directory, Knotrel keeps no state on disk, so an upgrade
carries nothing over: the new process starts empty and is rebuilt like after
any restart. With `KNOTREL_DATA_DIR`, the new release opens the directory as
it is, unless it needs a newer storage format; see
[Data directory](#data-directory) for the opt-in upgrade and its rollback.
Compatibility rules are in [compatibility.md](compatibility.md).

1. **Before:** read the release notes for deprecated or changed surfaces and
   for new `KNOTREL_*` settings (new settings default to the previous
   behavior). Check that the console's supported server range
   (`knotrel.supportedServer`, [console guide](console.md)) includes the new
   version; console and server are released together and upgraded together.
2. **Stop** the old server with SIGTERM and let it drain
   ([Stop and drain](#stop-and-drain)).
3. **Start** the new version with the same configuration.
   - **Source-managed:** the feeder sees a new `instance_id` and rebuilds the
     graph from the source (`create_only` import, catch-up, barrier). `/ready`
     answers 503 until then; route traffic by `/ready`. The reference
     PostgreSQL feeder does this on its own (a new snapshot and slot; the old
     slot is dropped).
   - **Standalone:** the graph is empty; clients must load it again.
4. **Verify:** `GET /v1/info` (engine and settings), `GET /ready` returns
   200, graph counts in `GET /v1/stats` match the source, and the console's
   Overview shows the expected server.
5. **Rollback** is the same procedure with the previous version: nothing was
   persisted, so nothing has to be converted back.

Without downtime: start the new version as a second instance with its own
feeder (in the reference feeder, a distinct slot prefix), wait until it is
`ready`, switch the gateway's upstream to it, then stop the old instance.

The upgrade path is tested end to end by the PostgreSQL feeder's
`upgrade_from_previous_release` test: a server of the previous release is
fed and converged, stopped with SIGTERM, replaced by the current build on the
same port, and the feeder's rebuild converges again
([postgres-feeder workflow](../.github/workflows/postgres-feeder.yml)).

## Transition evidence

The transcript below observes these transitions:
- `uninitialized` → `ready` after feeding;
- `ready` → `stale` after feeder exit;
- restart → `uninitialized` → `ready`;
- `draining` → exit 0.

The remaining documented transitions are covered by tests in
`crates/knotrel-server/tests/`:

| Transition | Test |
|---|---|
| `loading` cannot be promoted by a barrier | `bootstrap.rs` `test_2_initial_loading_cannot_be_promoted_by_a_barrier` |
| Failed or cancelled import → `uninitialized` | `bootstrap.rs` `test_3_initial_import_failure_or_cancellation_reverts_loading_to_uninitialized` |
| Import → `catching_up` | `bootstrap.rs` `test_4_successful_import_remains_catching_up` |
| Heartbeat after expiry stays `stale`; a new epoch plus a barrier restores `ready` | `e2e_rebuild.rs` `test_07_lease_expiry_cannot_be_repaired_by_heartbeat_alone`; `bootstrap.rs` `test_13_heartbeat_after_expiry_does_not_restore_ready` |
| `desynchronized` → rebuild | `events.rs` `test_19_stop_event_application_after_desynchronization_and_rebuild_recovery`; `e2e_rebuild.rs` `test_23_recovery_helper_requires_rebuild_after_desynchronizing_rejection` |
| `unverifiable_duplicate` → replacement import | `e2e_rebuild.rs` `test_11_unverifiable_duplicate_requiring_safe_recovery` |
| `draining` cannot be reversed | `bootstrap.rs` `test_16_draining_cannot_be_reversed_by_feeder_requests` |

## Appendix: verification transcript

The full sequence is scripted in
[`check-deployment.sh`](../examples/container/check-deployment.sh):
- it uses bounded polls rather than fixed sleeps as evidence;
- it probes `/ready` immediately after each feeder exit;
- it exits non-zero on any unexpected outcome.

```sh
FEEDER=target/release/examples/external_feeder examples/container/check-deployment.sh
```

**Recorded 2026-11-12** on macOS arm64 with Docker Engine 29.1.2 (linux
aarch64 VM). Source: a working tree based on `cdb0e5b` with the Package 1/2
documentation and example files uncommitted.

This is **not** the release-candidate record. Per the closure plan, the
transcript must be repeated from the release-candidate SHA. It must also be
repeated after any later change to `examples/container/**`,
`crates/knotrel-server/examples/external_feeder.rs`,
`crates/knotrel-server/tests/common/feeder.rs` or the server sources.

For this run the feeder was built with a separate `CARGO_TARGET_DIR`, which
left the preserved measurement driver under `target/` untouched.

Image build: `docker build -f examples/container/Dockerfile -t knotrel-server:example .`
exited 0, producing image `sha256:ba5b4404dca6…`.

```text
== image and feeder
image=sha256:ba5b4404dca67c33b2c602fb3c4c0a88c70a8ee0c929b0e517ed7cf3576fc720 feeder=../knotrel-deploy-check/target/release/examples/external_feeder out=../knotrel-deploy-check/script-run
== 1. start container (source-managed, published on 127.0.0.1 only)
  PASS docker run: 0
  PASS container user: 10001:10001
  PASS uid inside container: 10001
[20:51:17.665] /health 200
  PASS docker HEALTHCHECK: healthy
== 2. readiness before any feeder request
  PASS /ready at startup: 503 {"status":"uninitialized"}
== 3. feeder run 1 (initial import, catch-up, barrier)
[20:51:23.066] feeder exit=0; /ready probed 0.045 s after exit -> 200 {"status":"ready"}
  PASS feeder exit status: 0
  PASS /ready immediately after feeder: 200 {"status":"ready"}
== 4. lease expiry after feeder exit (bounded 30 s poll)
[20:51:33.574] stale observed 10.496 s after feeder exit
  PASS /ready after lease expiry: 503 {"status":"stale"}
  PASS /health while stale: 200
== 5. restart (graph state is lost)
  PASS docker restart: 0
[20:51:33.934] /health 200
  PASS /ready after restart: 503 {"status":"uninitialized"}
== 6. feeder run 2 (authoritative rebuild)
[20:51:34.056] feeder exit=0; /ready probed 0.052 s after exit -> 200 {"status":"ready"}
  PASS feeder exit status: 0
  PASS /ready immediately after feeder: 200 {"status":"ready"}
== 7. stop (SIGTERM, drain)
  PASS docker stop: 0
  PASS container exit code: 0
  PASS OOM killed: false
2026-11-12T20:51:33.628259Z  INFO knotrel_server: shutdown requested
2026-11-12T20:51:33.628338Z  INFO knotrel_server::serve: draining open_connections=0 outstanding_jobs=0 timeout_ms=10000
2026-11-12T20:51:33.628464Z  INFO knotrel_server: shutdown complete
2026-11-12T20:51:34.092207Z  INFO knotrel_server: shutdown requested
2026-11-12T20:51:34.092236Z  INFO knotrel_server::serve: draining open_connections=0 outstanding_jobs=0 timeout_ms=10000
2026-11-12T20:51:34.092303Z  INFO knotrel_server: shutdown complete
== result: 0 failure(s); logs in ../knotrel-deploy-check/script-run
exit=0
```

Notes:
- The two drain sequences in the log come from the `docker restart` (first)
  and the final `docker stop` (second). Each drained with no outstanding work.
- Each feeder log shows 34 passed checks. In `--addr` mode the feeder's own
  restart step prints only its header and is skipped; the restart here is
  external.
- The server's startup warning still reads "v0.1.0 has no authentication…".
  That text is in production code and is intentionally left unchanged in this
  package.

**Rust 1.100.0 revalidation, 2026-11-12:** The updated container was built on
the same platform from the uncommitted working tree, using the digest-pinned
bootstrap image. The separately built Rust 1.100.0 feeder and image
`sha256:77895d533a3ab9a7176e9686d27299a7935a832435cd2cbb11b3ae94cf5292d2`
passed `check-deployment.sh` with zero failures. Startup was `uninitialized`;
readiness was `ready` immediately after each feeder exit; lease expiry produced
`stale`; restart returned to `uninitialized`, followed by a successful rebuild;
and shutdown exited 0 without an OOM kill. This remains a pre-RC check and does
not replace the required RC-SHA transcript.

**Candidate deployment check, 2026-11-13:** The image and reference feeder were
built from clean commit `a076c031a94e9e72c8b80b78e1dc512f51599220` on macOS
arm64 with Docker Engine 29.1.2 and a Linux arm64 VM. Both builds exited 0.
The image ID was
`sha256:4240c876759512a00c96d3118aa8275ccee66951b5602b6500a87181faa057fe`;
the feeder SHA-256 was
`3a95772ef9691393d621cffe8cbf07ac2e2ee2c86dec1f232be41f48aa0ea0bb`.
The [full transcript and logs](../../evidence/v0.3.0-package4-local-20261113T063235Z-a076c03/deployment/transcript.txt)
are retained in the maintainer workspace. Times below are UTC:

```text
06:33:40.202 /health 200; container user and uid 10001; HEALTHCHECK healthy
             /ready 503 {"status":"uninitialized"} before feeding
06:33:45.922 feeder 1 exit 0; /ready 200 {"status":"ready"} after 0.049 s
06:33:56.397 /ready 503 {"status":"stale"} after lease expiry; /health 200
06:33:56.749 restart exit 0; /ready 503 {"status":"uninitialized"}
06:33:56.867 feeder 2 exit 0; /ready 200 {"status":"ready"} after 0.050 s
             docker stop exit 0; container exit 0; OOMKilled false
             check-deployment.sh exit 0; 0 failures
```

The feeder stops heartbeating when it exits; the two readiness results apply
only at the recorded probe instants. This check applies to the recorded commit
or a documentation-only descendant. Changes to the container, feeder, feeder
helper or server sources require repeating it.
