# ADR 0022: persistent catalog and idempotent creation

Status: Accepted on 2026-12-02 (knotrel/knotrel#255). Scope decisions Q7 and
Q8 approved by the maintainer on 2026-12-02. The same day the maintainer also
approved the creation idempotency rule, including its 24-hour window and its
limit of 256 keys per tenant. Issues:
[#155](https://github.com/knotrel/knotrel/issues/155) and
[#157](https://github.com/knotrel/knotrel/issues/157). Numbered 0022 because
0020 and 0021 are reserved for residency (#159) and backup (#160).

Related: [ADR 0019](0019-durable-writes.md) (durable writes), the
[v1.4 durable storage integration specification](../design/v1.4-durable-storage-integration.md)
(shared contracts and recovery checks R1–R5),
[ADR 0015](0015-graph-runtime-and-registry.md) (runtime and registry),
[ADR 0016](0016-authority-snapshots-and-restore.md) (authority, snapshots and
restore).

## Context

In 1.3, graph resources created through `/v1/graphs` live only in memory.
Their records, and the idempotency keys of `POST /v1/graphs`, are lost on
restart, and only the default graph can be snapshotted. Durable graphs
([ADR 0019](0019-durable-writes.md)) and snapshots of created graphs need
records that survive a restart. A deleted graph must also never come back
after a crash.

## Decision

1. **Q7: a catalog of persisted graphs.** With a data directory, a
   process-wide catalog keeps the record of every `knotrel/wal` graph and of
   every `external` graph, `external/none` included.
   - An `external/none` graph comes back after a restart with its record but
     uninitialized, and its source rebuilds the content.
   - `direct/none` graphs stay ephemeral and are not catalogued.
   - Without a data directory nothing is persisted, as in 1.3, and durable
     graphs cannot be created.

   The catalog is published atomically as a whole on every change. A
   process-wide limit on the number of graphs bounds its size.

2. **When creation and deletion become durable.**
   - **Creation** is durable once the catalog containing the new record has
     been published. This happens before the success response. A durable
     graph's empty log exists before that publication.
   - **A record update** is durable before its response.
   - **Deletion** is durable once the catalog marking the graph `deleting`
     has been published. This happens before the response. The graph's files
     are removed afterwards. At startup a `deleting` graph is finished and
     never loaded, and a graph directory without a catalog entry is never
     loaded and is removed. A deleted graph therefore cannot come back.

3. **Q8: created `source_managed` graphs.** With a data directory, persistence
   defaults to `snapshot` when the request omits it, and an explicit `none` is
   respected. The source stays authoritative: a restored graph becomes `ready`
   only after the feeder's barrier (ADR 0016).

4. **Creation idempotency is a catalog rule.** It is separate from the
   per-graph mutation window of ADR 0019.
   - **What is published.** For a persisted graph created with an idempotency
     key, the same catalog publication contains the graph's record and the
     creation entry: tenant, key, request digest, `GraphId` and creation time.
     Either both are durable or neither is.
   - **Retry.** An authorized retry by the same tenant with the same key and
     the same request returns the same outcome and the same `GraphId`, even
     after a crash that lost the first success response. The same key with a
     different request is refused as reused. Nothing is created in either
     case.
   - **Window.** An entry lasts 24 hours from creation. Each tenant has at
     most 256 entries still within their 24 hours.
   - **Full window.** A creation with a 257th new key, while the 256 earlier
     entries are all still within their 24 hours, is refused **before** the
     catalog is written. Retries of keys already present keep working when the
     window is full. Space frees up only as entries expire, and the oldest
     entry is never evicted early.
   - **Deleted graph.** Deleting a graph keeps its creation entry until the
     entry expires. Within the window, a retry of the same request answers
     that the graph was not found, and creates nothing.
   - **After expiry.** The key is new again. Expiry follows the wall-clock
     time recorded in the catalog, so a clock jump forward can end the window
     early, and the API contract states this.
   - **Graphs that are not persisted** (`direct/none`, or any graph without a
     data directory). Their creation keys keep the 1.3 in-memory behavior.

Routes, responses and variables are in the
[API contract](../http-api.md#durable-graphs-planned-for-140), marked as
planned. Catalog contents, layout and the recovery checks are in the
integration specification.

## Alternatives considered

- **Catalogue `direct/none` graphs too.** A graph that came back empty would
  present lost data as an existing graph. Rejected (Q7).
- **Keep creation keys in memory only, as in 1.3.** A crash between the
  catalog publication and the response would make a retry create a second
  graph. Rejected.
- **Evict the oldest key when the window is full, as 1.3 does in memory.**
  Eviction would silently end deduplication for a client still within its 24
  hours. Rejected: a full window refuses new keys instead.
- **Catalog as a log.** Faster for very many graphs, but more format and
  recovery code for a file that changes at administrative rates and has a
  bounded size. Rejected for v1.4.0.

## Consequences

- With a data directory, created `source_managed` graphs default to snapshots
  and survive restarts. Without one, behavior is as in 1.3.
- A tenant that creates more than 256 graphs with distinct keys within 24
  hours gets refusals until entries expire. Creations without a key are not
  limited by this rule.
- Startup time grows with the number of catalogued graphs. It is measured in
  [#188](https://github.com/knotrel/knotrel/issues/188).
- The catalog is neither encrypted nor authenticated. It holds tenant names
  and metadata, so the data directory must be protected like the data itself.
- Recovery checks R3, R4 and R5 of the integration specification test
  deletion, crash before the response, and a full window.
