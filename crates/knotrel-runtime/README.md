# knotrel-runtime

Several independent [Knotrel](https://github.com/knotrel/knotrel) graphs in
one process: a registry keyed by tenant and graph identifier, the graph
lifecycle, pinning of in-use graphs, per-graph fail-stop and admission.

[![License: ELv2](https://img.shields.io/badge/License-Elastic%202.0-blue.svg)](LICENSE.md)

> **Experimental.** First published with Knotrel 1.3. Its whole public API
> is classified Experimental and may change in any minor release
> ([stability](https://github.com/knotrel/knotrel/blob/main/docs/stability.md)).

`knotrel-server` runs its graph through this crate; embedders can use it to
run several graphs without the HTTP server. Design:
[ADR 0015](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0015-graph-runtime-and-registry.md).

## What it provides

- **Registry.** Graphs belong to a tenant and have opaque, server-generated
  identifiers (`g_` followed by a UUID v4). Every lookup names the tenant;
  a graph of another tenant is reported exactly like a missing graph.
- **Per-graph state and locks.** Each graph has its own read-write lock
  around a caller-defined state, its own admission lanes (shared, feeder
  data, feeder control) and optional query limiter.
- **Per-graph fail-stop.** A job that panics while holding the lock fails
  only its graph; other graphs keep serving.
- **Pinning and deletion.** Handles and admitted jobs pin their graph.
  Deletion refuses new work at once and removes the graph when the last pin
  is released, also after the drain deadline (30 s by default).
- **Process-wide import permit,** independent of the number of graphs.
- **Per-graph synchronization state.** `GraphSync` holds a source-managed
  graph's state version, generation and source cursor, feeder session and
  lease, synchronization status (with a lock-free `ReadinessWord`) and
  bounded deduplication window, with typed operations for session
  registration, heartbeats, lease checks, imports, event commits and
  barriers. It is a plain value inside each graph's state.
- **Graph records.** Each graph carries a `GraphRecord`: creation time, a
  record revision, engine and mode tokens, optional name, description and
  environment, and bounded metadata (16 entries, keys ≤ 64 bytes, values
  ≤ 256 bytes, 4 KiB in all; the `knotrel.` prefix is reserved). Records
  change through `Runtime::update_record` (merge-patch semantics, optional
  revision compare-and-set) and are listed page by page with
  `Runtime::list_page`, never under a graph lock.
- **Tenant quotas.** Graphs, pending jobs and executing jobs per tenant
  (`TenantQuotas`); only the default graph is exempt.
- **Memory budgets and residency (new in 1.4).** With
  `Runtime::with_residency` and `MemoryBudgets`, memory is bounded in
  accounted bytes over the graph, tenant and global budgets, with
  reservations taken before work that adds memory; inactive
  `Residency::Bounded` graphs are unloaded and loaded again on demand through
  a `GraphLoader`. Accounted bytes are not RSS
  ([ADR 0020](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0020-memory-budgets-and-whole-graph-residency.md)).
- **Persistent catalog (new in 1.4).** With a data directory, a
  `GraphCatalog` keeps the record of every persisted graph, published
  atomically on every change
  ([ADR 0022](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0022-persistent-catalog-and-idempotent-creation.md)).
- **Durable graphs (new in 1.4).** A `DurableLog` appends and syncs each
  write's record before the write is acknowledged; `Job::write_group` shares
  one sync among queued writes. New in 1.9: writes that can be planned in
  advance are synced without the graph lock, so reads go on meanwhile
  (`GroupCommit::plan_group`), and a `CommitGate` lets a commit wait for the
  graph's copies on other nodes. `recover` rebuilds a graph from its newest checkpoint and the log
  ([ADR 0019](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0019-durable-writes.md)).
- **Ownership fencing (new in 1.5, experimental).** For cluster mode,
  `Runtime::enable_fencing` binds the work on each created graph to its
  owner's lease and epoch: a node that loses ownership stops serving the
  graph, and a write whose outcome cannot be confirmed is reported as
  `FencedError::Unconfirmed`, never as not applied. Without fencing nothing
  changes
  ([ADR 0026](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md)).

The crate spawns no thread and needs no executor: jobs are synchronous
closures run on the caller's thread, and the only `async` functions wait for
permits. Its only Tokio feature is `sync`.

## Example

```rust
use knotrel_runtime::{AdmissionLimits, Lane, Runtime, RuntimeConfig, TenantId};

async fn example() -> Result<(), Box<dyn std::error::Error>> {
    let runtime: Runtime<Vec<u64>> = Runtime::new(RuntimeConfig::default());
    let tenant = TenantId::new("acme")?;
    let graph = runtime.create(&tenant, AdmissionLimits::new(32, 4, 2)?, Vec::new())?;

    // Admission never waits; the job itself runs on a worker thread.
    let job = graph.admit(Lane::Shared)?.start().await;
    std::thread::spawn(move || job.write(&(), |state| state.push(1)))
        .join()
        .expect("worker")?;

    // Deletion refuses new work at once and drains admitted work.
    let deletion = runtime.delete(&tenant, graph.id())?;
    drop(graph);
    assert!(deletion.is_drained());
    Ok(())
}
```

## License

Elastic License 2.0 ([LICENSE.md](LICENSE.md)).
