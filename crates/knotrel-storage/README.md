# knotrel-storage

Engine-neutral graph snapshots for Knotrel.

[![License: ELv2](https://img.shields.io/badge/License-Elastic%202.0-blue.svg)](LICENSE.md)

**Experimental, first published with Knotrel 1.3.** The whole public API is
classified Experimental and may change in a minor release
([stability](https://github.com/knotrel/knotrel/blob/main/docs/stability.md)).
`knotrel-server` uses it for the opt-in snapshots of its default graph and,
from 1.4.0, for the catalog, logs, checkpoints and backups of its persisted
and durable graphs.

`knotrel-storage` writes and reads *logical images* of a Knotrel graph
([ADR 0016](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0016-authority-snapshots-and-restore.md)):
every node with its active flag (isolated nodes included), every canonical
edge with its enabled flag, the graph's identity and configuration, and its
source progress (generation, revision, source ID, epoch, applied position and
delivery sequence). A snapshot never contains engine internals, so it can be
restored on any engine. It does not contain the feeder session, the
deduplication window or readiness: a restored graph is never ready by itself.

## Features

- **Deterministic format:** one logical image always gives the same bytes;
  little-endian fixed-width integers, no timestamps.
- **Integrity:** CRC-32C header and file checksums plus structural checks
  detect truncation and accidental corruption. They do not detect tampering;
  snapshots are neither authenticated nor encrypted.
- **Bounded validation:** every length and count is checked against its bound,
  the restore limits and the file length before allocation; nodes and edges
  are streamed.
- **Local filesystem store:** an exclusive OS advisory lock per directory,
  atomic publication (temporary file, `fsync`, rename, directory `fsync`),
  retention of the newest two valid snapshots by default, applied only after
  the new snapshot is durable. A failed or interrupted publication keeps the
  previous snapshots.
- **Durable storage (new in 1.4.0):** the
  write-ahead log of a durable graph (`wal`: log store interface, commit
  positions, segments, truncation holds, retention rule, idempotency window,
  and a local store with CRC-32C framed segments, torn-tail truncation and
  corruption detection), durable checkpoints (`checkpoint`: snapshot format
  version 2 with the commit position and the idempotency window; 1.3
  snapshots stay readable) and the persistent catalog of graphs with creation
  idempotency (`catalog`: atomic publication in the data directory). The log
  and the catalog also come with in-memory implementations for tests.
- **Moving a durable graph (planned, unreleased):** the storage side of
  moving a durable graph to another node (`transfer`): the newest checkpoint
  and the later log records are copied under a truncation hold, received as
  a migration copy that is never adopted as a graph, checked for gaps and
  corruption, and published at the final position once every record
  verifies. Transport-neutral: readers and writers, no network code.
- **No dependencies**, synchronous, no `unsafe`.

## Example

```rust
use knotrel_storage::{
    EdgeRecord, GraphConfig, GraphIdentity, ImageCollector, LocalStore, LocalStoreOptions,
    LogicalImage, NodeRecord, SnapshotStore, SourceProgress,
};

fn main() -> Result<(), knotrel_storage::StoreError> {
    let config = GraphConfig {
        engine: "compact-bfs".into(),
        authority: "external".into(),
        persistence: "snapshot".into(),
        ..GraphConfig::default()
    };
    let nodes = [1, 2, 3].map(|id| NodeRecord { id, active: true });
    let edges = EdgeRecord::new(1, 2, true);
    let image = LogicalImage::new(GraphIdentity::default(), config, SourceProgress::default(), nodes, edges)?;

    let store = LocalStore::open("/var/lib/knotrel/graph-1", LocalStoreOptions::default())?;
    store.publish(&mut image.source())?;

    if let Some(latest) = store.latest()? {
        let mut collector = ImageCollector::new();
        store.restore(latest.id, &mut collector)?;
        assert_eq!(collector.into_image()?, image);
    }
    Ok(())
}
```

## Platform assumptions

Process-kill safety is tested by fault injection. Power-loss safety assumes
that the file system honors `fsync` on files and directories; on Windows the
directory entry is not flushed explicitly.

## License

Elastic License 2.0 ([LICENSE.md](LICENSE.md)).
