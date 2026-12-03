//! Durable graphs (`knotrel/wal`, ADR 0019, #158): the hooks through which
//! the catalog wiring opens and creates them.
//!
//! **Owned by WP-I2 (#158).** This build cannot create or open durable
//! graphs yet: both hooks refuse, so a catalog that holds a `knotrel/wal`
//! graph fails startup instead of serving it without its log.

use knotrel_runtime::{CataloguedGraph, Persistence};

use crate::service::GraphState;
use crate::snapshot::GraphSettings;

/// Builds the state of a catalogued `knotrel/wal` graph at startup: opens
/// its log in `graph.dirs.wal`, restores the newest valid checkpoint from
/// `graph.dirs.snapshots` and replays the later records. Blocking.
///
/// The error is the reason, for the startup failure message.
pub(crate) fn open(
    graph: &CataloguedGraph,
    settings: &GraphSettings,
) -> Result<GraphState, String> {
    let _ = (graph, settings);
    Err("durable graphs (knotrel/wal) are not supported by this build".into())
}

/// Prepares the files of new catalogued graph `graph` (its directories
/// exist) before its catalog record is published (ADR 0022 decision 2):
/// for a `knotrel/wal` graph, creates its empty log in `graph.dirs.wal`;
/// other kinds need nothing. Blocking.
///
/// The error is the reason; the creation then publishes nothing.
pub(crate) fn prepare(graph: &CataloguedGraph, settings: &GraphSettings) -> Result<(), String> {
    let _ = settings;
    if graph.kind.persistence() != Persistence::Wal {
        return Ok(());
    }
    Err("durable graphs (knotrel/wal) are not supported by this build".into())
}

#[cfg(test)]
mod tests {
    use knotrel_runtime::{
        Authority, CataloguedGraph, DataLayout, GraphId, GraphKind, GraphRecord, Persistence,
        Residency, TenantId,
    };

    use crate::ServerConfig;

    fn graph(authority: Authority, persistence: Persistence) -> CataloguedGraph {
        CataloguedGraph::new(
            &DataLayout::new("/data"),
            GraphId::parse("g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90").unwrap(),
            TenantId::local_default(),
            GraphKind::new(authority, persistence).unwrap(),
            Residency::Resident,
            GraphRecord::new(0).with_engine("compact-bfs").unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn this_build_refuses_durable_graphs_only() {
        let config = ServerConfig::default();
        let durable = graph(Authority::Knotrel, Persistence::Wal);
        let settings = crate::persistence::settings(&config, &durable).unwrap();
        assert!(super::open(&durable, &settings).is_err());
        assert!(super::prepare(&durable, &settings).is_err());
        let snapshot = graph(Authority::External, Persistence::Snapshot);
        assert_eq!(super::prepare(&snapshot, &settings), Ok(()));
    }
}
