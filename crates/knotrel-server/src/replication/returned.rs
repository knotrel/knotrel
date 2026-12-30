//! The return of an old leader ([ADR 0041] decision 7): the graph that this
//! node led becomes its replica copy, so that only what it lacks is fetched.
//!
//! The graph's files are linked into the copy, and stay in the local catalog
//! as a quarantined copy until the new leader has answered that the two logs
//! agree. If it cannot say so, they are what is left of the writes that only
//! this node had: the replica takes a new copy and leaves them alone.
//!
//! [ADR 0041]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0041-replica-lifecycle-and-placement.md

use std::path::{Path, PathBuf};

use knotrel_cluster::{CatalogEntry, GraphId};
use knotrel_storage::catalog::GraphLifecycle;
use knotrel_storage::transfer::{CopyOptions, ReplicaCopy, delete_replica_copy};
use knotrel_storage::wal::LogStore as _;

use super::CopyId;
use super::follow::blocking;
use crate::cluster::ClusterNode;
use crate::migration::destination::sync_dir;
use crate::service::Service;

/// Next to the copy: the identifier of the copy that was made from the graph.
/// Of any other copy it says nothing.
const RECORD_EXTENSION: &str = "returned";

fn record(copy: &Path) -> PathBuf {
    copy.with_extension(RECORD_EXTENSION)
}

/// Whether the copy `id` in `copy` was made from the graph that this node
/// led, whose files may still be there.
pub(super) fn is_recorded(copy: &Path, id: u128) -> bool {
    std::fs::read_to_string(record(copy)).is_ok_and(|text| text == id.to_string())
}

pub(super) fn forget(copy: &Path) {
    // Left behind, it names a copy that is gone.
    let _ = std::fs::remove_file(record(copy));
}

/// Makes the copy `id` in `copy` from the graph of `entry` that this node led
/// under an earlier epoch. `false` if it has none, or one that no leader could
/// compare with its own: written before the graph had replicas, or damaged.
///
/// # Errors
///
/// The reason; try again.
pub(super) async fn take_back(
    service: &Service,
    entry: &CatalogEntry,
    copy: PathBuf,
    id: CopyId,
) -> Result<bool, String> {
    let cluster = service.cluster().ok_or("not a cluster")?;
    let key = entry.graph.as_str();
    let led = || {
        let this = cluster.node_id().as_str();
        cluster.local_graph(key).filter(|graph| {
            let stamp = graph.ownership.as_ref();
            stamp.is_some_and(|stamp| stamp.node == this && stamp.epoch <= entry.epoch.get())
        })
    };
    let Some(graph) = led().filter(|graph| graph.lifecycle != GraphLifecycle::Deleting) else {
        return Ok(false);
    };
    let tenant = crate::cluster::runtime_tenant(&entry.tenant);
    if graph.lifecycle != GraphLifecycle::Quarantined {
        // The catalog names another owner: whoever joins or claims finds the
        // same, perhaps later.
        cluster.quarantine_durably(&tenant, key).await;
        cluster.forget(key);
        if !led().is_some_and(|graph| graph.lifecycle == GraphLifecycle::Quarantined) {
            return Err("the graph that this node led is not quarantined yet".into());
        }
    }
    cluster.leading().remove(&entry.graph);
    let local = crate::graphs::graph_id(key).ok_or("the identifier is not valid here")?;
    // Its files are closed once nobody uses it any more.
    if let Ok(closing) = service.runtime().delete(&tenant, &local) {
        if let Some(loader) = &service.loader {
            loader.forget(&local);
        }
        closing.drained().await;
    }
    let dirs = cluster.data_dir().catalog().layout().graph(&local);
    let key = key.to_owned();
    blocking(move || rename_into(&copy, &key, id, dirs.wal, dirs.snapshots)).await?
}

/// [`take_back`] on disk: the log in `wal` and the checkpoints in `snapshots`
/// become the copy. Blocking.
fn rename_into(
    copy: &Path,
    key: &str,
    id: CopyId,
    wal: PathBuf,
    snapshots: PathBuf,
) -> Result<bool, String> {
    let text = |error: &dyn std::fmt::Display| error.to_string();
    if copy.exists() {
        delete_replica_copy(copy).map_err(|error| text(&error))?;
    }
    std::fs::create_dir_all(copy.parent().unwrap_or(copy)).map_err(|error| text(&error))?;
    write_record(copy, id.0).map_err(|error| text(&error))?;
    let options = CopyOptions::default();
    let taken = ReplicaCopy::take_back(copy, key, id.0, wal, snapshots, options);
    let reason = match taken {
        Ok(taken) if taken.log().epochs().is_tagged() => return Ok(true),
        Ok(_) => "it was written before the graph had replicas".to_owned(),
        Err(error) => error.to_string(),
    };
    tracing::warn!(
        graph_id = key,
        reason,
        "the graph that this node led cannot become its replica: it is kept as a quarantined \
         copy"
    );
    delete_replica_copy(copy).map_err(|error| text(&error))?;
    forget(copy);
    Ok(false)
}

fn write_record(copy: &Path, id: u128) -> std::io::Result<()> {
    use std::io::Write as _;
    let mut file = std::fs::File::create(record(copy))?;
    file.write_all(id.to_string().as_bytes())?;
    file.sync_all()?;
    copy.parent().map_or(Ok(()), sync_dir)
}

/// Deletes the graph that the copy in `copy` was made from. Blocking.
///
/// # Errors
///
/// The reason; try again.
pub(super) fn discard(cluster: &ClusterNode, graph: &GraphId, copy: &Path) -> Result<(), String> {
    let id = crate::graphs::graph_id(graph.as_str()).ok_or("the identifier is not valid here")?;
    match cluster.purge_unloaded(&id) {
        Ok(()) | Err(knotrel_runtime::CatalogWriteError::NotCatalogued) => {}
        Err(error) => return Err(error.to_string()),
    }
    forget(copy);
    Ok(())
}
