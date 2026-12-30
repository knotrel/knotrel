//! What a node keeps of the replicas that it had, besides the copies in use
//! ([ADR 0038] decision 7). Nothing here is ever read back into a graph; the
//! operator removes it.
//!
//! [ADR 0038]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0038-per-graph-replication-protocol.md

use std::io;
use std::path::{Path, PathBuf};

use serde::Serialize;

use super::follow::REPLICAS_DIR;

/// The extension of the directory with the records that a graph's leader did
/// not have, next to the graph's replica copy.
const WRITES: &str = "diverged";
/// The start of the extension of a whole copy that was replaced.
const REPLACED: &str = "lost-";

/// What was set aside.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    /// Records at the end of a replica's log that its leader did not have.
    Writes,
    /// A replica copy that had more than its leader, which could not say
    /// from where.
    Replica,
    /// The replica copy of a graph that was not in the catalog when the node
    /// started.
    Orphan,
}

/// The wire form of one file or directory that was set aside.
#[derive(Debug, Serialize)]
pub(crate) struct Aside {
    /// The graph.
    id: String,
    kind: Kind,
    /// Relative to the node's data directory.
    path: String,
    bytes: u64,
}

/// Moves `file`, which holds records taken out of the log of the replica copy
/// `copy`, out of that copy: a later copy replaces the whole directory. Where
/// it is then. Blocking.
///
/// # Errors
///
/// The file is still in the copy.
pub(super) fn keep(file: &Path, copy: &Path) -> io::Result<PathBuf> {
    let dir = copy.with_extension(WRITES);
    std::fs::create_dir_all(&dir)?;
    let name = file.file_name().unwrap_or_default().to_string_lossy();
    let free = (0..)
        .map(|n| match n {
            0 => dir.join(&*name),
            n => dir.join(format!("{name}.{n}")),
        })
        .find(|path| !path.exists());
    let to = free.expect("some name is free");
    std::fs::rename(file, &to)?;
    Ok(to)
}

/// What was set aside in the data directory `root`, by path. `orphans` are the
/// graphs whose copy no catalog entry explains. Blocking.
pub(crate) fn list(root: &Path, orphans: &[String]) -> Vec<Aside> {
    let mut found = Vec::new();
    for entry in entries(&root.join(REPLICAS_DIR)) {
        let path = entry.path();
        let (Some(id), extension) = (path.file_stem(), path.extension()) else {
            continue;
        };
        let id = id.to_string_lossy().into_owned();
        let extension = extension.map(|extension| extension.to_string_lossy());
        let mut push = |path: &Path, kind| {
            let shown = path.strip_prefix(root).unwrap_or(path);
            found.push(Aside {
                id: id.clone(),
                kind,
                path: shown.display().to_string(),
                bytes: bytes(path),
            });
        };
        match extension.as_deref() {
            Some(WRITES) => {
                for file in entries(&path) {
                    push(&file.path(), Kind::Writes);
                }
            }
            Some(extension) if extension.starts_with(REPLACED) => push(&path, Kind::Replica),
            None if orphans.contains(&id) => push(&path, Kind::Orphan),
            _ => {}
        }
    }
    found.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    found
}

/// Where the replica copy `copy`, with the identifier `id`, goes when it is
/// replaced and kept.
pub(super) fn replaced(copy: &Path, id: impl std::fmt::Display) -> PathBuf {
    copy.with_extension(format!("{REPLACED}{id}"))
}

fn entries(dir: &Path) -> impl Iterator<Item = std::fs::DirEntry> {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
}

/// The size of the files at or below `path`.
fn bytes(path: &Path) -> u64 {
    match std::fs::symlink_metadata(path) {
        Ok(found) if found.is_dir() => entries(path).map(|entry| bytes(&entry.path())).sum(),
        Ok(found) => found.len(),
        Err(_) => 0,
    }
}
