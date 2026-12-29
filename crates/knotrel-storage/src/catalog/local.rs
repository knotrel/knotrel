//! The catalog file and the local catalog store.
//!
//! # Catalog byte format, version 1
//!
//! All integers are little-endian and fixed-width; a text is a `u16` length
//! followed by UTF-8 bytes, an optional value a presence byte (0 or 1)
//! followed by the value when present. One catalog always encodes to the
//! same bytes.
//!
//! | Part | Content |
//! | --- | --- |
//! | Header (16 bytes) | magic `KNRLCATL`, format version `u16`, flags `u16` (none defined), CRC-32C `u32` of these 12 bytes |
//! | Graphs | count `u32`, then per graph in strictly ascending `GraphId` order: graph ID, tenant ID (optional text), creation time `u64`, revision `u64`, engine, authority, persistence and residency (tokens), name, description and environment (optional texts), metadata count `u16` and key/value texts in strictly ascending key order, lifecycle `u8` (0 active, 1 deleting) |
//! | Creation entries | count `u32`, then per entry in insertion order: tenant ID (optional text), key (text), request digest (`u16` length + bytes), graph ID (text), creation time `u64` |
//! | Trailer (12 bytes) | total file length `u64`, CRC-32C `u32` of every preceding byte |
//!
//! Every length and count is checked against its bound and the bytes left
//! before allocation, and the decoded catalog must satisfy every invariant of
//! [`Catalog`].
//!
//! # Catalog byte format, version 2 (cluster mode, new in 1.5.0)
//!
//! Version 1 with two changes to each graph: the lifecycle may also be 2
//! (quarantined), and it is followed by the ownership stamp, an optional
//! value of the node identifier (text) and the epoch (`u64`, at least 1).
//! The creation entries are followed by the ID of the etcd cluster the
//! data directory belongs to (`u64`, 0 before the node's first join;
//! [`Catalog::etcd_cluster_id`]). Only a catalog that needs it is written in version 2
//! ([`Catalog::required_version`]), or a data directory already upgraded
//! to it ([`LocalCatalogStore`]).

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

use super::{
    CATALOG_FORMAT_VERSION, CLUSTER_CATALOG_FORMAT_VERSION, Catalog, CatalogError, CatalogGraph,
    CatalogStore, CreationEntry, GraphLifecycle, MAX_CREATION_KEY_BYTES, OwnershipStamp,
};
use crate::crc::crc32c;
use crate::error::{CorruptKind, IoOp};
use crate::fsio::{Fs, RealFs, publish_atomically, remove_if_present, try_lock};
use crate::image::{MAX_METADATA_ENTRIES, MAX_METADATA_KEY_BYTES, MAX_TEXT_BYTES, MAX_TOKEN_BYTES};
use crate::wal::MAX_REQUEST_DIGEST_BYTES;

/// Default bound on the number of graphs in a catalog.
pub const DEFAULT_MAX_CATALOG_GRAPHS: u64 = 10_000;
/// Bound on the size of a catalog file, checked before it is read: 64 MiB.
pub const MAX_CATALOG_BYTES: u64 = 64 * 1024 * 1024;

/// Magic bytes at the start of every catalog file.
const MAGIC: [u8; 8] = *b"KNRLCATL";
/// Length of the fixed header.
const HEADER_LEN: usize = 16;
/// Length of the trailer.
const TRAILER_LEN: usize = 12;
/// Smallest encoded graph: 1-byte ID, absent tenant, two `u64`s, four
/// 1-byte tokens, three absent texts, no metadata, lifecycle.
const MIN_GRAPH_LEN: usize = 3 + 1 + 16 + 4 * 3 + 3 + 2 + 1;
/// Smallest encoded creation entry.
const MIN_ENTRY_LEN: usize = 1 + 3 + 3 + 3 + 8;
/// Name of the lock file in the data directory.
const LOCK_FILE: &str = "store.lock";
/// The refusal of a catalog whose encoding exceeds [`MAX_CATALOG_BYTES`].
const TOO_LARGE: &str = "catalog exceeds MAX_CATALOG_BYTES";
/// Prefix of catalog file names.
const CATALOG_PREFIX: &str = "catalog-";
/// Extension of catalog file names.
const CATALOG_SUFFIX: &str = ".knrc";
/// Extension appended to a catalog name while it is written.
const TEMP_SUFFIX: &str = ".tmp";
/// Digits of the zero-padded sequence number in a file name.
const SEQUENCE_DIGITS: usize = 20;

/// Encodes `catalog` in the oldest format version that holds it
/// ([`Catalog::required_version`]): version [`CATALOG_FORMAT_VERSION`]
/// unless it has cluster data.
///
/// The catalog's invariants guarantee that every field fits the format.
#[must_use]
pub fn encode_catalog(catalog: &Catalog) -> Vec<u8> {
    encode_catalog_as(catalog, catalog.required_version())
}

/// Encodes `catalog` with `version` in its header: the body of version 2
/// from version 2 on, else the body of version 1. `version` is at least
/// [`Catalog::required_version`].
pub(crate) fn encode_catalog_as(catalog: &Catalog, version: u16) -> Vec<u8> {
    debug_assert!(version >= catalog.required_version());
    let cluster = version >= CLUSTER_CATALOG_FORMAT_VERSION;
    let mut out = Writer(Vec::new());
    out.0.extend_from_slice(&MAGIC);
    out.0.extend_from_slice(&version.to_le_bytes());
    out.0.extend_from_slice(&0u16.to_le_bytes());
    let crc = crc32c(&out.0);
    out.0.extend_from_slice(&crc.to_le_bytes());

    out.u32(catalog.len());
    for graph in catalog.graphs() {
        out.text(&graph.graph_id);
        out.opt_text(graph.tenant_id.as_deref());
        out.u64(graph.created_at_ms);
        out.u64(graph.revision);
        for token in [
            &graph.engine,
            &graph.authority,
            &graph.persistence,
            &graph.residency,
        ] {
            out.text(token);
        }
        out.opt_text(graph.name.as_deref());
        out.opt_text(graph.description.as_deref());
        out.opt_text(graph.environment.as_deref());
        out.0
            .extend_from_slice(&(graph.metadata.len() as u16).to_le_bytes());
        for (key, value) in &graph.metadata {
            out.text(key);
            out.text(value);
        }
        out.0.push(match graph.lifecycle {
            GraphLifecycle::Active => 0,
            GraphLifecycle::Deleting => 1,
            GraphLifecycle::Quarantined => 2,
        });
        if cluster {
            match &graph.ownership {
                None => out.0.push(0),
                Some(stamp) => {
                    out.0.push(1);
                    out.text(&stamp.node);
                    out.u64(stamp.epoch);
                }
            }
        }
    }
    out.u32(catalog.creations().len());
    for entry in catalog.creations() {
        out.opt_text(entry.tenant_id.as_deref());
        out.text(&entry.key);
        out.bytes(&entry.request_digest);
        out.text(&entry.graph_id);
        out.u64(entry.created_at_ms);
    }
    if cluster {
        out.u64(catalog.etcd_cluster_id().unwrap_or(0));
    }
    let total = (out.0.len() + TRAILER_LEN) as u64;
    out.u64(total);
    let crc = crc32c(&out.0);
    out.0.extend_from_slice(&crc.to_le_bytes());
    out.0
}

/// Decodes a catalog file. `max_graphs` bounds the declared graph count
/// before anything is allocated for it.
///
/// ```
/// use knotrel_storage::catalog::{Catalog, CatalogGraph, decode_catalog, encode_catalog};
/// let mut catalog = Catalog::new();
/// catalog.create_graph(
///     CatalogGraph {
///         graph_id: "default".into(),
///         engine: "compact-bfs".into(),
///         authority: "knotrel".into(),
///         persistence: "wal".into(),
///         residency: "resident".into(),
///         ..CatalogGraph::default()
///     },
///     None,
///     0,
/// )?;
/// let bytes = encode_catalog(&catalog);
/// assert_eq!(decode_catalog(&bytes, 100)?, catalog);
/// # Ok::<(), knotrel_storage::catalog::CatalogError>(())
/// ```
///
/// # Errors
///
/// - [`CatalogError::Corrupt`] for invalid bytes, a broken invariant
///   included;
/// - [`CatalogError::UnsupportedVersion`] for an unknown format version;
/// - [`CatalogError::LimitExceeded`] if the graph count exceeds `max_graphs`.
pub fn decode_catalog(bytes: &[u8], max_graphs: u64) -> Result<Catalog, CatalogError> {
    decode_catalog_accepting(
        bytes,
        max_graphs,
        crate::formats::Format::Catalog.readable(),
    )
    .map(|(catalog, _)| catalog)
}

/// [`decode_catalog`] accepting the format versions `readable` instead of
/// the versions this build reads, and returning the version found with the
/// catalog. Used by the format upgrade ([`crate::upgrade`]), whose tests
/// read a test-only newer version.
pub(crate) fn decode_catalog_accepting(
    bytes: &[u8],
    max_graphs: u64,
    readable: &[u16],
) -> Result<(Catalog, u16), CatalogError> {
    let corrupt = CatalogError::Corrupt;
    if bytes.len() < HEADER_LEN {
        return Err(corrupt(CorruptKind::Truncated));
    }
    if bytes[..8] != MAGIC {
        return Err(corrupt(CorruptKind::BadMagic));
    }
    let stored = u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);
    if crc32c(&bytes[..12]) != stored {
        return Err(corrupt(CorruptKind::HeaderChecksum));
    }
    let version = u16::from_le_bytes([bytes[8], bytes[9]]);
    if !readable.contains(&version) {
        return Err(CatalogError::UnsupportedVersion { found: version });
    }
    if u16::from_le_bytes([bytes[10], bytes[11]]) != 0 {
        return Err(corrupt(CorruptKind::UnknownFlags));
    }
    if bytes.len() < HEADER_LEN + 8 + TRAILER_LEN {
        return Err(corrupt(CorruptKind::Truncated));
    }
    let (body, trailer) = bytes.split_at(bytes.len() - TRAILER_LEN);
    let mut declared = [0u8; 8];
    declared.copy_from_slice(&trailer[..8]);
    if u64::from_le_bytes(declared) != bytes.len() as u64 {
        return Err(corrupt(CorruptKind::LengthMismatch));
    }
    let stored = u32::from_le_bytes([trailer[8], trailer[9], trailer[10], trailer[11]]);
    if crc32c(&bytes[..bytes.len() - 4]) != stored {
        return Err(corrupt(CorruptKind::Checksum));
    }

    let mut input = Reader {
        bytes: &body[HEADER_LEN..],
    };
    let graph_count = input.u32()?;
    if u64::from(graph_count) > max_graphs {
        return Err(CatalogError::LimitExceeded {
            limit: max_graphs,
            found: u64::from(graph_count),
        });
    }
    if graph_count as usize > input.bytes.len() / MIN_GRAPH_LEN {
        return Err(corrupt(CorruptKind::LengthMismatch));
    }
    let cluster = version >= CLUSTER_CATALOG_FORMAT_VERSION;
    let mut graphs = Vec::with_capacity(graph_count as usize);
    for _ in 0..graph_count {
        let graph = input.graph(cluster)?;
        if graphs
            .last()
            .is_some_and(|last: &CatalogGraph| graph.graph_id <= last.graph_id)
        {
            return Err(corrupt(CorruptKind::OutOfOrder));
        }
        graphs.push(graph);
    }
    let entry_count = input.u32()?;
    if entry_count as usize > input.bytes.len() / MIN_ENTRY_LEN {
        return Err(corrupt(CorruptKind::LengthMismatch));
    }
    let mut entries = Vec::with_capacity(entry_count as usize);
    for _ in 0..entry_count {
        entries.push(CreationEntry {
            tenant_id: input.opt_text(MAX_TEXT_BYTES)?,
            key: input.text(MAX_CREATION_KEY_BYTES)?,
            request_digest: input.bytes(MAX_REQUEST_DIGEST_BYTES)?.to_vec(),
            graph_id: input.text(MAX_TEXT_BYTES)?,
            created_at_ms: input.u64()?,
        });
    }
    let etcd_cluster = if cluster { input.u64()? } else { 0 };
    if !input.bytes.is_empty() {
        return Err(corrupt(CorruptKind::LengthMismatch));
    }
    let mut catalog =
        Catalog::from_parts(graphs, entries).map_err(|_| corrupt(CorruptKind::InvalidValue))?;
    if etcd_cluster != 0 {
        catalog.set_etcd_cluster_id(etcd_cluster)?;
    }
    Ok((catalog, version))
}

/// Encodes into a byte vector.
struct Writer(Vec<u8>);

impl Writer {
    fn u32(&mut self, value: usize) {
        // Counts are bounded far below u32::MAX by the catalog limits and the
        // file bound.
        self.0.extend_from_slice(&(value as u32).to_le_bytes());
    }

    fn u64(&mut self, value: u64) {
        self.0.extend_from_slice(&value.to_le_bytes());
    }

    fn bytes(&mut self, bytes: &[u8]) {
        // Every field is bounded by at most 256 bytes (validated entries).
        self.0
            .extend_from_slice(&(bytes.len() as u16).to_le_bytes());
        self.0.extend_from_slice(bytes);
    }

    fn text(&mut self, text: &str) {
        self.bytes(text.as_bytes());
    }

    fn opt_text(&mut self, text: Option<&str>) {
        match text {
            None => self.0.push(0),
            Some(text) => {
                self.0.push(1);
                self.text(text);
            }
        }
    }
}

/// A bounded cursor over the catalog body.
struct Reader<'a> {
    bytes: &'a [u8],
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], CatalogError> {
        if n > self.bytes.len() {
            return Err(CatalogError::Corrupt(CorruptKind::Truncated));
        }
        let (head, tail) = self.bytes.split_at(n);
        self.bytes = tail;
        Ok(head)
    }

    fn u8(&mut self) -> Result<u8, CatalogError> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, CatalogError> {
        let b = self.take(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }

    fn u32(&mut self) -> Result<u32, CatalogError> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn u64(&mut self) -> Result<u64, CatalogError> {
        let mut array = [0u8; 8];
        array.copy_from_slice(self.take(8)?);
        Ok(u64::from_le_bytes(array))
    }

    fn bytes(&mut self, bound: usize) -> Result<&'a [u8], CatalogError> {
        let len = usize::from(self.u16()?);
        if len > bound {
            return Err(CatalogError::Corrupt(CorruptKind::FieldTooLong));
        }
        self.take(len)
    }

    fn text(&mut self, bound: usize) -> Result<String, CatalogError> {
        std::str::from_utf8(self.bytes(bound)?)
            .map(str::to_owned)
            .map_err(|_| CatalogError::Corrupt(CorruptKind::InvalidText))
    }

    fn opt_text(&mut self, bound: usize) -> Result<Option<String>, CatalogError> {
        match self.u8()? {
            0 => Ok(None),
            1 => self.text(bound).map(Some),
            _ => Err(CatalogError::Corrupt(CorruptKind::InvalidValue)),
        }
    }

    /// One graph; `cluster` for the body of version 2.
    fn graph(&mut self, cluster: bool) -> Result<CatalogGraph, CatalogError> {
        let graph_id = self.text(MAX_TEXT_BYTES)?;
        let tenant_id = self.opt_text(MAX_TEXT_BYTES)?;
        let created_at_ms = self.u64()?;
        let revision = self.u64()?;
        let engine = self.text(MAX_TOKEN_BYTES)?;
        let authority = self.text(MAX_TOKEN_BYTES)?;
        let persistence = self.text(MAX_TOKEN_BYTES)?;
        let residency = self.text(MAX_TOKEN_BYTES)?;
        let name = self.opt_text(MAX_TEXT_BYTES)?;
        let description = self.opt_text(MAX_TEXT_BYTES)?;
        let environment = self.opt_text(MAX_TEXT_BYTES)?;
        let entries = usize::from(self.u16()?);
        if entries > MAX_METADATA_ENTRIES {
            return Err(CatalogError::Corrupt(CorruptKind::FieldTooLong));
        }
        let mut metadata = BTreeMap::new();
        let mut previous: Option<String> = None;
        for _ in 0..entries {
            let key = self.text(MAX_METADATA_KEY_BYTES)?;
            if previous.as_ref().is_some_and(|last| key <= *last) {
                return Err(CatalogError::Corrupt(CorruptKind::OutOfOrder));
            }
            let value = self.text(MAX_TEXT_BYTES)?;
            previous = Some(key.clone());
            metadata.insert(key, value);
        }
        let lifecycle = match self.u8()? {
            0 => GraphLifecycle::Active,
            1 => GraphLifecycle::Deleting,
            2 if cluster => GraphLifecycle::Quarantined,
            _ => return Err(CatalogError::Corrupt(CorruptKind::InvalidValue)),
        };
        let ownership = if cluster {
            match self.u8()? {
                0 => None,
                1 => Some(OwnershipStamp {
                    node: self.text(MAX_TEXT_BYTES)?,
                    epoch: self.u64()?,
                }),
                _ => return Err(CatalogError::Corrupt(CorruptKind::InvalidValue)),
            }
        } else {
            None
        };
        Ok(CatalogGraph {
            graph_id,
            tenant_id,
            created_at_ms,
            revision,
            engine,
            authority,
            persistence,
            residency,
            name,
            description,
            environment,
            metadata,
            lifecycle,
            ownership,
        })
    }
}

/// Options of a [`LocalCatalogStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalCatalogOptions {
    /// Maximum number of graphs, checked on publication and on load; default
    /// [`DEFAULT_MAX_CATALOG_GRAPHS`]. The runtime sets it from
    /// `KNOTREL_MAX_GRAPHS`.
    pub max_graphs: u64,
}

impl Default for LocalCatalogOptions {
    fn default() -> Self {
        Self {
            max_graphs: DEFAULT_MAX_CATALOG_GRAPHS,
        }
    }
}

/// A [`CatalogStore`] in the data directory.
///
/// Layout: `catalog-<sequence>.knrc` (sequence zero-padded to 20 digits),
/// `<name>.tmp` while a publication writes, and `store.lock`, the data
/// directory's lock (integration specification, section 1).
///
/// - **Lock.** [`open`](Self::open) takes the exclusive advisory lock on
///   `store.lock` and holds it until the store is dropped, so holding the
///   catalog store means owning the data directory. Same rules as
///   [`LocalStore`](crate::LocalStore).
/// - **Publication.** Each publication writes a new file under the next
///   sequence number: temporary file, sync, rename, directory sync. Only then
///   are older catalog files removed. A failure leaves the previous catalog
///   as the newest file (a renamed file whose directory sync failed is
///   withdrawn, best effort).
/// - **Load.** [`load`](CatalogStore::load) reads the newest catalog file. If
///   it is invalid, loading fails: an older catalog is never used instead,
///   because it could bring back a graph whose deletion was published.
///   Leftover temporary files are removed at [`open`](Self::open).
/// - **Version.** A publication writes the newer of the version the catalog
///   needs ([`Catalog::required_version`]) and the version this store last
///   loaded or published, so a data directory upgraded to version 2
///   (cluster mode) never goes back to version 1, and a 1.4 directory
///   without cluster data stays in version 1.
#[derive(Debug)]
pub struct LocalCatalogStore {
    dir: PathBuf,
    options: LocalCatalogOptions,
    fs: Box<dyn Fs>,
    /// Holds the advisory lock while the store is alive.
    _lock: File,
    /// Next sequence number; the mutex also serializes all operations.
    next: Mutex<u64>,
    /// The newest format version loaded or published by this store.
    version: AtomicU16,
}

/// The file that marks a data directory whose inventory was taken for a
/// rebuild of the cluster's catalog (ADR 0053 decision 2).
const REBUILD_MARK: &str = "catalog-rebuild.mark";

/// The file name of catalog `sequence`.
fn catalog_name(sequence: u64) -> String {
    format!("{CATALOG_PREFIX}{sequence:0SEQUENCE_DIGITS$}{CATALOG_SUFFIX}")
}

/// The sequence number of a catalog file name, or `None`.
fn parse_catalog_name(name: &str) -> Option<u64> {
    let digits = name
        .strip_prefix(CATALOG_PREFIX)?
        .strip_suffix(CATALOG_SUFFIX)?;
    if digits.len() != SEQUENCE_DIGITS || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// Whether `name` is a temporary catalog file.
fn is_temp_name(name: &str) -> bool {
    name.strip_suffix(TEMP_SUFFIX)
        .and_then(parse_catalog_name)
        .is_some()
}

impl LocalCatalogStore {
    /// Opens (creating it if needed) the data directory `dir`, takes its
    /// lock and removes leftover temporary catalog files. The catalog itself
    /// is read by [`load`](CatalogStore::load).
    ///
    /// ```
    /// use knotrel_storage::catalog::{CatalogStore, LocalCatalogOptions, LocalCatalogStore};
    /// # let dir = std::env::temp_dir().join(format!("knotrel-catalog-doc-{}", std::process::id()));
    /// let store = LocalCatalogStore::open(&dir, LocalCatalogOptions::default())?;
    /// let mut catalog = store.load()?;
    /// assert!(catalog.is_empty());
    /// catalog.expire_creations(0);
    /// store.publish(&catalog)?;
    /// # drop(store);
    /// # std::fs::remove_dir_all(&dir).ok();
    /// # Ok::<(), knotrel_storage::catalog::CatalogError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`CatalogError::Locked`] if another owner holds the lock;
    /// [`CatalogError::UpgradeUnfinished`] if an interrupted storage format
    /// upgrade must be finished first ([`crate::upgrade::prepare_data_dir`]);
    /// [`CatalogError::Io`] if the directory cannot be created, listed or
    /// locked, or a temporary file cannot be removed.
    pub fn open(dir: impl AsRef<Path>, options: LocalCatalogOptions) -> Result<Self, CatalogError> {
        Self::open_with(dir.as_ref(), options, Box::new(RealFs))
    }

    /// [`open`](Self::open) with an injected file system.
    pub(crate) fn open_with(
        dir: &Path,
        options: LocalCatalogOptions,
        fs: Box<dyn Fs>,
    ) -> Result<Self, CatalogError> {
        let store = Self::open_for_upgrade(dir, options, fs)?;
        let names = store.fs.list(dir).map_err(|e| io_error(IoOp::List, &e))?;
        if names.iter().any(|name| name == crate::upgrade::MARKER_FILE) {
            return Err(CatalogError::UpgradeUnfinished);
        }
        Ok(store)
    }

    /// [`open_with`](Self::open_with) that accepts a directory with an
    /// unfinished format upgrade, for the upgrade itself.
    pub(crate) fn open_for_upgrade(
        dir: &Path,
        options: LocalCatalogOptions,
        fs: Box<dyn Fs>,
    ) -> Result<Self, CatalogError> {
        fs::create_dir_all(dir).map_err(|e| io_error(IoOp::CreateDir, &e))?;
        let store = Self::open_locked(dir, options, fs)?;
        if store.is_marked_for_rebuild()? {
            return Err(CatalogError::AwaitingRepin);
        }
        Ok(store)
    }

    /// Opens the existing data directory `dir` of a stopped cluster node for
    /// a rebuild of the cluster's catalog
    /// ([ADR 0053](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0053-rebuilding-the-catalog-and-releasing-copies.md)):
    /// as [`open`](Self::open), and accepts a directory marked by
    /// [`mark_for_rebuild`](Self::mark_for_rebuild), which every other open
    /// refuses. New in 1.9.0, Experimental.
    ///
    /// # Errors
    ///
    /// As [`open`](Self::open); [`CatalogError::Io`] too if `dir` does not
    /// exist.
    pub fn open_for_rebuild(
        dir: impl AsRef<Path>,
        options: LocalCatalogOptions,
    ) -> Result<Self, CatalogError> {
        Self::open_for_rebuild_with(dir.as_ref(), options, Box::new(RealFs))
    }

    /// [`open_for_rebuild`](Self::open_for_rebuild) with an injected file
    /// system.
    pub(crate) fn open_for_rebuild_with(
        dir: &Path,
        options: LocalCatalogOptions,
        fs: Box<dyn Fs>,
    ) -> Result<Self, CatalogError> {
        fs::read_dir(dir).map_err(|e| io_error(IoOp::List, &e))?;
        let store = Self::open_locked(dir, options, fs)?;
        if store.holds(crate::upgrade::MARKER_FILE)? {
            return Err(CatalogError::UpgradeUnfinished);
        }
        Ok(store)
    }

    /// Whether the directory holds the file `name`.
    fn holds(&self, name: &str) -> Result<bool, CatalogError> {
        let names = self
            .fs
            .list(&self.dir)
            .map_err(|e| io_error(IoOp::List, &e))?;
        Ok(names.iter().any(|found| found == name))
    }

    /// Whether the directory waits for a rebuild of the cluster's catalog
    /// ([`mark_for_rebuild`](Self::mark_for_rebuild)).
    ///
    /// # Errors
    ///
    /// [`CatalogError::Io`] if the directory cannot be listed.
    pub fn is_marked_for_rebuild(&self) -> Result<bool, CatalogError> {
        self.holds(REBUILD_MARK)
    }

    /// Marks the directory durably: from then on only
    /// [`open_for_rebuild`](Self::open_for_rebuild) opens it, so a server
    /// cannot change what the inventory described. Marking it again changes
    /// nothing.
    ///
    /// # Errors
    ///
    /// [`CatalogError::Io`] if the mark cannot be written.
    pub fn mark_for_rebuild(&self) -> Result<(), CatalogError> {
        if self.is_marked_for_rebuild()? {
            // An earlier run may have stopped before the directory's sync.
            return self
                .fs
                .sync_dir(&self.dir)
                .map_err(|e| io_error(IoOp::SyncDir, &e));
        }
        let temp = self.dir.join(format!("{REBUILD_MARK}{TEMP_SUFFIX}"));
        remove_if_present(self.fs.as_ref(), &temp).map_err(|e| io_error(IoOp::Remove, &e))?;
        let target = self.dir.join(REBUILD_MARK);
        publish_atomically(self.fs.as_ref(), &self.dir, &temp, &target, b"1\n")
            .map_err(|(op, e)| io_error(op, &e))
    }

    /// Removes the mark of [`mark_for_rebuild`](Self::mark_for_rebuild)
    /// durably, if there is one.
    ///
    /// # Errors
    ///
    /// [`CatalogError::Io`] if it cannot be removed: the directory may
    /// still be marked.
    pub fn clear_rebuild_mark(&self) -> Result<(), CatalogError> {
        remove_if_present(self.fs.as_ref(), &self.dir.join(REBUILD_MARK))
            .map_err(|e| io_error(IoOp::Remove, &e))?;
        self.fs
            .sync_dir(&self.dir)
            .map_err(|e| io_error(IoOp::SyncDir, &e))
    }

    /// Takes the lock of the existing directory `dir` and removes leftover
    /// temporary catalog files, whatever marks the directory holds.
    fn open_locked(
        dir: &Path,
        options: LocalCatalogOptions,
        fs: Box<dyn Fs>,
    ) -> Result<Self, CatalogError> {
        let lock = match try_lock(&dir.join(LOCK_FILE)) {
            Ok(Some(file)) => file,
            Ok(None) => return Err(CatalogError::Locked),
            Err(e) => return Err(io_error(IoOp::Lock, &e)),
        };
        let names = fs.list(dir).map_err(|e| io_error(IoOp::List, &e))?;
        let mut next = 1u64;
        for name in &names {
            if is_temp_name(name) {
                remove_if_present(fs.as_ref(), &dir.join(name))
                    .map_err(|e| io_error(IoOp::Remove, &e))?;
            } else if let Some(sequence) = parse_catalog_name(name) {
                next = next.max(sequence.saturating_add(1));
            }
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            options,
            fs,
            _lock: lock,
            next: Mutex::new(next),
            version: AtomicU16::new(CATALOG_FORMAT_VERSION),
        })
    }

    /// The data directory.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The store options.
    #[must_use]
    pub fn options(&self) -> &LocalCatalogOptions {
        &self.options
    }

    /// Catalog sequence numbers present, ascending.
    fn sequences(&self) -> Result<Vec<u64>, CatalogError> {
        let names = self
            .fs
            .list(&self.dir)
            .map_err(|e| io_error(IoOp::List, &e))?;
        let mut sequences: Vec<u64> = names.iter().filter_map(|n| parse_catalog_name(n)).collect();
        sequences.sort_unstable();
        Ok(sequences)
    }

    fn lock(&self) -> MutexGuard<'_, u64> {
        // The guarded value is a counter that is always valid.
        self.next.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn io_error(op: IoOp, error: &io::Error) -> CatalogError {
    CatalogError::Io {
        op,
        kind: error.kind(),
    }
}

impl LocalCatalogStore {
    /// Reads the newest catalog file, accepting the format versions
    /// `readable`, and returns it with its version; `None` if there is no
    /// catalog file yet.
    pub(crate) fn load_versioned(
        &self,
        readable: &[u16],
    ) -> Result<Option<(Catalog, u16)>, CatalogError> {
        let _guard = self.lock();
        let Some(&newest) = self.sequences()?.last() else {
            return Ok(None);
        };
        let (reader, len) = self
            .fs
            .open(&self.dir.join(catalog_name(newest)))
            .map_err(|e| io_error(IoOp::Open, &e))?;
        if len > MAX_CATALOG_BYTES {
            return Err(CatalogError::Corrupt(CorruptKind::FieldTooLong));
        }
        let mut bytes = Vec::with_capacity(len as usize);
        reader
            .take(len)
            .read_to_end(&mut bytes)
            .map_err(|e| io_error(IoOp::Read, &e))?;
        // A file that shrank since it was opened fails the length check.
        let (catalog, version) =
            decode_catalog_accepting(&bytes, self.options.max_graphs, readable)?;
        self.version.fetch_max(version, Ordering::AcqRel);
        Ok(Some((catalog, version)))
    }

    /// The newest format version this store loaded or published, at least
    /// [`CATALOG_FORMAT_VERSION`]: the floor of its next publication.
    #[must_use]
    pub fn format_version(&self) -> u16 {
        self.version.load(Ordering::Acquire)
    }

    /// Publishes `catalog` in format `version`; see
    /// [`publish`](CatalogStore::publish).
    /// The catalog is written in at least the version it needs
    /// ([`Catalog::required_version`]).
    pub(crate) fn publish_as(&self, catalog: &Catalog, version: u16) -> Result<(), CatalogError> {
        let version = version.max(catalog.required_version());
        if catalog.len() as u64 > self.options.max_graphs {
            return Err(CatalogError::LimitExceeded {
                limit: self.options.max_graphs,
                found: catalog.len() as u64,
            });
        }
        let bytes = encode_catalog_as(catalog, version);
        if bytes.len() as u64 > MAX_CATALOG_BYTES {
            return Err(CatalogError::Invalid(TOO_LARGE.into()));
        }
        let mut next = self.lock();
        let sequence = *next;
        // Never reuse a number, even after a failed attempt.
        *next = sequence.saturating_add(1);
        let name = catalog_name(sequence);
        let target = self.dir.join(&name);
        let temp = self.dir.join(format!("{name}{TEMP_SUFFIX}"));
        publish_atomically(self.fs.as_ref(), &self.dir, &temp, &target, &bytes)
            .map_err(|(op, e)| io_error(op, &e))?;
        self.version.fetch_max(version, Ordering::AcqRel);
        // The new catalog is durable: older ones are no longer needed. Best
        // effort; a leftover older file is never read while a newer exists,
        // and is removed by a later publication.
        if let Ok(sequences) = self.sequences() {
            let mut removed = false;
            for older in sequences.into_iter().filter(|&s| s < sequence) {
                removed |= remove_if_present(self.fs.as_ref(), &self.dir.join(catalog_name(older)))
                    .unwrap_or(false);
            }
            if removed {
                let _ = self.fs.sync_dir(&self.dir);
            }
        }
        Ok(())
    }

    /// Removes every catalog file but the newest and syncs the directory if
    /// one was removed. Unlike the clean-up after a publication, a failure is
    /// reported: a format upgrade finishes only once no older file is left.
    pub(crate) fn remove_older_catalogs(&self) -> Result<(), CatalogError> {
        let _guard = self.lock();
        let sequences = self.sequences()?;
        let Some((_, older)) = sequences.split_last() else {
            return Ok(());
        };
        let mut removed = false;
        for &sequence in older {
            removed |= remove_if_present(self.fs.as_ref(), &self.dir.join(catalog_name(sequence)))
                .map_err(|e| io_error(IoOp::Remove, &e))?;
        }
        if removed {
            self.fs
                .sync_dir(&self.dir)
                .map_err(|e| io_error(IoOp::SyncDir, &e))?;
        }
        Ok(())
    }

    /// The file system, for the format upgrade's marker.
    pub(crate) fn fs(&self) -> &dyn Fs {
        self.fs.as_ref()
    }
}

impl CatalogStore for LocalCatalogStore {
    fn load(&self) -> Result<Catalog, CatalogError> {
        Ok(self
            .load_versioned(crate::formats::Format::Catalog.readable())?
            .map_or_else(Catalog::new, |(catalog, _)| catalog))
    }

    fn publish(&self, catalog: &Catalog) -> Result<(), CatalogError> {
        self.publish_as(catalog, self.format_version())
    }
}

#[cfg(test)]
mod tests;
