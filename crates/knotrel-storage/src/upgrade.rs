//! The opt-in storage format upgrade of a data directory ([ADR 0021],
//! decision 7; new in 1.5.0, Experimental).
//!
//! A release reads the format versions written by the releases in its
//! supported window ([`crate::formats`]) and never writes a newer version
//! into an existing data directory unless the operator opts in.
//! [`prepare_data_dir`] runs at startup, before the catalog is opened, and
//! compares the versions found with the versions this release requires:
//!
//! - **Nothing to upgrade.** Every file already has the required version (a
//!   1.4 data directory, today): nothing is written.
//! - **Upgrade needed, no opt-in.** Startup is refused with
//!   [`UpgradeError::Required`], which names the format, the version found
//!   and the version required. Nothing is written.
//! - **Upgrade needed, opt-in.** The older files are rewritten in the newest
//!   version. Afterwards an older release can no longer open the directory:
//!   the way back is a backup taken before the upgrade ([ADR 0021],
//!   decision 7).
//!
//! Outside cluster mode this release requires the versions 1.4 wrote, so
//! [`prepare_data_dir`] finds nothing to upgrade in a 1.4 directory. In
//! cluster mode ([`UpgradeOptions::cluster`]) it requires catalog version 2
//! ([`crate::catalog::CLUSTER_CATALOG_FORMAT_VERSION`]), which records the
//! ownership stamps of ADR 0026: a version 1 catalog is upgraded with the
//! opt-in, and a new data directory starts with an empty version 2 catalog.
//!
//! # Crash safety
//!
//! An upgrade is a sequence of publications, each durable before the next
//! starts (temporary file, sync, rename, directory sync):
//!
//! 1. the upgrade marker `format-upgrade.knru` records the target version of
//!    every format being upgraded;
//! 2. each older file is rewritten in its target version; the catalog
//!    first, published as a new catalog file, after which the older catalog
//!    files are removed;
//! 3. the marker is removed.
//!
//! A crash before the marker is published leaves the directory unchanged. A
//! crash after it leaves the marker in place: every file then holds either
//! its old or its new version, both of which this release reads, and the
//! marker says which upgrade is unfinished. The catalog store refuses such a
//! directory ([`CatalogError::UpgradeUnfinished`]), so it is never opened
//! half upgraded, and the next [`prepare_data_dir`] of the same release
//! finishes the upgrade, without the opt-in, since the operator already gave
//! it. A marker naming versions this release does not write is refused
//! ([`UpgradeError::UnknownTarget`]).
//!
//! # Upgrade marker format, version 1
//!
//! | Part | Content |
//! | --- | --- |
//! | Header (16 bytes) | magic `KNRLUPGR`, format version `u16`, flags `u16` (none defined), CRC-32C `u32` of these 12 bytes |
//! | Targets | count `u16` (at least 1), then per format in strictly ascending code: format code `u8` (1 snapshot, 2 checkpoint, 3 log segment, 4 catalog, 5 backup manifest, 6 upgrade marker, 7 migration mark), target version `u16` |
//! | Trailer (12 bytes) | total file length `u64`, CRC-32C `u32` of every preceding byte |
//!
//! Integers are little-endian.
//!
//! # Example
//!
//! ```
//! use knotrel_storage::upgrade::{UpgradeOptions, prepare_data_dir};
//!
//! # let dir = std::env::temp_dir().join(format!("knotrel-upgrade-doc-{}", std::process::id()));
//! // A new or current data directory needs no upgrade, with or without the opt-in.
//! let report = prepare_data_dir(&dir, UpgradeOptions::default())?;
//! assert!(report.upgraded.is_empty());
//! assert!(!report.resumed);
//! # std::fs::remove_dir_all(&dir).ok();
//! # Ok::<(), knotrel_storage::upgrade::UpgradeError>(())
//! ```
//!
//! [ADR 0021]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0021-backup-restore-and-format-upgrade.md

use std::fmt;
use std::io::{self, Read};
use std::path::Path;

use crate::catalog::{
    CATALOG_FORMAT_VERSION, CLUSTER_CATALOG_FORMAT_VERSION, Catalog, CatalogError,
    DEFAULT_MAX_CATALOG_GRAPHS, LocalCatalogOptions, LocalCatalogStore,
};
use crate::crc::crc32c;
use crate::error::{CorruptKind, IoOp};
use crate::formats::Format;
use crate::fsio::{Fs, RealFs, publish_atomically, remove_if_present};

/// The format version of the upgrade marker this build writes and reads.
pub const MARKER_FORMAT_VERSION: u16 = 1;

/// Name of the upgrade marker in the data directory.
pub(crate) const MARKER_FILE: &str = "format-upgrade.knru";
/// Name of the marker while it is written.
const MARKER_TEMP: &str = "format-upgrade.knru.tmp";
/// Magic bytes at the start of the marker.
const MAGIC: [u8; 8] = *b"KNRLUPGR";
/// Length of the fixed header.
const HEADER_LEN: usize = 16;
/// Length of the trailer.
const TRAILER_LEN: usize = 12;
/// Length of one target entry.
const ENTRY_LEN: usize = 3;
/// Bound on the marker's size, checked before it is read.
const MAX_MARKER_BYTES: u64 = (HEADER_LEN + 2 + ENTRY_LEN * Format::ALL.len() + TRAILER_LEN) as u64;

/// Options of [`prepare_data_dir`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpgradeOptions {
    /// The operator's opt-in: rewrite the older format versions found into
    /// the versions this release requires. Default `false`, which refuses a
    /// directory that needs an upgrade. `knotrel-server` sets it from
    /// `KNOTREL_STORAGE_FORMAT_UPGRADE`.
    pub allow_upgrade: bool,
    /// Bound on the number of graphs in the catalog, as
    /// [`LocalCatalogOptions::max_graphs`]; default
    /// [`DEFAULT_MAX_CATALOG_GRAPHS`].
    pub max_graphs: u64,
    /// The data directory belongs to a cluster node: its catalog must be in
    /// version [`CLUSTER_CATALOG_FORMAT_VERSION`] (ADR 0026). Default
    /// `false`, which requires the versions 1.4 wrote. `knotrel-server`
    /// sets it in cluster mode.
    pub cluster: bool,
}

impl Default for UpgradeOptions {
    fn default() -> Self {
        Self {
            allow_upgrade: false,
            max_graphs: DEFAULT_MAX_CATALOG_GRAPHS,
            cluster: false,
        }
    }
}

/// One format rewritten by an upgrade.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FormatChange {
    /// The format.
    pub format: Format,
    /// The version found before the upgrade.
    pub from: u16,
    /// The version written.
    pub to: u16,
}

/// What [`prepare_data_dir`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UpgradeReport {
    /// The formats rewritten by this call; empty when nothing needed an
    /// upgrade.
    pub upgraded: Vec<FormatChange>,
    /// Whether this call finished an upgrade interrupted earlier.
    pub resumed: bool,
}

/// Error of [`prepare_data_dir`]. In every case the server must refuse to
/// start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpgradeError {
    /// The directory holds an older format version that this release reads
    /// but no longer writes, and the operator did not opt in to the upgrade.
    /// Nothing was written.
    Required {
        /// The format.
        format: Format,
        /// The version found.
        found: u16,
        /// The version this release requires.
        required: u16,
    },
    /// An unfinished upgrade recorded by another release targets a version
    /// this release does not write; that release must finish it.
    UnknownTarget {
        /// The format.
        format: Format,
        /// The target version recorded in the marker.
        target: u16,
    },
    /// The upgrade marker is invalid.
    CorruptMarker(CorruptKind),
    /// The upgrade marker has a format version this build cannot read.
    UnsupportedMarker {
        /// The version found.
        found: u16,
    },
    /// Opening, reading or publishing the catalog failed (the directory is
    /// locked by another owner, the catalog is corrupt or of an unknown
    /// version, or a file-system operation failed).
    Catalog(CatalogError),
    /// A file-system operation on the marker failed.
    Io {
        /// The operation.
        op: IoOp,
        /// The I/O error kind.
        kind: io::ErrorKind,
    },
}

impl fmt::Display for UpgradeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Required {
                format,
                found,
                required,
            } => write!(
                f,
                "the data directory holds {format} format version {found} and this release \
                 requires version {required}; upgrading it needs the operator's opt-in, and \
                 the previous release cannot open the directory afterwards"
            ),
            Self::UnknownTarget { format, target } => write!(
                f,
                "an unfinished storage format upgrade targets {format} format version {target}, \
                 which this release does not write (it writes {}); finish it with the \
                 release that started it",
                format.describe_readable()
            ),
            Self::CorruptMarker(kind) => write!(f, "corrupt format upgrade marker: {kind}"),
            Self::UnsupportedMarker { found } => write!(
                f,
                "unsupported format upgrade marker version {found}; this release reads \
                 version {MARKER_FORMAT_VERSION}"
            ),
            Self::Catalog(error) => error.fmt(f),
            Self::Io { op, kind } => write!(f, "format upgrade marker {op} failed: {kind}"),
        }
    }
}

impl std::error::Error for UpgradeError {}

impl From<CatalogError> for UpgradeError {
    fn from(error: CatalogError) -> Self {
        Self::Catalog(error)
    }
}

/// The catalog versions an upgrade reads and writes: those of this release,
/// outside or in cluster mode, or a test-only set with a newer version.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CatalogVersions {
    /// The versions read, ascending.
    pub(crate) readable: &'static [u16],
    /// The version required and written: one of the readable versions.
    pub(crate) target: u16,
}

impl CatalogVersions {
    /// The versions of this release outside cluster mode.
    pub(crate) const RELEASE: Self = Self {
        readable: Format::Catalog.readable(),
        target: CATALOG_FORMAT_VERSION,
    };

    /// The versions of this release in cluster mode.
    pub(crate) const CLUSTER: Self = Self {
        readable: Format::Catalog.readable(),
        target: CLUSTER_CATALOG_FORMAT_VERSION,
    };
}

/// Checks the format versions of the data directory `dir` against the
/// versions this release requires, and upgrades them if the operator opted
/// in; finishes an interrupted upgrade first. Run it at startup, before the
/// catalog is opened: it takes the directory's lock (creating the directory
/// if needed) and releases it on return.
///
/// Writes nothing when no upgrade is needed or pending, except, in cluster
/// mode, the empty version 2 catalog of a directory that has no catalog yet.
/// Time and memory: one read of the catalog, plus one publication of it when
/// it is upgraded.
///
/// # Errors
///
/// - [`UpgradeError::Required`] if an upgrade is needed and
///   [`UpgradeOptions::allow_upgrade`] is `false`;
/// - [`UpgradeError::UnknownTarget`], [`UpgradeError::CorruptMarker`] or
///   [`UpgradeError::UnsupportedMarker`] for an unfinished upgrade this
///   release cannot finish;
/// - [`UpgradeError::Catalog`] if the directory is locked or the catalog
///   cannot be read or published;
/// - [`UpgradeError::Io`] if the marker cannot be read, published or
///   removed.
///
/// After an error during an upgrade, the directory is either unchanged or
/// holds the marker, and the next call finishes the upgrade.
pub fn prepare_data_dir(
    dir: impl AsRef<Path>,
    options: UpgradeOptions,
) -> Result<UpgradeReport, UpgradeError> {
    let versions = if options.cluster {
        CatalogVersions::CLUSTER
    } else {
        CatalogVersions::RELEASE
    };
    prepare_with(dir.as_ref(), options, versions, Box::new(RealFs))
}

/// [`prepare_data_dir`] with injected catalog versions and file system.
pub(crate) fn prepare_with(
    dir: &Path,
    options: UpgradeOptions,
    versions: CatalogVersions,
    fs: Box<dyn Fs>,
) -> Result<UpgradeReport, UpgradeError> {
    debug_assert!(versions.readable.contains(&versions.target));
    let catalog_options = LocalCatalogOptions {
        max_graphs: options.max_graphs,
    };
    let store = LocalCatalogStore::open_for_upgrade(dir, catalog_options, fs)?;
    let fs = store.fs();
    remove_if_present(fs, &dir.join(MARKER_TEMP)).map_err(|e| io_error(IoOp::Remove, &e))?;
    let pending = read_marker(fs, dir)?;
    // An unfinished upgrade is finished to the version it recorded, which
    // this release writes (in cluster mode or not), or to a newer target.
    let mut target = versions.target;
    if let Some(targets) = &pending {
        for &(format, recorded) in targets {
            if format != Format::Catalog || !versions.readable.contains(&recorded) {
                return Err(UpgradeError::UnknownTarget {
                    format,
                    target: recorded,
                });
            }
            target = target.max(recorded);
        }
    }
    let newest = store.load_versioned(versions.readable)?;
    if newest.is_none() && pending.is_none() && target > CATALOG_FORMAT_VERSION {
        // A new data directory starts in the version it requires.
        store.publish_as(&Catalog::new(), target)?;
        return Ok(UpgradeReport::default());
    }
    let outdated = newest.as_ref().filter(|(_, found)| *found < target);
    let mut report = UpgradeReport {
        upgraded: Vec::new(),
        resumed: pending.is_some(),
    };
    if pending.is_none() {
        let Some((_, found)) = outdated else {
            return Ok(report);
        };
        if !options.allow_upgrade {
            return Err(UpgradeError::Required {
                format: Format::Catalog,
                found: *found,
                required: target,
            });
        }
        // Step 1: from here on the directory records the upgrade.
        write_marker(fs, dir, &[(Format::Catalog, target)])?;
    }
    // Step 2: rewrite the catalog, then remove the older catalog files.
    if let Some((catalog, found)) = outdated {
        store.publish_as(catalog, target)?;
        report.upgraded.push(FormatChange {
            format: Format::Catalog,
            from: *found,
            to: target,
        });
    }
    store.remove_older_catalogs()?;
    // Step 3: the upgrade is complete.
    fs.remove(&dir.join(MARKER_FILE))
        .map_err(|e| io_error(IoOp::Remove, &e))?;
    fs.sync_dir(dir).map_err(|e| io_error(IoOp::SyncDir, &e))?;
    Ok(report)
}

fn io_error(op: IoOp, error: &io::Error) -> UpgradeError {
    UpgradeError::Io {
        op,
        kind: error.kind(),
    }
}

/// The marker's code of `format`.
const fn code(format: Format) -> u8 {
    match format {
        Format::Snapshot => 1,
        Format::Checkpoint => 2,
        Format::LogSegment => 3,
        Format::Catalog => 4,
        Format::BackupManifest => 5,
        Format::UpgradeMarker => 6,
        Format::MigrationMark => 7,
        Format::ReplicaMark => 8,
    }
}

/// Encodes a marker with `targets`, in strictly ascending code order.
fn encode_marker(targets: &[(Format, u16)]) -> Vec<u8> {
    let mut out = Vec::with_capacity(MAX_MARKER_BYTES as usize);
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&MARKER_FORMAT_VERSION.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    let crc = crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    // At most one entry per format.
    out.extend_from_slice(&(targets.len() as u16).to_le_bytes());
    for &(format, target) in targets {
        out.push(code(format));
        out.extend_from_slice(&target.to_le_bytes());
    }
    let total = (out.len() + TRAILER_LEN) as u64;
    out.extend_from_slice(&total.to_le_bytes());
    let crc = crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

/// Decodes a marker into its targets.
fn decode_marker(bytes: &[u8]) -> Result<Vec<(Format, u16)>, UpgradeError> {
    let corrupt = UpgradeError::CorruptMarker;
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
    if version != MARKER_FORMAT_VERSION {
        return Err(UpgradeError::UnsupportedMarker { found: version });
    }
    if u16::from_le_bytes([bytes[10], bytes[11]]) != 0 {
        return Err(corrupt(CorruptKind::UnknownFlags));
    }
    if bytes.len() < HEADER_LEN + 2 + TRAILER_LEN {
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
    let body = &body[HEADER_LEN..];
    let count = usize::from(u16::from_le_bytes([body[0], body[1]]));
    let entries = &body[2..];
    if count == 0 || entries.len() != count * ENTRY_LEN {
        return Err(corrupt(CorruptKind::LengthMismatch));
    }
    let mut targets = Vec::with_capacity(count);
    let mut previous = 0u8;
    for entry in entries.as_chunks::<ENTRY_LEN>().0 {
        if entry[0] <= previous {
            return Err(corrupt(CorruptKind::OutOfOrder));
        }
        previous = entry[0];
        let format = Format::ALL
            .into_iter()
            .find(|&format| code(format) == entry[0])
            .ok_or(corrupt(CorruptKind::InvalidValue))?;
        targets.push((format, u16::from_le_bytes([entry[1], entry[2]])));
    }
    Ok(targets)
}

/// Reads the marker of `dir`, if present.
fn read_marker(fs: &dyn Fs, dir: &Path) -> Result<Option<Vec<(Format, u16)>>, UpgradeError> {
    let (reader, len) = match fs.open(&dir.join(MARKER_FILE)) {
        Ok(opened) => opened,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(io_error(IoOp::Open, &e)),
    };
    if len > MAX_MARKER_BYTES {
        return Err(UpgradeError::CorruptMarker(CorruptKind::LengthMismatch));
    }
    let mut bytes = Vec::with_capacity(len as usize);
    reader
        .take(len)
        .read_to_end(&mut bytes)
        .map_err(|e| io_error(IoOp::Read, &e))?;
    decode_marker(&bytes).map(Some)
}

/// Publishes the marker of `dir` atomically and durably.
fn write_marker(fs: &dyn Fs, dir: &Path, targets: &[(Format, u16)]) -> Result<(), UpgradeError> {
    publish_atomically(
        fs,
        dir,
        &dir.join(MARKER_TEMP),
        &dir.join(MARKER_FILE),
        &encode_marker(targets),
    )
    .map_err(|(op, e)| io_error(op, &e))
}

#[cfg(test)]
mod tests;
