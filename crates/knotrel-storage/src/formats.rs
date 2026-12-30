//! The storage format versions this build writes and reads ([ADR 0021],
//! decision 7).
//!
//! Every file starts with a magic number and a format version. A reader
//! accepts exactly the versions listed here, the versions written by the
//! releases in its supported window, and refuses the others with an error
//! that names the version found and the versions it reads. A reader never
//! rewrites a file to upgrade it: only the opt-in upgrade of
//! [`crate::upgrade`] does.
//!
//! | Format | Files | Written | Read |
//! | --- | --- | --- | --- |
//! | snapshot | `snapshot-<sequence>.knrs` of a snapshot store | 1 | 1 |
//! | checkpoint | `snapshot-<sequence>.knrs` of a durable graph | 2 | 2 |
//! | log segment | `wal/segment-<base>.knrw` | 1; 2 once records carry epochs (new in 1.9, no release writes it yet) | 1, 2 |
//! | catalog | `catalog-<sequence>.knrc` | 1; 2 in cluster mode (new in 1.5) | 1, 2 |
//! | backup manifest | `<backup_id>/MANIFEST` | 1 | 1 |
//! | migration mark | `MIGRATION` of a migration copy (new in 1.5) | 1 | 1 |
//! | replica mark | `REPLICA` of a replica copy (new in 1.9, no release writes it yet) | 1 | 1 |
//! | upgrade marker | `format-upgrade.knru`, only during an upgrade | 1 | 1 |
//!
//! No release writes a newer version of a format into an existing directory
//! without an explicit opt-in ([`crate::upgrade::prepare_data_dir`]). 1.4
//! wrote no newer version of any format 1.3 wrote. 1.5 writes the versions
//! 1.4 wrote, except in cluster mode, which records ownership stamps and
//! the etcd cluster ID in catalog version 2
//! ([`crate::catalog::CLUSTER_CATALOG_FORMAT_VERSION`]) after the
//! operator's opt-in upgrade. A 1.4 release cannot open a
//! directory whose catalog is in version 2.
//!
//! ```
//! use knotrel_storage::formats::Format;
//!
//! assert_eq!(Format::Checkpoint.written(), 2);
//! assert_eq!(Format::Catalog.written(), 1);
//! assert!(Format::Catalog.reads(2));
//! assert!(!Format::Catalog.reads(3));
//! assert_eq!(Format::Snapshot.describe_readable(), "version 1");
//! ```
//!
//! [ADR 0021]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0021-backup-restore-and-format-upgrade.md

use std::fmt;

use crate::backup::MANIFEST_FORMAT_VERSION;
use crate::catalog::{CATALOG_FORMAT_VERSION, CLUSTER_CATALOG_FORMAT_VERSION};
use crate::checkpoint::CHECKPOINT_FORMAT_VERSION;
use crate::format::FORMAT_VERSION;
use crate::transfer::{MIGRATION_MARK_FORMAT_VERSION, REPLICA_MARK_FORMAT_VERSION};
use crate::upgrade::MARKER_FORMAT_VERSION;
use crate::wal::{EPOCH_SEGMENT_FORMAT_VERSION, SEGMENT_FORMAT_VERSION};

/// A versioned storage format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Format {
    /// A plain snapshot of a snapshot store ([`crate::encode`]).
    Snapshot,
    /// A durable graph's checkpoint: a snapshot with a checkpoint section.
    Checkpoint,
    /// A segment of a durable graph's log.
    LogSegment,
    /// The catalog of a data directory.
    Catalog,
    /// The manifest of a backup set.
    BackupManifest,
    /// The mark of a migration copy ([`crate::transfer`]).
    MigrationMark,
    /// The mark of a replica copy ([`crate::transfer::ReplicaCopy`], new in
    /// 1.9.0).
    ReplicaMark,
    /// The marker of an unfinished format upgrade of a data directory
    /// (new in 1.5.0).
    UpgradeMarker,
}

impl Format {
    /// Every format, in the order of the table above.
    pub const ALL: [Self; 8] = [
        Self::Snapshot,
        Self::Checkpoint,
        Self::LogSegment,
        Self::Catalog,
        Self::BackupManifest,
        Self::MigrationMark,
        Self::ReplicaMark,
        Self::UpgradeMarker,
    ];

    /// The format's name in messages, such as `"log segment"`.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Snapshot => "snapshot",
            Self::Checkpoint => "checkpoint",
            Self::LogSegment => "log segment",
            Self::Catalog => "catalog",
            Self::BackupManifest => "backup manifest",
            Self::MigrationMark => "migration mark",
            Self::ReplicaMark => "replica mark",
            Self::UpgradeMarker => "upgrade marker",
        }
    }

    /// The version this build writes by default. The catalog is written in
    /// version 2 instead when it holds cluster data
    /// ([`crate::catalog::Catalog::required_version`]), and a log segment when
    /// its records carry epochs.
    #[must_use]
    pub const fn written(self) -> u16 {
        match self {
            Self::Snapshot => FORMAT_VERSION,
            Self::Checkpoint => CHECKPOINT_FORMAT_VERSION,
            Self::LogSegment => SEGMENT_FORMAT_VERSION,
            Self::Catalog => CATALOG_FORMAT_VERSION,
            Self::BackupManifest => MANIFEST_FORMAT_VERSION,
            Self::MigrationMark => MIGRATION_MARK_FORMAT_VERSION,
            Self::ReplicaMark => REPLICA_MARK_FORMAT_VERSION,
            Self::UpgradeMarker => MARKER_FORMAT_VERSION,
        }
    }

    /// The versions this build reads, ascending.
    #[must_use]
    pub const fn readable(self) -> &'static [u16] {
        match self {
            Self::Snapshot => &[FORMAT_VERSION],
            Self::Checkpoint => &[CHECKPOINT_FORMAT_VERSION],
            Self::LogSegment => &[SEGMENT_FORMAT_VERSION, EPOCH_SEGMENT_FORMAT_VERSION],
            Self::Catalog => &[CATALOG_FORMAT_VERSION, CLUSTER_CATALOG_FORMAT_VERSION],
            Self::BackupManifest => &[MANIFEST_FORMAT_VERSION],
            Self::MigrationMark => &[MIGRATION_MARK_FORMAT_VERSION],
            Self::ReplicaMark => &[REPLICA_MARK_FORMAT_VERSION],
            Self::UpgradeMarker => &[MARKER_FORMAT_VERSION],
        }
    }

    /// Whether this build reads `version` of the format.
    #[must_use]
    pub fn reads(self, version: u16) -> bool {
        self.readable().contains(&version)
    }

    /// The readable versions in words: `"version 1"`, `"versions 1 and 2"`.
    #[must_use]
    pub fn describe_readable(self) -> String {
        Versions(self.readable()).to_string()
    }
}

impl fmt::Display for Format {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// A list of versions in words.
struct Versions(&'static [u16]);

impl fmt::Display for Versions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            [one] => write!(f, "version {one}"),
            [init @ .., last] => {
                f.write_str("versions ")?;
                for (i, version) in init.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{version}")?;
                }
                write!(f, " and {last}")
            }
            [] => f.write_str("no version"),
        }
    }
}

/// Whether a backup written by Knotrel `writer` (a `MAJOR.MINOR.PATCH`
/// version, possibly with a pre-release suffix) may be restored by this
/// build: its major and minor version are at most this build's. A newer or
/// unparsable writer is refused (ADR 0021, decision 7).
#[must_use]
pub fn restores_backups_of(writer: &str) -> bool {
    match (release(writer), release(env!("CARGO_PKG_VERSION"))) {
        (Some(writer), Some(this)) => writer <= this,
        _ => false,
    }
}

/// The major and minor version of `MAJOR.MINOR.PATCH[-pre]`.
fn release(version: &str) -> Option<(u64, u64)> {
    let mut parts = version.split(['.', '-', '+']);
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    parts.next()?.parse::<u64>().ok()?;
    Some((major, minor))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_format_reads_what_it_writes() {
        for format in Format::ALL {
            let newest = *format.readable().last().unwrap();
            assert!(format.reads(format.written()), "{format}");
            assert!(!format.reads(newest + 1), "{format}");
            let words = if matches!(format, Format::Catalog | Format::LogSegment) {
                "versions 1 and 2"
            } else {
                "version "
            };
            assert!(format.describe_readable().starts_with(words), "{format}");
        }
    }

    #[test]
    fn formats_are_named_in_messages() {
        let names: Vec<String> = Format::ALL.iter().map(ToString::to_string).collect();
        assert_eq!(
            names,
            [
                "snapshot",
                "checkpoint",
                "log segment",
                "catalog",
                "backup manifest",
                "migration mark",
                "replica mark",
                "upgrade marker"
            ]
        );
    }

    #[test]
    fn version_lists_read_as_words() {
        assert_eq!(Versions(&[1, 2]).to_string(), "versions 1 and 2");
        assert_eq!(Versions(&[1, 2, 3]).to_string(), "versions 1, 2 and 3");
        assert_eq!(Versions(&[]).to_string(), "no version");
    }

    #[test]
    fn newer_or_unknown_writers_are_refused() {
        let this = env!("CARGO_PKG_VERSION");
        let (major, minor) = release(this).unwrap();
        assert!(restores_backups_of(this));
        assert!(restores_backups_of(&format!("{major}.{minor}.99-rc.1")));
        assert!(restores_backups_of("0.1.0"));
        assert!(!restores_backups_of(&format!("{major}.{}.0", minor + 1)));
        assert!(!restores_backups_of(&format!("{}.0.0", major + 1)));
        for unknown in ["", "1", "1.4", "1.x.0", "one.4.0", "1.4.x"] {
            assert!(!restores_backups_of(unknown), "{unknown}");
        }
    }
}
