//! Tests of the storage format upgrade: the catalog upgrade of cluster mode
//! (version 1 to 2), with fault injection at every publication step.

use std::io::ErrorKind;
use std::path::Path;

use super::*;
use crate::catalog::local::decode_catalog_accepting;
use crate::catalog::{Catalog, CatalogGraph, CatalogStore};
use crate::testfs::{FaultFs, Op, TestDir};

/// This release in cluster mode: reads catalog versions 1 and 2, writes 2.
const NEWER: CatalogVersions = CatalogVersions::CLUSTER;

fn allowed() -> UpgradeOptions {
    UpgradeOptions {
        allow_upgrade: true,
        ..UpgradeOptions::default()
    }
}

fn sample() -> Catalog {
    let mut catalog = Catalog::new();
    for (id, tenant) in [("default", None), ("g_a", Some("acme"))] {
        catalog
            .create_graph(
                CatalogGraph {
                    graph_id: id.into(),
                    tenant_id: tenant.map(Into::into),
                    engine: "compact-bfs".into(),
                    authority: "knotrel".into(),
                    persistence: "wal".into(),
                    residency: "resident".into(),
                    ..CatalogGraph::default()
                },
                None,
                0,
            )
            .unwrap();
    }
    catalog
}

/// A data directory as 1.4 leaves it: catalog version 1, published twice so
/// that the newest file has sequence 2.
fn release_directory(dir: &Path) -> Catalog {
    let store = LocalCatalogStore::open(dir, LocalCatalogOptions::default()).unwrap();
    store.publish(&Catalog::new()).unwrap();
    let catalog = sample();
    store.publish(&catalog).unwrap();
    catalog
}

/// Every file of `dir` with its bytes, sorted by name, except the store's
/// lock file: a store may hold it, and Windows refuses to read a locked
/// file.
fn snapshot(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files: Vec<(String, Vec<u8>)> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_name() != "store.lock")
        .map(|entry| {
            let name = entry.file_name().into_string().unwrap();
            (name, std::fs::read(entry.path()).unwrap())
        })
        .collect();
    files.sort();
    files
}

/// The format version of every catalog file of `dir`, by ascending name.
fn catalog_versions(dir: &Path) -> Vec<u16> {
    snapshot(dir)
        .into_iter()
        .filter(|(name, _)| name.starts_with("catalog-") && name.ends_with(".knrc"))
        .map(|(_, bytes)| u16::from_le_bytes([bytes[8], bytes[9]]))
        .collect()
}

/// The newest catalog of `dir`, read as a release with `versions`.
fn newest(dir: &Path, versions: CatalogVersions) -> (Catalog, u16) {
    let (_, bytes) = snapshot(dir)
        .into_iter()
        .rfind(|(name, _)| name.starts_with("catalog-") && name.ends_with(".knrc"))
        .unwrap();
    decode_catalog_accepting(&bytes, 100, versions.readable).unwrap()
}

/// Checks that `dir` holds exactly `catalog` in version 2 and nothing of an
/// upgrade in progress.
fn assert_upgraded(dir: &Path, catalog: &Catalog) {
    assert_eq!(catalog_versions(dir), [2]);
    assert_eq!(newest(dir, NEWER), (catalog.clone(), 2));
    let names: Vec<String> = snapshot(dir).into_iter().map(|(name, _)| name).collect();
    assert!(
        names.iter().all(|name| name.starts_with("catalog-")),
        "{names:?}"
    );
}

#[test]
fn a_current_directory_is_left_unchanged() {
    for allow_upgrade in [false, true] {
        let options = UpgradeOptions {
            allow_upgrade,
            ..UpgradeOptions::default()
        };
        let dir = TestDir::new();
        assert_eq!(
            prepare_data_dir(&dir.0, options),
            Ok(UpgradeReport::default())
        );
        assert!(snapshot(&dir.0).is_empty());

        release_directory(&dir.0);
        let before = snapshot(&dir.0);
        assert_eq!(
            prepare_data_dir(&dir.0, options),
            Ok(UpgradeReport::default())
        );
        assert_eq!(snapshot(&dir.0), before);
        LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()).unwrap();
    }
}

#[test]
fn an_outdated_directory_is_refused_without_the_opt_in() {
    let dir = TestDir::new();
    release_directory(&dir.0);
    let before = snapshot(&dir.0);
    let error =
        prepare_with(&dir.0, UpgradeOptions::default(), NEWER, Box::new(RealFs)).unwrap_err();
    assert_eq!(
        error,
        UpgradeError::Required {
            format: Format::Catalog,
            found: 1,
            required: 2
        }
    );
    let message = error.to_string();
    assert!(message.contains("catalog format version 1"), "{message}");
    assert!(message.contains("requires version 2"), "{message}");
    assert_eq!(snapshot(&dir.0), before);
}

#[test]
fn the_opt_in_upgrades_the_directory() {
    let dir = TestDir::new();
    let catalog = release_directory(&dir.0);
    assert_eq!(catalog_versions(&dir.0), [1]);
    let report = prepare_with(&dir.0, allowed(), NEWER, Box::new(RealFs)).unwrap();
    assert_eq!(
        report,
        UpgradeReport {
            upgraded: vec![FormatChange {
                format: Format::Catalog,
                from: 1,
                to: 2
            }],
            resumed: false,
        }
    );
    assert_upgraded(&dir.0, &catalog);

    // Done once: the same release finds nothing more to do, opt-in or not.
    let after = snapshot(&dir.0);
    for options in [UpgradeOptions::default(), allowed()] {
        assert_eq!(
            prepare_with(&dir.0, options, NEWER, Box::new(RealFs)),
            Ok(UpgradeReport::default())
        );
    }
    assert_eq!(snapshot(&dir.0), after);

    // A release that reads version 1 only (1.4) can no longer open it.
    let (_, bytes) = snapshot(&dir.0).pop().unwrap();
    assert_eq!(
        decode_catalog_accepting(&bytes, 100, &[1]),
        Err(CatalogError::UnsupportedVersion { found: 2 })
    );
    // This release outside cluster mode reads it, and keeps writing
    // version 2 there.
    let store = LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()).unwrap();
    assert_eq!(store.load(), Ok(catalog.clone()));
    assert_eq!(store.format_version(), 2);
    store.publish(&catalog).unwrap();
    drop(store);
    assert_eq!(catalog_versions(&dir.0), [2]);
}

#[test]
fn an_empty_directory_needs_no_upgrade() {
    let dir = TestDir::new();
    LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()).unwrap();
    assert_eq!(
        prepare_data_dir(&dir.0, UpgradeOptions::default()),
        Ok(UpgradeReport::default())
    );
    assert!(snapshot(&dir.0).is_empty());
    // In cluster mode it starts with an empty catalog in version 2, once.
    let cluster = UpgradeOptions {
        cluster: true,
        ..UpgradeOptions::default()
    };
    for _ in 0..2 {
        assert_eq!(
            prepare_data_dir(&dir.0, cluster),
            Ok(UpgradeReport::default())
        );
        assert_eq!(catalog_versions(&dir.0), [2]);
        assert_eq!(newest(&dir.0, NEWER), (Catalog::new(), 2));
    }
}

/// What a crash or a fault left.
#[derive(Debug, PartialEq, Eq)]
enum Left {
    /// The directory as before (leftover temporary files aside).
    Unchanged,
    /// The marker, with every catalog file whole in version 1 or 2.
    Marked,
    /// The finished upgrade (only the last directory sync failed).
    Upgraded,
}

/// Checks that a crash or a fault left one of the states of [`Left`].
fn assert_consistent(dir: &Path, catalog: &Catalog, before: &[(String, Vec<u8>)]) -> Left {
    let files = snapshot(dir);
    if files.iter().any(|(name, _)| name == MARKER_FILE) {
        assert_eq!(
            LocalCatalogStore::open(dir, LocalCatalogOptions::default()).unwrap_err(),
            CatalogError::UpgradeUnfinished
        );
        for version in catalog_versions(dir) {
            assert!(version == 1 || version == 2, "{version}");
        }
        assert_eq!(&newest(dir, NEWER).0, catalog);
        return Left::Marked;
    }
    if catalog_versions(dir) == [2] {
        assert_upgraded(dir, catalog);
        return Left::Upgraded;
    }
    // Leftover temporary files are removed by the next open; nothing else
    // may have changed.
    let kept: Vec<_> = files
        .into_iter()
        .filter(|(name, _)| !name.ends_with(".tmp"))
        .collect();
    assert_eq!(kept, before);
    Left::Unchanged
}

/// A crash at every mutating file-system call of an upgrade leaves a
/// directory that is either unchanged or finished by the next start of the
/// same release, without the opt-in once the marker is published.
#[test]
fn a_crash_at_every_publication_step_is_finished_by_the_same_release() {
    let mut marked_states = 0;
    for calls in 0.. {
        let dir = TestDir::new();
        let catalog = release_directory(&dir.0);
        let before = snapshot(&dir.0);
        let faults = FaultFs::default();
        faults.crash_after(calls);
        let result = prepare_with(&dir.0, allowed(), NEWER, Box::new(faults.clone()));
        if !faults.dead() {
            assert!(result.is_ok(), "{result:?}");
            assert_upgraded(&dir.0, &catalog);
            // Marker, catalog (create, writes, sync, rename, directory sync,
            // removal) and finishing steps were all crossed.
            assert!(calls > 8, "{calls}");
            break;
        }
        assert!(result.is_err(), "crash after {calls} calls");
        let left = assert_consistent(&dir.0, &catalog, &before);
        let restart = prepare_with(&dir.0, UpgradeOptions::default(), NEWER, Box::new(RealFs));
        match left {
            Left::Marked => {
                marked_states += 1;
                assert!(restart.unwrap().resumed, "crash after {calls} calls");
            }
            Left::Upgraded => assert_eq!(restart, Ok(UpgradeReport::default())),
            Left::Unchanged => {
                assert!(matches!(restart, Err(UpgradeError::Required { .. })));
                prepare_with(&dir.0, allowed(), NEWER, Box::new(RealFs)).unwrap();
            }
        }
        assert_upgraded(&dir.0, &catalog);
    }
    assert!(marked_states > 3, "{marked_states}");
}

/// A failure of any single call, read calls included, fails the upgrade
/// cleanly; a retry by the same release finishes it.
#[test]
fn every_fault_is_reported_and_retried() {
    for op in [
        Op::Create,
        Op::Write,
        Op::Sync,
        Op::Rename,
        Op::SyncDir,
        Op::Remove,
        Op::List,
        Op::Open,
        Op::Read,
    ] {
        for skip in 0..4 {
            let dir = TestDir::new();
            let catalog = release_directory(&dir.0);
            let before = snapshot(&dir.0);
            let faults = FaultFs::default();
            faults.arm(op, skip, ErrorKind::StorageFull, false);
            let result = prepare_with(&dir.0, allowed(), NEWER, Box::new(faults.clone()));
            if faults.pending() {
                assert!(result.is_ok(), "{op:?}/{skip}: {result:?}");
            } else if let Err(error) = result {
                assert!(
                    matches!(
                        error,
                        UpgradeError::Io { .. } | UpgradeError::Catalog(CatalogError::Io { .. })
                    ),
                    "{op:?}/{skip}: {error:?}"
                );
                assert_consistent(&dir.0, &catalog, &before);
                prepare_with(&dir.0, allowed(), NEWER, Box::new(RealFs)).unwrap();
            }
            assert_upgraded(&dir.0, &catalog);
        }
    }
}

#[test]
fn a_marker_this_release_cannot_finish_is_refused() {
    let dir = TestDir::new();
    release_directory(&dir.0);
    for (targets, expected) in [
        (
            vec![(Format::Catalog, 3)],
            UpgradeError::UnknownTarget {
                format: Format::Catalog,
                target: 3,
            },
        ),
        (
            vec![(Format::LogSegment, 2)],
            UpgradeError::UnknownTarget {
                format: Format::LogSegment,
                target: 2,
            },
        ),
    ] {
        std::fs::write(dir.0.join(MARKER_FILE), encode_marker(&targets)).unwrap();
        let error = prepare_with(&dir.0, allowed(), NEWER, Box::new(RealFs)).unwrap_err();
        assert_eq!(error, expected);
        assert!(error.to_string().contains("finish it with the release"));
    }
    // A cluster mode upgrade is finished outside cluster mode too, even
    // without the opt-in, since this release writes version 2.
    std::fs::write(
        dir.0.join(MARKER_FILE),
        encode_marker(&[(Format::Catalog, 2)]),
    )
    .unwrap();
    assert_eq!(
        prepare_data_dir(&dir.0, UpgradeOptions::default()),
        Ok(UpgradeReport {
            upgraded: vec![FormatChange {
                format: Format::Catalog,
                from: 1,
                to: 2
            }],
            resumed: true,
        })
    );
    assert_eq!(catalog_versions(&dir.0), [2]);
}

#[test]
fn the_marker_round_trips_and_every_damage_is_detected() {
    let targets = vec![(Format::LogSegment, 2), (Format::Catalog, 2)];
    let bytes = encode_marker(&targets);
    assert_eq!(
        bytes.len() as u64,
        MAX_MARKER_BYTES - ((Format::ALL.len() - targets.len()) * ENTRY_LEN) as u64
    );
    assert_eq!(decode_marker(&bytes), Ok(targets));
    for len in 0..bytes.len() {
        assert!(decode_marker(&bytes[..len]).is_err(), "truncated to {len}");
    }
    for at in 0..bytes.len() {
        let mut damaged = bytes.clone();
        damaged[at] ^= 0x10;
        assert!(decode_marker(&damaged).is_err(), "byte {at}");
    }
}

/// Re-seals a marker body edited after its header (fixes the trailer).
fn sealed(body: &[u8]) -> Vec<u8> {
    let mut out = body.to_vec();
    let total = (out.len() + TRAILER_LEN) as u64;
    out.extend_from_slice(&total.to_le_bytes());
    let crc = crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

#[test]
fn every_marker_rule_is_checked() {
    let header = &encode_marker(&[(Format::Catalog, 2)])[..HEADER_LEN];
    let with = |entries: &[u8], count: u16| {
        let mut body = header.to_vec();
        body.extend_from_slice(&count.to_le_bytes());
        body.extend_from_slice(entries);
        decode_marker(&sealed(&body))
    };
    let corrupt = UpgradeError::CorruptMarker;
    assert_eq!(with(&[], 0), Err(corrupt(CorruptKind::LengthMismatch)));
    assert_eq!(
        with(&[4, 2, 0], 2),
        Err(corrupt(CorruptKind::LengthMismatch))
    );
    assert_eq!(
        with(&[4, 2, 0, 3, 2, 0], 2),
        Err(corrupt(CorruptKind::OutOfOrder))
    );
    assert_eq!(
        with(&[4, 2, 0, 4, 2, 0], 2),
        Err(corrupt(CorruptKind::OutOfOrder))
    );
    assert_eq!(with(&[9, 2, 0], 1), Err(corrupt(CorruptKind::InvalidValue)));
    assert_eq!(with(&[4, 2, 0], 1), Ok(vec![(Format::Catalog, 2)]));

    let mut newer = MAGIC.to_vec();
    newer.extend_from_slice(&2u16.to_le_bytes());
    newer.extend_from_slice(&0u16.to_le_bytes());
    let crc = crc32c(&newer);
    newer.extend_from_slice(&crc.to_le_bytes());
    let error = decode_marker(&sealed(&newer)).unwrap_err();
    assert_eq!(error, UpgradeError::UnsupportedMarker { found: 2 });
    assert!(error.to_string().contains("version 2"));

    let mut flagged = MAGIC.to_vec();
    flagged.extend_from_slice(&1u16.to_le_bytes());
    flagged.extend_from_slice(&1u16.to_le_bytes());
    let crc = crc32c(&flagged);
    flagged.extend_from_slice(&crc.to_le_bytes());
    assert_eq!(
        decode_marker(&sealed(&flagged)),
        Err(corrupt(CorruptKind::UnknownFlags))
    );
}

#[test]
fn a_damaged_or_oversized_marker_refuses_the_directory() {
    let dir = TestDir::new();
    release_directory(&dir.0);
    std::fs::write(dir.0.join(MARKER_FILE), b"KNRLUPGR").unwrap();
    assert_eq!(
        prepare_data_dir(&dir.0, allowed()),
        Err(UpgradeError::CorruptMarker(CorruptKind::Truncated))
    );
    std::fs::write(dir.0.join(MARKER_FILE), vec![0; 1024]).unwrap();
    assert_eq!(
        prepare_data_dir(&dir.0, allowed()),
        Err(UpgradeError::CorruptMarker(CorruptKind::LengthMismatch))
    );
    assert!(
        UpgradeError::CorruptMarker(CorruptKind::Truncated)
            .to_string()
            .starts_with("corrupt format upgrade marker")
    );
}

#[test]
fn a_leftover_temporary_marker_is_removed() {
    let dir = TestDir::new();
    release_directory(&dir.0);
    let before = snapshot(&dir.0);
    std::fs::write(dir.0.join(MARKER_TEMP), b"partial").unwrap();
    assert_eq!(
        prepare_data_dir(&dir.0, UpgradeOptions::default()),
        Ok(UpgradeReport::default())
    );
    assert_eq!(snapshot(&dir.0), before);
}

#[test]
fn errors_name_their_cause() {
    let locked = TestDir::new();
    let _held = LocalCatalogStore::open(&locked.0, LocalCatalogOptions::default()).unwrap();
    let error = prepare_data_dir(&locked.0, UpgradeOptions::default()).unwrap_err();
    assert_eq!(error, UpgradeError::Catalog(CatalogError::Locked));
    assert_eq!(error.to_string(), CatalogError::Locked.to_string());

    let io = UpgradeError::Io {
        op: IoOp::Rename,
        kind: ErrorKind::StorageFull,
    };
    assert!(io.to_string().starts_with("format upgrade marker"));
    assert!(
        CatalogError::UpgradeUnfinished
            .to_string()
            .contains("unfinished")
    );
}

#[test]
fn a_marker_that_cannot_be_read_refuses_the_directory() {
    let dir = TestDir::new();
    release_directory(&dir.0);
    std::fs::write(
        dir.0.join(MARKER_FILE),
        encode_marker(&[(Format::Catalog, 2)]),
    )
    .unwrap();
    for (op, expected) in [(Op::Open, IoOp::Open), (Op::Read, IoOp::Read)] {
        let faults = FaultFs::default();
        // The catalog store's own open reads nothing; the marker is the
        // first file opened and read.
        faults.arm(op, 0, ErrorKind::PermissionDenied, false);
        assert_eq!(
            prepare_with(&dir.0, allowed(), NEWER, Box::new(faults)),
            Err(UpgradeError::Io {
                op: expected,
                kind: ErrorKind::PermissionDenied
            })
        );
    }
    // The same release then finishes the upgrade.
    assert!(
        prepare_with(&dir.0, UpgradeOptions::default(), NEWER, Box::new(RealFs))
            .unwrap()
            .resumed
    );
}
