//! Tests of backup manifests and backup sets.

use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use super::set::{publish_manifest_with, read_manifest_with, verify_backup_set_with};
use super::*;
use crate::crc::crc32c;
use crate::fsio::{Fs, RealFs, WriteFile};
use crate::testfs::{FaultFs, Op, TestDir};

fn record(kind: BackupKind) -> BackupGraphRecord {
    let (authority, persistence) = match kind {
        BackupKind::Durable => ("knotrel", "wal"),
        BackupKind::ExternalSnapshot => ("external", "snapshot"),
    };
    BackupGraphRecord {
        graph_id: "g_0b7f6a3e-1c2d-4e5f-8a9b-0c1d2e3f4a5b".into(),
        tenant_id: Some("acme".into()),
        created_at_ms: 1_764_633_600_000,
        revision: 3,
        engine: "compact-bfs".into(),
        authority: authority.into(),
        persistence: persistence.into(),
        residency: "resident".into(),
        name: Some("orders".into()),
        description: None,
        environment: Some("prod".into()),
        metadata: [
            ("team".to_owned(), "graph".to_owned()),
            ("a".into(), "".into()),
        ]
        .into(),
    }
}

fn file(role: FileRole, path: String, content: &[u8]) -> BackupFile {
    BackupFile {
        role,
        path,
        format_version: 1,
        length: content.len() as u64,
        sha256: Sha256Digest::of(content),
    }
}

/// A durable manifest with C = 10, E = 15 and two segments, plus the file
/// contents it describes.
fn durable(id: &str) -> (BackupManifest, Vec<(String, Vec<u8>)>) {
    let contents = vec![
        (CHECKPOINT_FILE.to_owned(), b"checkpoint at 10".to_vec()),
        (
            BackupManifest::segment_path(11),
            b"records 11..=13".to_vec(),
        ),
        (
            BackupManifest::segment_path(14),
            b"records 14..=15".to_vec(),
        ),
    ];
    let manifest = BackupManifest {
        backup_id: id.into(),
        completed_at_ms: 1_764_633_700_000,
        writer_version: "1.4.0".into(),
        kind: BackupKind::Durable,
        record: record(BackupKind::Durable),
        checkpoint_position: 10,
        end_position: 15,
        source: None,
        files: vec![
            file(FileRole::Checkpoint, contents[0].0.clone(), &contents[0].1),
            file(
                FileRole::Segment {
                    first: 11,
                    last: 13,
                },
                contents[1].0.clone(),
                &contents[1].1,
            ),
            file(
                FileRole::Segment {
                    first: 14,
                    last: 15,
                },
                contents[2].0.clone(),
                &contents[2].1,
            ),
        ],
    };
    (manifest, contents)
}

fn external(id: &str) -> BackupManifest {
    BackupManifest {
        backup_id: id.into(),
        completed_at_ms: 7,
        writer_version: "1.4.0".into(),
        kind: BackupKind::ExternalSnapshot,
        record: record(BackupKind::ExternalSnapshot),
        checkpoint_position: 42,
        end_position: 42,
        source: Some(SourceReference {
            snapshot_sequence: 9,
            source_id: Some("orders-db".into()),
            source_epoch: Some("e1".into()),
            source_position: Some("0/16B3740".into()),
        }),
        files: vec![file(
            FileRole::Checkpoint,
            CHECKPOINT_FILE.into(),
            b"snapshot",
        )],
    }
}

/// Writes the files of a set in `root/<id>` and returns the directory.
fn write_set(root: &Path, manifest: &BackupManifest, contents: &[(String, Vec<u8>)]) -> PathBuf {
    let dir = create_backup_dir(root, &manifest.backup_id).unwrap();
    for (path, bytes) in contents {
        fs::write(dir.join(path), bytes).unwrap();
    }
    dir
}

#[test]
fn manifests_round_trip_deterministically() {
    let (durable, _) = durable("b-1");
    for manifest in [durable, external("b-2")] {
        let bytes = manifest.encode().unwrap();
        assert_eq!(manifest.encode().unwrap(), bytes);
        assert_eq!(BackupManifest::decode(&bytes).unwrap(), manifest);
    }
}

#[test]
fn a_backup_at_its_checkpoint_has_no_segment() {
    let (mut manifest, _) = durable("b-1");
    manifest.end_position = 10;
    manifest.files.truncate(1);
    let bytes = manifest.encode().unwrap();
    assert_eq!(BackupManifest::decode(&bytes).unwrap(), manifest);
}

#[test]
fn every_structural_rule_is_enforced() {
    type Edit = fn(&mut BackupManifest);
    let cases: &[(&str, Edit)] = &[
        ("bad backup ID", |m| m.backup_id = "../x".into()),
        ("empty graph ID", |m| m.record.graph_id.clear()),
        ("empty tenant", |m| m.record.tenant_id = Some(String::new())),
        ("long graph ID", |m| m.record.graph_id = "g".repeat(257)),
        ("bad engine token", |m| m.record.engine = "Compact".into()),
        ("long writer version", |m| {
            m.writer_version = "1".repeat(257)
        }),
        ("kind and authority", |m| {
            m.record.authority = "external".into()
        }),
        ("kind and persistence", |m| {
            m.record.persistence = "snapshot".into()
        }),
        ("no file", |m| m.files.clear()),
        ("checkpoint not first", |m| m.files.swap(0, 1)),
        ("checkpoint path", |m| m.files[0].path = "cp".into()),
        ("two checkpoints", |m| {
            m.files[1].role = FileRole::Checkpoint
        }),
        ("segment path", |m| {
            m.files[1].path = "segments/11.wal".into()
        }),
        ("traversal path", |m| {
            m.files[1].path = "../../etc/passwd".into()
        }),
        ("gap after checkpoint", |m| {
            m.files[1].role = FileRole::Segment {
                first: 12,
                last: 13,
            };
            m.files[1].path = BackupManifest::segment_path(12);
        }),
        ("gap between segments", |m| {
            m.files[2].role = FileRole::Segment {
                first: 15,
                last: 15,
            };
            m.files[2].path = BackupManifest::segment_path(15);
        }),
        ("overlap", |m| {
            m.files[2].role = FileRole::Segment {
                first: 13,
                last: 15,
            };
            m.files[2].path = BackupManifest::segment_path(13);
        }),
        ("segment ends before it starts", |m| {
            m.files[2].role = FileRole::Segment {
                first: 14,
                last: 13,
            };
        }),
        ("short of the end", |m| m.end_position = 16),
        ("past the end", |m| m.end_position = 14),
        ("checkpoint after end", |m| {
            m.checkpoint_position = 16;
            m.end_position = 15;
        }),
        ("durable with a source", |m| {
            m.source = Some(SourceReference::default());
        }),
        ("too many metadata entries", |m| {
            m.record.metadata = (0..33)
                .map(|i| (format!("k{i:02}"), String::new()))
                .collect();
        }),
        ("empty metadata key", |m| {
            m.record.metadata.insert(String::new(), String::new());
        }),
    ];
    for (name, edit) in cases {
        let (mut manifest, _) = durable("b-1");
        edit(&mut manifest);
        assert!(
            matches!(manifest.validate(), Err(BackupError::InvalidManifest(_))),
            "{name}"
        );
        assert!(manifest.encode().is_err(), "{name}");
    }

    let external_cases: &[(&str, Edit)] = &[
        ("no source", |m| m.source = None),
        ("a segment", |m| {
            m.files.push(file(
                FileRole::Segment {
                    first: 43,
                    last: 43,
                },
                BackupManifest::segment_path(43),
                b"",
            ));
        }),
        ("positions differ", |m| m.end_position = 43),
        ("long source position", |m| {
            m.source.as_mut().unwrap().source_position = Some("p".repeat(257));
        }),
    ];
    for (name, edit) in external_cases {
        let mut manifest = external("b-2");
        edit(&mut manifest);
        assert!(manifest.validate().is_err(), "{name}");
    }
}

#[test]
fn every_flipped_byte_and_every_truncation_is_refused() {
    let (manifest, _) = durable("b-1");
    let bytes = manifest.encode().unwrap();
    for index in 0..bytes.len() {
        for mask in [0x01, 0x80] {
            let mut damaged = bytes.clone();
            damaged[index] ^= mask;
            assert!(
                BackupManifest::decode(&damaged).is_err(),
                "byte {index} mask {mask:#x}"
            );
        }
    }
    for len in 0..bytes.len() {
        assert!(
            BackupManifest::decode(&bytes[..len]).is_err(),
            "length {len}"
        );
    }
    let mut longer = bytes.clone();
    longer.push(0);
    assert!(BackupManifest::decode(&longer).is_err());
}

/// Recomputes the header and trailer checksums after an edit, so the body
/// checks themselves are exercised.
fn reseal(bytes: &mut [u8]) {
    let crc = crc32c(&bytes[..12]);
    bytes[12..16].copy_from_slice(&crc.to_le_bytes());
    let end = bytes.len() - 4;
    let crc = crc32c(&bytes[..end]);
    bytes[end..].copy_from_slice(&crc.to_le_bytes());
}

#[test]
fn unknown_versions_flags_and_codes_are_refused() {
    let (manifest, _) = durable("b-1");
    let bytes = manifest.encode().unwrap();

    let mut newer = bytes.clone();
    newer[8..10].copy_from_slice(&2_u16.to_le_bytes());
    reseal(&mut newer);
    assert_eq!(
        BackupManifest::decode(&newer),
        Err(BackupError::UnsupportedVersion {
            found: 2,
            supported: MANIFEST_FORMAT_VERSION
        })
    );

    let mut flagged = bytes.clone();
    flagged[10] = 1;
    reseal(&mut flagged);
    assert!(matches!(
        BackupManifest::decode(&flagged),
        Err(BackupError::CorruptManifest(_))
    ));

    // The kind byte follows the backup ID (2 + 3 bytes), the completion time
    // (8) and the writer version (2 + 5).
    let kind_at = 16 + 5 + 8 + 7;
    assert_eq!(bytes[kind_at], 1);
    for code in [0, 3, 255] {
        let mut unknown = bytes.clone();
        unknown[kind_at] = code;
        reseal(&mut unknown);
        assert!(BackupManifest::decode(&unknown).is_err(), "kind {code}");
    }
    // Kind 2 with a durable body: wrong tokens for the kind, refused.
    let mut mismatched = bytes.clone();
    mismatched[kind_at] = 2;
    reseal(&mut mismatched);
    assert!(BackupManifest::decode(&mismatched).is_err());
}

#[test]
fn backup_ids_are_single_safe_components() {
    for id in ["b", "b-1", "B_2026_12_02", &"x".repeat(128)] {
        assert!(check_backup_id(id).is_ok(), "{id}");
    }
    for id in [
        "",
        ".",
        "..",
        "a/b",
        "a\\b",
        "a b",
        "é",
        "a.b",
        &"x".repeat(129),
    ] {
        assert_eq!(
            check_backup_id(id),
            Err(BackupError::InvalidBackupId),
            "{id}"
        );
    }
}

#[test]
fn a_published_set_verifies_and_lists_its_digests() {
    let root = TestDir::new();
    let (manifest, contents) = durable("b-1");
    let dir = write_set(&root.0, &manifest, &contents);
    publish_manifest(&dir, &manifest).unwrap();

    let verified = verify_backup_set(&dir).unwrap();
    assert_eq!(verified.manifest, manifest);
    assert_eq!(
        verified.bytes_checked,
        contents.iter().map(|(_, b)| b.len() as u64).sum::<u64>()
    );
    let sums = fs::read_to_string(dir.join(SHA256SUMS_FILE)).unwrap();
    assert_eq!(sums, manifest.sha256sums());
    assert!(sums.starts_with(&format!(
        "{}  checkpoint\n",
        Sha256Digest::of(b"checkpoint at 10")
    )));
    assert_eq!(sums.lines().count(), 3);
    // No temporary file is left.
    let mut names: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(
        names,
        [
            MANIFEST_FILE,
            SHA256SUMS_FILE,
            CHECKPOINT_FILE,
            SEGMENTS_DIR
        ]
    );

    // A second publication never overwrites the manifest.
    assert_eq!(
        publish_manifest(&dir, &manifest),
        Err(BackupError::AlreadyExists)
    );
    assert_eq!(
        create_backup_dir(&root.0, "b-1"),
        Err(BackupError::AlreadyExists)
    );
}

#[test]
fn the_manifest_must_name_its_directory() {
    let root = TestDir::new();
    let (manifest, contents) = durable("b-1");
    let dir = write_set(&root.0, &manifest, &contents);
    let (other, _) = durable("b-2");
    assert!(matches!(
        publish_manifest(&dir, &other),
        Err(BackupError::InvalidManifest(_))
    ));
    assert_eq!(verify_backup_set(&dir), Err(BackupError::Incomplete));

    // A manifest copied into another set's directory is refused on read.
    publish_manifest(&dir, &manifest).unwrap();
    let moved = create_backup_dir(&root.0, "b-3").unwrap();
    fs::copy(dir.join(MANIFEST_FILE), moved.join(MANIFEST_FILE)).unwrap();
    assert!(matches!(
        read_manifest(&moved),
        Err(BackupError::CorruptManifest(_))
    ));
}

/// Maintainer test of 2026-12-02: a truncated segment is refused before any
/// replace could start. File-level here; record-level after #158.
#[test]
fn a_truncated_segment_is_refused() {
    let root = TestDir::new();
    let (manifest, contents) = durable("b-1");
    let dir = write_set(&root.0, &manifest, &contents);
    publish_manifest(&dir, &manifest).unwrap();
    let last = dir.join(BackupManifest::segment_path(14));
    let bytes = fs::read(&last).unwrap();
    fs::write(&last, &bytes[..bytes.len() - 1]).unwrap();
    assert_eq!(
        verify_backup_set(&dir),
        Err(BackupError::LengthMismatch {
            path: BackupManifest::segment_path(14),
            expected: bytes.len() as u64,
            found: bytes.len() as u64 - 1,
        })
    );
}

#[test]
fn damaged_and_missing_files_are_refused() {
    let root = TestDir::new();
    let (manifest, contents) = durable("b-1");
    let dir = write_set(&root.0, &manifest, &contents);
    publish_manifest(&dir, &manifest).unwrap();

    let checkpoint = dir.join(CHECKPOINT_FILE);
    let mut bytes = fs::read(&checkpoint).unwrap();
    bytes[0] ^= 1;
    fs::write(&checkpoint, &bytes).unwrap();
    assert_eq!(
        verify_backup_set(&dir),
        Err(BackupError::DigestMismatch {
            path: CHECKPOINT_FILE.into()
        })
    );
    bytes[0] ^= 1;
    fs::write(&checkpoint, &bytes).unwrap();
    assert!(verify_backup_set(&dir).is_ok());

    fs::remove_file(dir.join(BackupManifest::segment_path(11))).unwrap();
    assert_eq!(
        verify_backup_set(&dir),
        Err(BackupError::MissingFile {
            path: BackupManifest::segment_path(11)
        })
    );

    let manifest_path = dir.join(MANIFEST_FILE);
    let mut bytes = fs::read(&manifest_path).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0x10;
    fs::write(&manifest_path, &bytes).unwrap();
    assert!(matches!(
        verify_backup_set(&dir),
        Err(BackupError::CorruptManifest(_))
    ));
}

#[test]
fn an_oversized_manifest_is_refused_before_it_is_read() {
    let root = TestDir::new();
    let dir = create_backup_dir(&root.0, "b-1").unwrap();
    let file = fs::File::create(dir.join(MANIFEST_FILE)).unwrap();
    file.set_len(MAX_MANIFEST_BYTES + 1).unwrap();
    assert!(matches!(
        read_manifest(&dir),
        Err(BackupError::CorruptManifest(_))
    ));
}

/// Lists the temporary files left in `dir`.
fn temp_files(dir: &Path) -> usize {
    fs::read_dir(dir)
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".tmp")
        })
        .count()
}

/// After an interrupted publication, the set must be incomplete, or (only
/// for a kill after the manifest's rename) complete and valid.
fn assert_never_half_published(dir: &Path, killed: bool, step: &str) {
    match read_manifest_with(&RealFs, dir) {
        Err(BackupError::Incomplete) => {
            assert_eq!(verify_backup_set(dir), Err(BackupError::Incomplete));
        }
        // A kill after the rename and before the directory sync: the
        // manifest was synced, so the set is complete and valid (only power
        // loss could still drop its directory entry).
        Ok(_) if killed => assert!(verify_backup_set(dir).is_ok(), "{step}"),
        other => panic!("{step}, killed {killed}: {other:?}"),
    }
}

/// Maintainer test of 2026-12-02: an interruption before the manifest is
/// published leaves an incomplete set that is never taken for a backup:
/// a clean failure at every create, write, sync, rename and directory sync,
/// and a process kill at every mutating call.
#[test]
fn an_interrupted_publication_leaves_an_incomplete_set() {
    let (manifest, contents) = durable("b-1");

    let mut faults_fired = 0;
    for op in [Op::Create, Op::Write, Op::Sync, Op::Rename, Op::SyncDir] {
        for skip in 0.. {
            let root = TestDir::new();
            let dir = write_set(&root.0, &manifest, &contents);
            let faults = FaultFs::default();
            faults.arm(op, skip, io::ErrorKind::Other, false);
            let result = publish_manifest_with(&faults, &dir, &manifest);
            if faults.pending() {
                result.unwrap();
                break;
            }
            faults_fired += 1;
            assert!(matches!(result, Err(BackupError::Io { .. })), "{op:?} {skip}");
            assert_never_half_published(&dir, false, &format!("{op:?} {skip}"));
            assert_eq!(temp_files(&dir), 0, "{op:?} {skip}");
        }
    }
    assert!(faults_fired >= 10, "only {faults_fired} faults");

    for calls in 0.. {
        let root = TestDir::new();
        let dir = write_set(&root.0, &manifest, &contents);
        let faults = FaultFs::default();
        faults.crash_after(calls);
        let result = publish_manifest_with(&faults, &dir, &manifest);
        if !faults.dead() {
            result.unwrap();
            assert!(verify_backup_set(&dir).is_ok());
            assert!(calls >= 10, "only {calls} mutating calls");
            break;
        }
        assert_never_half_published(&dir, true, &format!("kill after {calls}"));
    }
}

#[test]
fn digests_match_the_standard_tool_format() {
    let digest = Sha256Digest::of(b"abc");
    assert_eq!(
        digest.to_hex(),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(format!("{digest}"), digest.to_hex());
    assert_eq!(Sha256Digest::from_bytes(*digest.as_bytes()), digest);
    let mut digester = FileDigester::new();
    digester.update(b"a");
    digester.update(b"bc");
    assert_eq!(digester.finish(), digest);
}
