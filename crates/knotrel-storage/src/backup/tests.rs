//! Tests of backup manifests and backup sets.

use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use super::set::{publish_manifest_with, read_manifest_with, verify_backup_set_with};
use super::*;
use crate::crc::crc32c;
use crate::error::IoOp;
use crate::fsio::{Fs, RealFs, WriteFile};
use crate::testfs::{FaultFs, Op, TestDir};

/// A new, existing temporary directory for backup sets.
fn root_dir() -> TestDir {
    let dir = TestDir::new();
    fs::create_dir_all(&dir.0).unwrap();
    dir
}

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
    let root = root_dir();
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
    let root = root_dir();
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
    let root = root_dir();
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
    let root = root_dir();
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
    let root = root_dir();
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
            let root = root_dir();
            let dir = write_set(&root.0, &manifest, &contents);
            let faults = FaultFs::default();
            faults.arm(op, skip, io::ErrorKind::Other, false);
            let result = publish_manifest_with(&faults, &dir, &manifest);
            if faults.pending() {
                result.unwrap();
                break;
            }
            faults_fired += 1;
            assert!(
                matches!(result, Err(BackupError::Io { .. })),
                "{op:?} {skip}"
            );
            assert_never_half_published(&dir, false, &format!("{op:?} {skip}"));
            assert_eq!(temp_files(&dir), 0, "{op:?} {skip}");
        }
    }
    assert!(faults_fired >= 10, "only {faults_fired} faults");

    for calls in 0.. {
        let root = root_dir();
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

/// Builds manifest bodies field by field, to reach the decoder's checks
/// that a valid encoder never produces.
#[derive(Default)]
struct Raw(Vec<u8>);

impl Raw {
    fn u8(mut self, v: u8) -> Self {
        self.0.push(v);
        self
    }
    fn u16(mut self, v: u16) -> Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    fn u32(mut self, v: u32) -> Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    fn u64(mut self, v: u64) -> Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    fn bytes(mut self, v: &[u8]) -> Self {
        self.0.extend_from_slice(v);
        self
    }
    fn text(self, v: &str) -> Self {
        self.u16(v.len() as u16).bytes(v.as_bytes())
    }

    /// Backup fields, kind 1 and a record up to (excluding) the metadata
    /// count.
    fn durable_head() -> Self {
        Raw::default()
            .text("b-1")
            .u64(0)
            .text("1.4.0")
            .u8(1)
            .text("g")
            .u8(0)
            .u64(0)
            .u64(0)
            .text("compact-bfs")
            .text("knotrel")
            .text("wal")
            .text("resident")
            .u8(0)
            .u8(0)
            .u8(0)
    }

    /// Wraps the body with a valid header and trailer.
    fn seal(self) -> Vec<u8> {
        let mut out = b"KNRLBKUP".to_vec();
        out.extend_from_slice(&MANIFEST_FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(&0_u16.to_le_bytes());
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&self.0);
        let total = (out.len() + 12) as u64;
        out.extend_from_slice(&total.to_le_bytes());
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }
}

fn corrupt_reason(bytes: &[u8]) -> String {
    match BackupManifest::decode(bytes) {
        Err(BackupError::CorruptManifest(reason)) => reason,
        other => panic!("expected a corrupt manifest, got {other:?}"),
    }
}

#[test]
fn the_raw_builder_matches_the_encoder() {
    let checkpoint = file(FileRole::Checkpoint, CHECKPOINT_FILE.into(), b"x");
    let body = Raw::durable_head()
        .u16(0)
        .u64(5)
        .u64(5)
        .u32(1)
        .u8(1)
        .text(CHECKPOINT_FILE)
        .u16(1)
        .u64(1)
        .bytes(checkpoint.sha256.as_bytes());
    let decoded = BackupManifest::decode(&body.seal()).unwrap();
    assert_eq!(decoded.record.tenant_id, None);
    assert_eq!(decoded.files, [checkpoint]);
    assert_eq!(decoded.encode().unwrap(), {
        let checkpoint = file(FileRole::Checkpoint, CHECKPOINT_FILE.into(), b"x");
        Raw::durable_head()
            .u16(0)
            .u64(5)
            .u64(5)
            .u32(1)
            .u8(1)
            .text(CHECKPOINT_FILE)
            .u16(1)
            .u64(1)
            .bytes(checkpoint.sha256.as_bytes())
            .seal()
    });
}

#[test]
fn every_decoder_check_has_a_reason() {
    let digest = [0_u8; 32];
    let cases: Vec<(&str, Raw)> = vec![
        (
            "too many metadata entries",
            Raw::durable_head().u16(crate::MAX_METADATA_ENTRIES as u16 + 1),
        ),
        (
            "metadata keys out of order",
            Raw::durable_head()
                .u16(2)
                .text("b")
                .text("")
                .text("a")
                .text(""),
        ),
        (
            "metadata key exceeds its bound",
            Raw::durable_head().u16(1).u16(257).bytes(&[b'k'; 257]),
        ),
        (
            "metadata key is not UTF-8",
            Raw::durable_head().u16(1).u16(1).bytes(&[0xff]),
        ),
        ("truncated", Raw::durable_head().u16(0).u64(5)),
        (
            "too many files",
            Raw::durable_head()
                .u16(0)
                .u64(5)
                .u64(5)
                .u32(MAX_BACKUP_FILES as u32 + 1),
        ),
        (
            "unknown file role",
            Raw::durable_head()
                .u16(0)
                .u64(5)
                .u64(5)
                .u32(1)
                .u8(3)
                .text(CHECKPOINT_FILE)
                .u16(1)
                .u64(1)
                .bytes(&digest),
        ),
        (
            "trailing bytes before the trailer",
            Raw::durable_head()
                .u16(0)
                .u64(5)
                .u64(5)
                .u32(1)
                .u8(1)
                .text(CHECKPOINT_FILE)
                .u16(1)
                .u64(1)
                .bytes(&digest)
                .u8(0),
        ),
        (
            "invalid presence byte",
            Raw::default()
                .text("b-1")
                .u64(0)
                .text("1.4.0")
                .u8(1)
                .text("g")
                .u8(2),
        ),
    ];
    for (reason, body) in cases {
        assert_eq!(corrupt_reason(&body.seal()), reason);
    }
    let oversized = vec![0_u8; MAX_MANIFEST_BYTES as usize + 1];
    assert_eq!(
        corrupt_reason(&oversized),
        "larger than the manifest size bound"
    );
}

#[test]
fn optional_fields_may_be_absent() {
    let (mut manifest, _) = durable("b-1");
    manifest.record.tenant_id = None;
    manifest.record.name = None;
    manifest.record.environment = None;
    manifest.record.metadata.clear();
    let bytes = manifest.encode().unwrap();
    assert_eq!(BackupManifest::decode(&bytes).unwrap(), manifest);

    let mut external = external("b-2");
    external.source = Some(SourceReference {
        snapshot_sequence: 1,
        ..SourceReference::default()
    });
    let bytes = external.encode().unwrap();
    assert_eq!(BackupManifest::decode(&bytes).unwrap(), external);
}

#[test]
fn too_many_files_are_refused_before_encoding() {
    let (mut manifest, _) = durable("b-1");
    let segment = manifest.files[1].clone();
    manifest.files.resize(MAX_BACKUP_FILES + 1, segment);
    assert_eq!(
        manifest.validate(),
        Err(BackupError::InvalidManifest("too many files".into()))
    );
}

#[test]
fn errors_name_what_failed() {
    let io = BackupError::io(IoOp::Read, &io::Error::other("disk on fire"));
    let cases = [
        (BackupError::Incomplete, "incomplete"),
        (BackupError::corrupt("bad"), "corrupt: bad"),
        (
            BackupError::UnsupportedVersion {
                found: 9,
                supported: 1,
            },
            "version 9",
        ),
        (
            BackupError::InvalidManifest("why".into()),
            "invalid backup manifest: why",
        ),
        (BackupError::InvalidBackupId, "invalid backup ID"),
        (
            BackupError::MissingFile {
                path: "checkpoint".into(),
            },
            "checkpoint is missing",
        ),
        (
            BackupError::LengthMismatch {
                path: "p".into(),
                expected: 3,
                found: 2,
            },
            "has 2 bytes, the manifest records 3",
        ),
        (BackupError::DigestMismatch { path: "p".into() }, "SHA-256"),
        (BackupError::AlreadyExists, "already exists"),
        (io, "read: disk on fire"),
    ];
    for (error, needle) in cases {
        let text = error.to_string();
        assert!(text.contains(needle), "{text:?} lacks {needle:?}");
        let _: &dyn std::error::Error = &error;
    }
    let digest = Sha256Digest::of(b"");
    assert_eq!(
        format!("{digest:?}"),
        format!("Sha256Digest({})", digest.to_hex())
    );
    assert_eq!(FileDigester::default().finish(), digest);
}

/// A file system whose `open` fails or lies, per file name, to reach the
/// I/O error paths of reading and verification.
#[derive(Debug)]
struct OpenFs {
    /// The file name to act on.
    name: &'static str,
    /// What `open` does for it.
    behavior: OpenBehavior,
}

#[derive(Debug, Clone, Copy)]
enum OpenBehavior {
    /// `open` fails with this kind.
    Fail(io::ErrorKind),
    /// The reader fails with this kind on its first read.
    ReadFails(io::ErrorKind),
    /// The reader yields one more byte than the reported length.
    Grows,
}

/// A reader that fails once with `Interrupted` before every chunk, then
/// with `error` if set.
struct FlakyReader {
    inner: io::Cursor<Vec<u8>>,
    interrupt: bool,
    error: Option<io::ErrorKind>,
}

impl Read for FlakyReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.interrupt {
            self.interrupt = false;
            return Err(io::ErrorKind::Interrupted.into());
        }
        self.interrupt = true;
        if let Some(kind) = self.error {
            return Err(kind.into());
        }
        self.inner.read(buf)
    }
}

impl Fs for OpenFs {
    fn create_new(&self, path: &Path) -> io::Result<Box<dyn WriteFile>> {
        RealFs.create_new(path)
    }

    fn open_append(&self, path: &Path) -> io::Result<Box<dyn WriteFile>> {
        RealFs.open_append(path)
    }

    fn open(&self, path: &Path) -> io::Result<(Box<dyn Read + Send>, u64)> {
        let matches = path.file_name().and_then(|n| n.to_str()) == Some(self.name);
        if !matches {
            return RealFs.open(path);
        }
        if let OpenBehavior::Fail(kind) = self.behavior {
            return Err(kind.into());
        }
        let mut bytes = fs::read(path)?;
        let len = bytes.len() as u64;
        let error = match self.behavior {
            OpenBehavior::Fail(_) => unreachable!("handled above"),
            OpenBehavior::ReadFails(kind) => Some(kind),
            OpenBehavior::Grows => {
                bytes.push(0);
                None
            }
        };
        Ok((
            Box::new(FlakyReader {
                inner: io::Cursor::new(bytes),
                interrupt: true,
                error,
            }),
            len,
        ))
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        RealFs.rename(from, to)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        RealFs.sync_dir(dir)
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        RealFs.remove(path)
    }

    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        RealFs.list(dir)
    }
}

fn is_io(result: Result<impl std::fmt::Debug, BackupError>, op: IoOp) -> bool {
    matches!(result, Err(BackupError::Io { op: found, .. }) if found == op)
}

#[test]
fn io_failures_are_reported_with_their_operation() {
    let root = root_dir();
    let (manifest, contents) = durable("b-1");
    let dir = write_set(&root.0, &manifest, &contents);
    let denied = io::ErrorKind::PermissionDenied;

    // Checking for an existing manifest before publishing.
    let fs = OpenFs {
        name: MANIFEST_FILE,
        behavior: OpenBehavior::Fail(denied),
    };
    assert!(is_io(
        publish_manifest_with(&fs, &dir, &manifest),
        IoOp::Open
    ));
    publish_manifest(&dir, &manifest).unwrap();

    // Reading the manifest.
    assert!(is_io(read_manifest_with(&fs, &dir), IoOp::Open));
    let fs = OpenFs {
        name: MANIFEST_FILE,
        behavior: OpenBehavior::ReadFails(denied),
    };
    assert!(is_io(read_manifest_with(&fs, &dir), IoOp::Read));

    // Verifying a listed file: open and read failures, interrupted reads
    // retried, and a file that grows while it is read.
    let segment = "00000000000000000014.wal";
    let fs = OpenFs {
        name: segment,
        behavior: OpenBehavior::Fail(denied),
    };
    assert!(is_io(verify_backup_set_with(&fs, &dir), IoOp::Open));
    let fs = OpenFs {
        name: segment,
        behavior: OpenBehavior::ReadFails(denied),
    };
    assert!(is_io(verify_backup_set_with(&fs, &dir), IoOp::Read));
    let fs = OpenFs {
        name: segment,
        behavior: OpenBehavior::Grows,
    };
    assert!(matches!(
        verify_backup_set_with(&fs, &dir),
        Err(BackupError::LengthMismatch { .. })
    ));
    let fs = OpenFs {
        name: "unrelated",
        behavior: OpenBehavior::Grows,
    };
    assert!(verify_backup_set_with(&fs, &dir).is_ok());

    // Creating a set under a root that does not exist.
    assert!(is_io(
        create_backup_dir(&root.0.join("missing"), "b-2"),
        IoOp::CreateDir
    ));
}
