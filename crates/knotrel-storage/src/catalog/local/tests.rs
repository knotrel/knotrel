//! Tests of the catalog format and the local catalog store, with fault
//! injection at every publication step.

use std::io::ErrorKind;

use super::*;
use crate::catalog::CreationDecision;
use crate::testfs::{FaultFs, Op, TestDir};

fn graph(id: &str, tenant: Option<&str>) -> CatalogGraph {
    let mut metadata = BTreeMap::new();
    metadata.insert("team".to_owned(), "search".to_owned());
    metadata.insert("cost-center".to_owned(), "42".to_owned());
    CatalogGraph {
        graph_id: id.into(),
        tenant_id: tenant.map(Into::into),
        created_at_ms: 1_700_000_000_000,
        revision: 3,
        engine: "compact-bfs".into(),
        authority: "knotrel".into(),
        persistence: "wal".into(),
        residency: "resident".into(),
        name: Some("orders".into()),
        description: None,
        environment: Some("prod".into()),
        metadata,
        lifecycle: GraphLifecycle::Active,
        ownership: None,
    }
}

fn sample() -> Catalog {
    let mut catalog = Catalog::new();
    catalog
        .create_graph(graph("default", None), None, 0)
        .unwrap();
    let entry = CreationEntry {
        tenant_id: Some("acme".into()),
        key: "create-orders".into(),
        request_digest: vec![9; 32],
        graph_id: "g_b".into(),
        created_at_ms: 10,
    };
    catalog
        .create_graph(graph("g_b", Some("acme")), Some(entry), 10)
        .unwrap();
    catalog
        .create_graph(graph("g_a", Some("acme")), None, 10)
        .unwrap();
    catalog.mark_deleting("g_a").unwrap();
    catalog
}

#[test]
fn names_round_trip() {
    assert_eq!(catalog_name(7), "catalog-00000000000000000007.knrc");
    assert_eq!(parse_catalog_name(&catalog_name(u64::MAX)), Some(u64::MAX));
    assert_eq!(parse_catalog_name("catalog-7.knrc"), None);
    assert!(is_temp_name(&format!("{}.tmp", catalog_name(1))));
}

#[test]
fn the_format_round_trips_deterministically() {
    let catalog = sample();
    let bytes = encode_catalog(&catalog);
    assert_eq!(encode_catalog(&catalog.clone()), bytes);
    assert_eq!(decode_catalog(&bytes, 10), Ok(catalog));
    assert_eq!(
        decode_catalog(&encode_catalog(&Catalog::new()), 0),
        Ok(Catalog::new())
    );
    assert_eq!(
        decode_catalog(&bytes, 2),
        Err(CatalogError::LimitExceeded { limit: 2, found: 3 })
    );
}

/// Every truncation and every single-byte change is detected.
#[test]
fn every_damage_is_detected() {
    let bytes = encode_catalog(&sample());
    for cut in 0..bytes.len() {
        assert!(decode_catalog(&bytes[..cut], 10).is_err(), "cut at {cut}");
    }
    for index in 0..bytes.len() {
        let mut damaged = bytes.clone();
        damaged[index] ^= 0x04;
        assert!(decode_catalog(&damaged, 10).is_err(), "byte {index}");
    }
    let mut newer = bytes.clone();
    newer[8] = 3;
    let crc = crc32c(&newer[..12]);
    newer[12..16].copy_from_slice(&crc.to_le_bytes());
    assert_eq!(
        decode_catalog(&newer, 10),
        Err(CatalogError::UnsupportedVersion { found: 3 })
    );
}

/// Bytes that pass the checksums but break a rule are refused before any
/// large allocation.
#[test]
fn structurally_invalid_catalogs_are_refused() {
    let reseal = |mut bytes: Vec<u8>| {
        let end = bytes.len() - 4;
        let crc = crc32c(&bytes[..end]);
        bytes[end..].copy_from_slice(&crc.to_le_bytes());
        bytes
    };
    // A huge graph count.
    let mut bytes = encode_catalog(&sample());
    bytes[HEADER_LEN..HEADER_LEN + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    assert_eq!(
        decode_catalog(&reseal(bytes), u64::MAX),
        Err(CatalogError::Corrupt(CorruptKind::LengthMismatch))
    );
    // Graphs out of order: encode two catalogs and swap... simplest: a
    // duplicate creation key breaks an invariant.
    let mut catalog = Catalog::new();
    catalog.create_graph(graph("g", None), None, 0).unwrap();
    let mut bytes = encode_catalog(&catalog);
    let lifecycle = bytes.len() - TRAILER_LEN - 4 - 1;
    bytes[lifecycle] = 7;
    assert_eq!(
        decode_catalog(&reseal(bytes), 10),
        Err(CatalogError::Corrupt(CorruptKind::InvalidValue))
    );
    let mut bytes = encode_catalog(&catalog);
    let engine_len = HEADER_LEN + 4 + 3 + 1 + 16;
    bytes[engine_len] = 0xFF; // engine longer than a token
    assert_eq!(
        decode_catalog(&reseal(bytes), 10),
        Err(CatalogError::Corrupt(CorruptKind::FieldTooLong))
    );
}

#[test]
fn publications_replace_the_catalog_atomically() {
    let dir = TestDir::new();
    let store = LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()).unwrap();
    assert_eq!(store.load().unwrap(), Catalog::new());
    assert_eq!(
        LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()).err(),
        Some(CatalogError::Locked)
    );
    let mut catalog = sample();
    store.publish(&catalog).unwrap();
    catalog.remove_graph("g_a").unwrap();
    store.publish(&catalog).unwrap();
    assert_eq!(store.load().unwrap(), catalog);
    assert_eq!(
        store.sequences().unwrap().len(),
        1,
        "older catalogs removed"
    );
    drop(store);
    let store = LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()).unwrap();
    assert_eq!(store.load().unwrap(), catalog);
    // The graph limit applies to publication and load.
    let limited = LocalCatalogOptions { max_graphs: 1 };
    drop(store);
    let store = LocalCatalogStore::open(&dir.0, limited).unwrap();
    assert!(matches!(
        store.load(),
        Err(CatalogError::LimitExceeded { .. })
    ));
    assert!(matches!(
        store.publish(&catalog),
        Err(CatalogError::LimitExceeded { .. })
    ));
}

#[test]
fn a_damaged_newest_catalog_fails_loading_without_fallback() {
    let dir = TestDir::new();
    let store = LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()).unwrap();
    store.publish(&sample()).unwrap();
    let mut catalog = sample();
    catalog.remove_graph("g_a").unwrap();
    store.publish(&catalog).unwrap();
    // Put an older catalog back next to a damaged newest one.
    let newest = dir.0.join(catalog_name(2));
    fs::write(dir.0.join(catalog_name(1)), encode_catalog(&sample())).unwrap();
    let mut bytes = fs::read(&newest).unwrap();
    bytes[20] ^= 1;
    fs::write(&newest, &bytes).unwrap();
    assert_eq!(
        store.load(),
        Err(CatalogError::Corrupt(CorruptKind::Checksum))
    );
}

/// A failure at any call of a publication (disk full, permission denied),
/// with or without a simulated process death, leaves the previous catalog,
/// and the store keeps working without the death.
#[test]
fn every_publication_fault_keeps_the_previous_catalog() {
    let ops = [Op::Create, Op::Write, Op::Sync, Op::Rename, Op::SyncDir];
    for op in ops {
        for skip in 0..4 {
            for crash in [false, true] {
                let dir = TestDir::new();
                let faults = FaultFs::default();
                let store = LocalCatalogStore::open_with(
                    &dir.0,
                    LocalCatalogOptions::default(),
                    Box::new(faults.clone()),
                )
                .unwrap();
                let previous = sample();
                store.publish(&previous).unwrap();
                let mut next = previous.clone();
                next.remove_graph("g_a").unwrap();
                faults.arm(op, skip, ErrorKind::StorageFull, crash);
                let result = store.publish(&next);
                if faults.pending() {
                    result.unwrap();
                    continue;
                }
                if result.is_ok() {
                    // The fault hit the cleanup after a durable publication.
                    drop(store);
                    let store =
                        LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()).unwrap();
                    assert_eq!(store.load().unwrap(), next, "{op:?}/{skip}/{crash}");
                    continue;
                }
                assert_eq!(
                    result,
                    Err(CatalogError::Io {
                        op: op.io_op(),
                        kind: ErrorKind::StorageFull
                    }),
                    "{op:?}/{skip}/{crash}"
                );
                drop(store);
                let store =
                    LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()).unwrap();
                let found = store.load().unwrap();
                if crash && op == Op::SyncDir {
                    // Killed after the rename: the withdrawal never ran, and
                    // either catalog may be found, as after any crash
                    // between the rename and the directory sync.
                    assert!(found == previous || found == next, "{op:?}/{skip}");
                } else {
                    assert_eq!(found, previous, "{op:?}/{skip}/{crash}");
                }
                store.publish(&next).unwrap();
                assert_eq!(store.load().unwrap(), next);
            }
        }
    }
}

/// A process death at every mutating call of a series of publications: the
/// catalog found after the restart is exactly the last one whose publication
/// returned, or the one being published, never an older one or an empty
/// catalog. This supports R3 (a published `deleting` mark never goes back)
/// and R4 (a published creation entry survives).
#[test]
fn a_crash_at_every_call_finds_the_last_or_the_next_catalog() {
    let mut first = Catalog::new();
    let entry = CreationEntry {
        tenant_id: Some("acme".into()),
        key: "k".into(),
        request_digest: vec![1; 8],
        graph_id: "g_1".into(),
        created_at_ms: 5,
    };
    first
        .create_graph(graph("g_1", Some("acme")), Some(entry), 5)
        .unwrap();
    let mut second = first.clone();
    second.mark_deleting("g_1").unwrap();
    let mut third = second.clone();
    third.remove_graph("g_1").unwrap();
    let steps = [first, second, third];

    for (crash_points, calls) in (0..).enumerate() {
        let dir = TestDir::new();
        let faults = FaultFs::default();
        faults.crash_after(calls);
        let mut published: Option<usize> = None;
        let mut attempted = 0;
        if let Ok(store) = LocalCatalogStore::open_with(
            &dir.0,
            LocalCatalogOptions::default(),
            Box::new(faults.clone()),
        ) {
            for (index, catalog) in steps.iter().enumerate() {
                attempted = index;
                if store.publish(catalog).is_err() {
                    break;
                }
                published = Some(index);
            }
        }
        if !faults.dead() {
            assert_eq!(published, Some(2));
            assert!(crash_points > 10, "{crash_points}");
            return;
        }
        let store = LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()).unwrap();
        let found = store.load().unwrap();
        let acceptable: Vec<Catalog> = match published {
            None => vec![Catalog::new(), steps[0].clone()],
            Some(index) => {
                let mut ok = vec![steps[index].clone()];
                if attempted > index {
                    ok.push(steps[attempted].clone());
                }
                ok
            }
        };
        assert!(
            acceptable.contains(&found),
            "crash after {calls} calls: {found:?}"
        );
        if published.is_some() {
            // The creation entry survives every step (R4), and the graph
            // never comes back once marked (R3).
            assert_eq!(
                found.decide_creation(Some("acme"), "k", &[1; 8], 5),
                if found
                    .graph("g_1")
                    .is_some_and(|g| g.lifecycle == GraphLifecycle::Active)
                {
                    CreationDecision::Replay {
                        graph_id: "g_1".into(),
                    }
                } else {
                    CreationDecision::Deleted {
                        graph_id: "g_1".into(),
                    }
                }
            );
        }
        if published >= Some(1) {
            assert!(
                found
                    .graph("g_1")
                    .is_none_or(|g| g.lifecycle == GraphLifecycle::Deleting)
            );
        }
    }
}

#[test]
fn load_faults_are_reported() {
    let dir = TestDir::new();
    LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default())
        .unwrap()
        .publish(&sample())
        .unwrap();
    for op in [Op::List, Op::Open] {
        let faults = FaultFs::default();
        let store = LocalCatalogStore::open_with(
            &dir.0,
            LocalCatalogOptions::default(),
            Box::new(faults.clone()),
        )
        .unwrap();
        faults.arm(op, 0, ErrorKind::PermissionDenied, false);
        assert_eq!(
            store.load(),
            Err(CatalogError::Io {
                op: op.io_op(),
                kind: ErrorKind::PermissionDenied
            })
        );
    }
    // A leftover temporary file is removed at open.
    let temp = dir.0.join(format!("{}{TEMP_SUFFIX}", catalog_name(9)));
    fs::write(&temp, b"partial").unwrap();
    let store = LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()).unwrap();
    assert!(!temp.exists());
    assert_eq!(store.load().unwrap(), sample());
}

/// Replaces the body of `catalog`'s encoding by `edit` of it and reseals the
/// file, so only the structural checks can refuse it.
fn edited(catalog: &Catalog, edit: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let bytes = encode_catalog(catalog);
    let mut body = bytes[HEADER_LEN..bytes.len() - TRAILER_LEN].to_vec();
    edit(&mut body);
    let mut out = bytes[..HEADER_LEN].to_vec();
    out.extend(body);
    let total = (out.len() + TRAILER_LEN) as u64;
    out.extend(total.to_le_bytes());
    let crc = crc32c(&out);
    out.extend(crc.to_le_bytes());
    out
}

/// Replaces the first occurrence of `from` in `bytes` by `to`, of the same
/// length.
fn replace(bytes: &mut [u8], from: &[u8], to: &[u8]) {
    let at = bytes
        .windows(from.len())
        .position(|window| window == from)
        .unwrap();
    bytes[at..at + to.len()].copy_from_slice(to);
}

#[test]
fn every_structural_rule_is_checked() {
    let mut catalog = Catalog::new();
    catalog.create_graph(graph("ga", None), None, 0).unwrap();
    catalog.create_graph(graph("gb", None), None, 0).unwrap();
    assert_eq!(
        decode_catalog(&edited(&catalog, |_| {}), 10),
        Ok(catalog.clone())
    );
    type Edit = fn(&mut Vec<u8>);
    let cases: [(Edit, CorruptKind); 8] = [
        (
            |b| replace(b, b"\x02\x00ga", b"\x02\x00gz"),
            CorruptKind::OutOfOrder,
        ),
        (
            |b| replace(b, b"\x02\x00ga", b"\x02\x00\xFFa"),
            CorruptKind::InvalidText,
        ),
        (
            |b| replace(b, b"\x02\x00ga\x00", b"\x02\x00ga\x02"),
            CorruptKind::InvalidValue,
        ),
        (
            |b| replace(b, b"\x02\x00\x0b\x00cost", b"\xFF\xFF\x0b\x00cost"),
            CorruptKind::FieldTooLong,
        ),
        (
            |b| replace(b, b"cost-center", b"zost-center"),
            CorruptKind::OutOfOrder,
        ),
        (
            |b| {
                let end = b.len();
                b[end - 4..].copy_from_slice(&u32::MAX.to_le_bytes());
            },
            CorruptKind::LengthMismatch,
        ),
        (|b| b.push(0), CorruptKind::LengthMismatch),
        (
            |b| {
                b.pop();
            },
            CorruptKind::Truncated,
        ),
    ];
    for (index, (edit, kind)) in cases.into_iter().enumerate() {
        assert_eq!(
            decode_catalog(&edited(&catalog, edit), 10),
            Err(CatalogError::Corrupt(kind)),
            "case {index}"
        );
    }

    // Unknown header flags.
    let mut bytes = encode_catalog(&catalog);
    bytes[10] = 1;
    let crc = crc32c(&bytes[..12]);
    bytes[12..16].copy_from_slice(&crc.to_le_bytes());
    assert_eq!(
        decode_catalog(&bytes, 10),
        Err(CatalogError::Corrupt(CorruptKind::UnknownFlags))
    );
}

#[test]
fn store_errors_are_reported() {
    // Accessors.
    let dir = TestDir::new();
    let options = LocalCatalogOptions { max_graphs: 5 };
    let store = LocalCatalogStore::open(&dir.0, options).unwrap();
    assert_eq!(store.dir(), dir.0.as_path());
    assert_eq!(store.options(), &options);
    drop(store);

    // A lock file that cannot be opened.
    let dir = TestDir::new();
    fs::create_dir_all(dir.0.join(LOCK_FILE)).unwrap();
    assert!(matches!(
        LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()),
        Err(CatalogError::Io { op: IoOp::Lock, .. })
    ));

    // A leftover temporary file that cannot be removed.
    let dir = TestDir::new();
    fs::create_dir_all(&dir.0).unwrap();
    fs::write(dir.0.join(format!("{}.tmp", catalog_name(1))), b"partial").unwrap();
    let faults = FaultFs::default();
    faults.arm(Op::Remove, 0, ErrorKind::PermissionDenied, false);
    assert!(matches!(
        LocalCatalogStore::open_with(&dir.0, LocalCatalogOptions::default(), Box::new(faults)),
        Err(CatalogError::Io {
            op: IoOp::Remove,
            ..
        })
    ));

    // A read that fails, and a file over the size bound.
    let dir = TestDir::new();
    let faults = FaultFs::default();
    let store = LocalCatalogStore::open_with(
        &dir.0,
        LocalCatalogOptions::default(),
        Box::new(faults.clone()),
    )
    .unwrap();
    store.publish(&sample()).unwrap();
    faults.arm(Op::Read, 0, ErrorKind::PermissionDenied, false);
    assert!(matches!(
        store.load(),
        Err(CatalogError::Io { op: IoOp::Read, .. })
    ));
    assert_eq!(store.load().unwrap(), sample());
    let newest = dir.0.join(catalog_name(1));
    fs::File::options()
        .write(true)
        .open(&newest)
        .unwrap()
        .set_len(MAX_CATALOG_BYTES + 1)
        .unwrap();
    assert_eq!(
        store.load(),
        Err(CatalogError::Corrupt(CorruptKind::FieldTooLong))
    );
}

/// A graph that breaks a catalog invariant (here an engine token with a
/// space) is corrupt, even when every field decodes.
#[test]
fn a_broken_invariant_is_corrupt() {
    let mut catalog = Catalog::new();
    catalog.create_graph(graph("ga", None), None, 0).unwrap();
    assert_eq!(
        decode_catalog(
            &edited(&catalog, |b| replace(b, b"compact-bfs", b"compact bfs")),
            10
        ),
        Err(CatalogError::Corrupt(CorruptKind::InvalidValue))
    );
}

/// The clean-up that ends a format upgrade removes every older catalog file
/// and reports a failure instead of ignoring it.
#[test]
fn removing_older_catalogs_reports_failures() {
    let dir = TestDir::new();
    let faults = FaultFs::default();
    let store = LocalCatalogStore::open_with(
        &dir.0,
        LocalCatalogOptions::default(),
        Box::new(faults.clone()),
    )
    .unwrap();
    // No catalog yet: nothing to remove.
    store.remove_older_catalogs().unwrap();
    store.publish(&sample()).unwrap();
    store.remove_older_catalogs().unwrap();
    let leave_older =
        || fs::copy(dir.0.join(catalog_name(1)), dir.0.join(catalog_name(0))).unwrap();

    leave_older();
    faults.arm(Op::Remove, 0, ErrorKind::PermissionDenied, false);
    assert_eq!(
        store.remove_older_catalogs(),
        Err(CatalogError::Io {
            op: IoOp::Remove,
            kind: ErrorKind::PermissionDenied
        })
    );
    faults.arm(Op::SyncDir, 0, ErrorKind::StorageFull, false);
    assert_eq!(
        store.remove_older_catalogs(),
        Err(CatalogError::Io {
            op: IoOp::SyncDir,
            kind: ErrorKind::StorageFull
        })
    );
    assert!(!dir.0.join(catalog_name(0)).exists());
    store.remove_older_catalogs().unwrap();
    assert_eq!(store.load().unwrap(), sample());
}

/// A catalog whose encoding exceeds [`MAX_CATALOG_BYTES`] is refused before
/// anything is written: about 6 200 graphs with the largest metadata.
#[test]
fn a_catalog_over_the_size_bound_is_not_published() {
    let value = "v".repeat(MAX_TEXT_BYTES);
    let metadata: BTreeMap<String, String> = (0..MAX_METADATA_ENTRIES)
        .map(|i| {
            (
                format!("{i:0>width$}", width = MAX_METADATA_KEY_BYTES),
                value.clone(),
            )
        })
        .collect();
    let per_graph = encode_catalog(&{
        let mut one = Catalog::new();
        let mut g = graph("g_000000", None);
        g.metadata = metadata.clone();
        one.create_graph(g, None, 0).unwrap();
        one
    })
    .len()
        - encode_catalog(&Catalog::new()).len();
    let count = MAX_CATALOG_BYTES as usize / per_graph + 1;
    let mut catalog = Catalog::new();
    for i in 0..count {
        let mut g = graph(&format!("g_{i:06}"), None);
        g.metadata = metadata.clone();
        catalog.create_graph(g, None, 0).unwrap();
    }
    let dir = TestDir::new();
    let options = LocalCatalogOptions {
        max_graphs: u64::MAX,
    };
    let store = LocalCatalogStore::open(&dir.0, options).unwrap();
    assert_eq!(
        store.publish(&catalog),
        Err(CatalogError::Invalid(TOO_LARGE.into()))
    );
    assert_eq!(store.load().unwrap(), Catalog::new());
}

/// A catalog with cluster data: stamps on two graphs, one quarantined.
fn cluster_sample() -> Catalog {
    let mut catalog = sample();
    let stamp = |node: &str, epoch| OwnershipStamp {
        node: node.into(),
        epoch,
    };
    catalog.set_ownership("default", stamp("n1", 1)).unwrap();
    catalog
        .set_ownership("g_b", stamp("node-2", u64::MAX))
        .unwrap();
    catalog.create_graph(graph("g_c", None), None, 10).unwrap();
    catalog.quarantine("g_c").unwrap();
    catalog
}

#[test]
fn cluster_data_is_written_in_version_2() {
    // Without cluster data: version 1, as 1.4 wrote it.
    assert_eq!(encode_catalog(&sample())[8], 1);
    let catalog = cluster_sample();
    let bytes = encode_catalog(&catalog);
    assert_eq!(u16::from_le_bytes([bytes[8], bytes[9]]), 2);
    assert_eq!(decode_catalog(&bytes, 10), Ok(catalog.clone()));
    assert_eq!(encode_catalog(&decode_catalog(&bytes, 10).unwrap()), bytes);
    // A catalog without cluster data in version 2 round-trips too.
    let plain = encode_catalog_as(&sample(), 2);
    assert_eq!(decode_catalog(&plain, 10), Ok(sample()));
    // The etcd cluster ID alone needs version 2, and round-trips.
    let mut pinned = sample();
    pinned.set_etcd_cluster_id(u64::MAX).unwrap();
    let encoded = encode_catalog(&pinned);
    assert_eq!(encoded[8], 2);
    assert_eq!(decode_catalog(&encoded, 10), Ok(pinned.clone()));
    assert_eq!(pinned.etcd_cluster_id(), Some(u64::MAX));
    assert!(pinned.set_etcd_cluster_id(0).is_err());
    for cut in 0..bytes.len() {
        assert!(decode_catalog(&bytes[..cut], 10).is_err(), "cut at {cut}");
    }
    for index in 0..bytes.len() {
        let mut damaged = bytes.clone();
        damaged[index] ^= 0x04;
        assert!(decode_catalog(&damaged, 10).is_err(), "byte {index}");
    }
}

#[test]
fn every_version_2_rule_is_checked() {
    let mut catalog = Catalog::new();
    catalog.create_graph(graph("ga", None), None, 0).unwrap();
    catalog
        .set_ownership(
            "ga",
            OwnershipStamp {
                node: "n1".into(),
                epoch: 1,
            },
        )
        .unwrap();
    // The body ends with the stamp (presence, "n1", epoch: 13 bytes), the
    // creation count (4 bytes) and the etcd cluster ID (8 bytes).
    let ownership = |body: &[u8]| body.len() - 8 - 4 - 13;
    // The lifecycle byte before the stamp: quarantined is 2, 3 is unknown.
    let bytes = edited(&catalog, |body| {
        let at = ownership(body) - 1;
        body[at] = 3;
    });
    assert_eq!(
        decode_catalog(&bytes, 10),
        Err(CatalogError::Corrupt(CorruptKind::InvalidValue))
    );
    // An unknown presence byte of the stamp.
    let bytes = edited(&catalog, |body| {
        let at = ownership(body);
        body[at] = 2;
    });
    assert_eq!(
        decode_catalog(&bytes, 10),
        Err(CatalogError::Corrupt(CorruptKind::InvalidValue))
    );
    // Epoch 0 breaks the stamp's rule.
    let bytes = edited(&catalog, |body| {
        let len = body.len();
        body[len - 8 - 4 - 8..len - 8 - 4].copy_from_slice(&0u64.to_le_bytes());
    });
    assert_eq!(
        decode_catalog(&bytes, 10),
        Err(CatalogError::Corrupt(CorruptKind::InvalidValue))
    );
    // Quarantined is not a lifecycle of version 1.
    let mut quarantined = Catalog::new();
    quarantined
        .create_graph(graph("ga", None), None, 0)
        .unwrap();
    let mut bytes = encode_catalog(&quarantined);
    let lifecycle = bytes.len() - TRAILER_LEN - 4 - 1;
    bytes[lifecycle] = 2;
    let end = bytes.len() - 4;
    let crc = crc32c(&bytes[..end]);
    bytes[end..].copy_from_slice(&crc.to_le_bytes());
    assert_eq!(
        decode_catalog(&bytes, 10),
        Err(CatalogError::Corrupt(CorruptKind::InvalidValue))
    );
}

#[test]
fn the_store_never_writes_an_older_version_than_it_found() {
    let dir = TestDir::new();
    let versions = |dir: &std::path::Path| {
        let mut names: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "knrc"))
            .collect();
        names.sort();
        names
            .iter()
            .map(|path| std::fs::read(path).unwrap()[8])
            .collect::<Vec<_>>()
    };
    {
        let store = LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()).unwrap();
        assert_eq!(store.format_version(), 1);
        store.publish(&sample()).unwrap();
        assert_eq!(versions(&dir.0), [1]);
        store.publish(&cluster_sample()).unwrap();
        assert_eq!(store.format_version(), 2);
        // Even without cluster data, this directory stays in version 2.
        store.publish(&sample()).unwrap();
        assert_eq!(versions(&dir.0), [2]);
    }
    let store = LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()).unwrap();
    assert_eq!(store.format_version(), 1);
    assert_eq!(store.load(), Ok(sample()));
    assert_eq!(store.format_version(), 2);
    store.publish(&sample()).unwrap();
    assert_eq!(versions(&dir.0), [2]);
}

/// ADR 0053: a marked directory opens only for the rebuild, and the mark
/// survives until it is cleared.
#[test]
fn a_directory_marked_for_a_rebuild_opens_only_for_it() {
    let dir = TestDir::new();
    let options = LocalCatalogOptions::default;
    let store = LocalCatalogStore::open(&dir.0, options()).unwrap();
    store.publish(&sample()).unwrap();
    assert!(!store.is_marked_for_rebuild().unwrap());
    assert_eq!(
        LocalCatalogStore::open_for_rebuild(&dir.0, options()).err(),
        Some(CatalogError::Locked)
    );
    drop(store);
    let store = LocalCatalogStore::open_for_rebuild(&dir.0, options()).unwrap();
    store.mark_for_rebuild().unwrap();
    store.mark_for_rebuild().unwrap();
    assert!(store.is_marked_for_rebuild().unwrap());
    drop(store);
    assert_eq!(
        LocalCatalogStore::open(&dir.0, options()).err(),
        Some(CatalogError::AwaitingRepin)
    );
    assert!(
        crate::upgrade::prepare_data_dir(&dir.0, crate::upgrade::UpgradeOptions::default())
            .is_err()
    );
    let store = LocalCatalogStore::open_for_rebuild(&dir.0, options()).unwrap();
    assert_eq!(store.load().unwrap(), sample());
    store.clear_rebuild_mark().unwrap();
    store.clear_rebuild_mark().unwrap();
    drop(store);
    LocalCatalogStore::open(&dir.0, options()).unwrap();
}

#[test]
fn a_rebuild_never_creates_a_directory_nor_skips_a_format_upgrade() {
    let dir = TestDir::new();
    let missing = dir.0.join("missing");
    assert!(matches!(
        LocalCatalogStore::open_for_rebuild(&missing, LocalCatalogOptions::default()),
        Err(CatalogError::Io {
            kind: ErrorKind::NotFound,
            ..
        })
    ));
    assert!(!missing.exists());
    fs::create_dir_all(&dir.0).unwrap();
    fs::write(dir.0.join(crate::upgrade::MARKER_FILE), b"x").unwrap();
    assert_eq!(
        LocalCatalogStore::open_for_rebuild(&dir.0, LocalCatalogOptions::default()).err(),
        Some(CatalogError::UpgradeUnfinished)
    );
}
