use std::io::ErrorKind;

use super::*;

const DIGEST: [u8; 4] = [1, 2, 3, 4];

fn graph(id: &str, tenant: Option<&str>) -> CatalogGraph {
    CatalogGraph {
        graph_id: id.into(),
        tenant_id: tenant.map(Into::into),
        created_at_ms: 5,
        revision: 1,
        engine: "compact-bfs".into(),
        authority: "knotrel".into(),
        persistence: "wal".into(),
        residency: "resident".into(),
        ..CatalogGraph::default()
    }
}

fn entry(id: &str, tenant: Option<&str>, key: &str, at: u64) -> CreationEntry {
    CreationEntry {
        tenant_id: tenant.map(Into::into),
        key: key.into(),
        request_digest: DIGEST.to_vec(),
        graph_id: id.into(),
        created_at_ms: at,
    }
}

#[test]
fn graph_validation() {
    assert_eq!(graph("g", None).validate(), Ok(()));
    let cases: [fn(&mut CatalogGraph); 8] = [
        |g| g.graph_id.clear(),
        |g| g.tenant_id = Some(String::new()),
        |g| g.engine = "Compact".into(),
        |g| g.residency.clear(),
        |g| g.name = Some("n".repeat(MAX_TEXT_BYTES + 1)),
        |g| {
            g.metadata.insert(String::new(), "v".into());
        },
        |g| {
            g.metadata
                .insert("k".repeat(MAX_METADATA_KEY_BYTES + 1), "v".into());
        },
        |g| {
            for n in 0..=MAX_METADATA_ENTRIES {
                g.metadata.insert(format!("k{n}"), "v".into());
            }
        },
    ];
    for case in cases {
        let mut g = graph("g", None);
        case(&mut g);
        assert!(
            matches!(g.validate(), Err(CatalogError::Invalid(_))),
            "{g:?}"
        );
    }
}

#[test]
fn entry_validation_and_window() {
    let e = entry("g", Some("t"), "k", 1_000);
    assert_eq!(e.validate(), Ok(()));
    assert!(e.is_live(0), "a clock that went back keeps the entry");
    assert!(e.is_live(1_000 + CREATION_WINDOW_MS - 1));
    assert!(!e.is_live(1_000 + CREATION_WINDOW_MS));
    assert!(entry("g", None, "k", u64::MAX).is_live(u64::MAX - 1));
    let mut bad = e.clone();
    bad.key = "k".repeat(MAX_CREATION_KEY_BYTES + 1);
    assert!(bad.validate().is_err());
    bad = e.clone();
    bad.request_digest.clear();
    assert!(bad.validate().is_err());
    bad = e;
    bad.graph_id.clear();
    assert!(bad.validate().is_err());
}

#[test]
fn creation_replay_reuse_and_deletion() {
    let mut catalog = Catalog::new();
    let now = 10;
    catalog
        .create_graph(
            graph("g1", Some("t")),
            Some(entry("g1", Some("t"), "k", now)),
            now,
        )
        .unwrap();
    assert_eq!(
        catalog.decide_creation(Some("t"), "k", &DIGEST, now),
        CreationDecision::Replay {
            graph_id: "g1".into()
        }
    );
    assert_eq!(
        catalog.decide_creation(Some("t"), "k", &[0], now),
        CreationDecision::Reused {
            graph_id: "g1".into()
        }
    );
    // Keys are per tenant; the local default tenant is distinct.
    assert_eq!(
        catalog.decide_creation(Some("u"), "k", &DIGEST, now),
        CreationDecision::New
    );
    assert_eq!(
        catalog.decide_creation(None, "k", &DIGEST, now),
        CreationDecision::New
    );
    // A refused creation changes nothing.
    let before = catalog.clone();
    assert_eq!(
        catalog.create_graph(
            graph("g2", Some("t")),
            Some(entry("g2", Some("t"), "k", now)),
            now
        ),
        Err(CatalogError::CreationRefused(CreationDecision::Replay {
            graph_id: "g1".into()
        }))
    );
    assert_eq!(
        catalog.create_graph(graph("g1", None), None, now),
        Err(CatalogError::DuplicateGraph("g1".into()))
    );
    assert!(matches!(
        catalog.create_graph(
            graph("g3", Some("t")),
            Some(entry("g9", Some("t"), "x", now)),
            now
        ),
        Err(CatalogError::Invalid(_))
    ));
    assert_eq!(catalog, before);

    // Deletion: mark, then remove; the creation entry stays.
    assert!(matches!(
        catalog.remove_graph("g1"),
        Err(CatalogError::Invalid(_))
    ));
    catalog.mark_deleting("g1").unwrap();
    catalog.mark_deleting("g1").unwrap();
    assert_eq!(
        catalog.decide_creation(Some("t"), "k", &DIGEST, now),
        CreationDecision::Deleted {
            graph_id: "g1".into()
        }
    );
    assert_eq!(
        catalog.update_graph(graph("g1", Some("t"))),
        Err(CatalogError::GraphDeleting("g1".into()))
    );
    assert_eq!(catalog.remove_graph("g1").unwrap().graph_id, "g1");
    assert!(catalog.is_empty());
    assert_eq!(
        catalog.decide_creation(Some("t"), "k", &DIGEST, now),
        CreationDecision::Deleted {
            graph_id: "g1".into()
        }
    );
    assert_eq!(
        catalog.remove_graph("g1"),
        Err(CatalogError::UnknownGraph("g1".into()))
    );
    assert_eq!(
        catalog.mark_deleting("g1"),
        Err(CatalogError::UnknownGraph("g1".into()))
    );
    // After expiry the key is new again.
    assert_eq!(
        catalog.decide_creation(Some("t"), "k", &DIGEST, now + CREATION_WINDOW_MS),
        CreationDecision::New
    );
}

/// Recovery check R5 at the catalog level: a full window refuses a new key,
/// keeps serving retries, and frees a slot only when the oldest entry
/// expires.
#[test]
fn full_window_refuses_new_keys_without_eviction() {
    let mut catalog = Catalog::new();
    for n in 0..MAX_CREATION_ENTRIES_PER_TENANT as u64 {
        let id = format!("g{n}");
        catalog
            .create_graph(
                graph(&id, Some("t")),
                Some(entry(&id, Some("t"), &format!("k{n}"), n)),
                n,
            )
            .unwrap();
    }
    let now = MAX_CREATION_ENTRIES_PER_TENANT as u64;
    assert_eq!(
        catalog.decide_creation(Some("t"), "new", &DIGEST, now),
        CreationDecision::WindowFull
    );
    let before = catalog.clone();
    assert_eq!(
        catalog.create_graph(
            graph("gx", Some("t")),
            Some(entry("gx", Some("t"), "new", now)),
            now
        ),
        Err(CatalogError::CreationRefused(CreationDecision::WindowFull))
    );
    assert_eq!(catalog, before);
    // A creation without a key is not limited.
    catalog
        .create_graph(graph("free", Some("t")), None, now)
        .unwrap();
    // A retry of a present key still works.
    assert_eq!(
        catalog.decide_creation(Some("t"), "k0", &DIGEST, now),
        CreationDecision::Replay {
            graph_id: "g0".into()
        }
    );
    // The oldest entry (created at 0) expires first and frees one slot.
    let later = CREATION_WINDOW_MS;
    catalog
        .create_graph(
            graph("gy", Some("t")),
            Some(entry("gy", Some("t"), "new", later)),
            later,
        )
        .unwrap();
    assert_eq!(catalog.creations().len(), MAX_CREATION_ENTRIES_PER_TENANT);
    assert!(catalog.creations().iter().all(|e| e.key != "k0"));
    assert_eq!(
        catalog.decide_creation(Some("t"), "other", &DIGEST, later),
        CreationDecision::WindowFull
    );
}

#[test]
fn update_and_from_parts() {
    let mut catalog = Catalog::new();
    catalog.create_graph(graph("b", None), None, 0).unwrap();
    catalog.create_graph(graph("a", None), None, 0).unwrap();
    let mut updated = graph("a", None);
    updated.revision = 2;
    updated.name = Some("renamed".into());
    catalog.update_graph(updated.clone()).unwrap();
    assert_eq!(catalog.graph("a"), Some(&updated));
    assert_eq!(
        catalog.update_graph(graph("zz", None)),
        Err(CatalogError::UnknownGraph("zz".into()))
    );
    let mut deleting = graph("a", None);
    deleting.lifecycle = GraphLifecycle::Deleting;
    assert!(catalog.update_graph(deleting).is_err());
    let ids: Vec<&str> = catalog.graphs().map(|g| g.graph_id.as_str()).collect();
    assert_eq!(ids, ["a", "b"]);
    assert_eq!(catalog.len(), 2);

    let rebuilt =
        Catalog::from_parts(catalog.graphs().cloned(), [entry("a", None, "k", 1)]).unwrap();
    assert_eq!(rebuilt.len(), 2);
    assert_eq!(
        Catalog::from_parts([graph("a", None), graph("a", None)], []),
        Err(CatalogError::DuplicateGraph("a".into()))
    );
    assert!(Catalog::from_parts([], [entry("a", None, "k", 1), entry("b", None, "k", 2)]).is_err());
    assert!(Catalog::from_parts([graph("", None)], []).is_err());
}

#[test]
fn memory_store_keeps_the_previous_catalog_on_failure() {
    let store = MemoryCatalogStore::new();
    let mut catalog = Catalog::new();
    catalog.create_graph(graph("a", None), None, 0).unwrap();
    store.publish(&catalog).unwrap();
    catalog.mark_deleting("a").unwrap();
    store.fail_next_publish(ErrorKind::StorageFull);
    assert!(matches!(
        store.publish(&catalog),
        Err(CatalogError::Io { .. })
    ));
    assert_eq!(
        store.load().unwrap().graph("a").unwrap().lifecycle,
        GraphLifecycle::Active
    );
    store.publish(&catalog).unwrap();
    assert_eq!(store.publications(), 2);
    assert_eq!(store.load().unwrap(), catalog);
}

#[test]
fn every_error_has_a_distinct_message() {
    let errors = [
        CatalogError::Locked,
        CatalogError::Io {
            op: IoOp::Rename,
            kind: ErrorKind::StorageFull,
        },
        CatalogError::Corrupt(CorruptKind::Checksum),
        CatalogError::UnsupportedVersion { found: 3 },
        CatalogError::LimitExceeded { limit: 1, found: 2 },
        CatalogError::Invalid("x".into()),
        CatalogError::DuplicateGraph("g".into()),
        CatalogError::UnknownGraph("g".into()),
        CatalogError::GraphDeleting("g".into()),
        CatalogError::GraphQuarantined("g".into()),
        CatalogError::CreationRefused(CreationDecision::WindowFull),
    ];
    let messages: std::collections::BTreeSet<String> =
        errors.iter().map(ToString::to_string).collect();
    assert_eq!(messages.len(), errors.len());
}

fn stamp(node: &str, epoch: u64) -> OwnershipStamp {
    OwnershipStamp {
        node: node.into(),
        epoch,
    }
}

#[test]
fn ownership_stamps_and_quarantine_follow_the_lifecycle() {
    let mut catalog = Catalog::new();
    catalog.create_graph(graph("ga", None), None, 0).unwrap();
    catalog.create_graph(graph("gb", None), None, 0).unwrap();
    assert_eq!(catalog.required_version(), CATALOG_FORMAT_VERSION);

    // A stamp needs version 2; an invalid one is refused.
    for invalid in [
        stamp("", 1),
        stamp("n1", 0),
        stamp(&"n".repeat(MAX_TEXT_BYTES + 1), 1),
    ] {
        assert!(matches!(
            catalog.set_ownership("ga", invalid),
            Err(CatalogError::Invalid(_))
        ));
    }
    assert_eq!(
        catalog.set_ownership("gx", stamp("n1", 1)),
        Err(CatalogError::UnknownGraph("gx".into()))
    );
    catalog.set_ownership("ga", stamp("n1", 3)).unwrap();
    assert_eq!(catalog.graph("ga").unwrap().ownership, Some(stamp("n1", 3)));
    assert!(catalog.graph("ga").unwrap().needs_cluster_format());
    assert_eq!(catalog.required_version(), CLUSTER_CATALOG_FORMAT_VERSION);

    // A quarantined graph takes no record update and no stamp, only a
    // deletion; quarantining it again changes nothing.
    catalog.quarantine("gb").unwrap();
    catalog.quarantine("gb").unwrap();
    assert_eq!(
        catalog.graph("gb").unwrap().lifecycle,
        GraphLifecycle::Quarantined
    );
    assert!(catalog.graph("gb").unwrap().needs_cluster_format());
    assert_eq!(
        catalog.set_ownership("gb", stamp("n1", 4)),
        Err(CatalogError::GraphQuarantined("gb".into()))
    );
    let mut quarantined = graph("ga", None);
    quarantined.lifecycle = GraphLifecycle::Quarantined;
    assert_eq!(
        catalog.update_graph(quarantined),
        Err(CatalogError::GraphQuarantined("ga".into()))
    );
    assert_eq!(
        catalog.quarantine("gx"),
        Err(CatalogError::UnknownGraph("gx".into()))
    );
    catalog.mark_deleting("gb").unwrap();
    assert_eq!(
        catalog.quarantine("gb"),
        Err(CatalogError::GraphDeleting("gb".into()))
    );
    catalog.remove_graph("gb").unwrap();
    assert_eq!(
        catalog.decide_creation(None, "k", &DIGEST, 0),
        CreationDecision::New
    );
}
