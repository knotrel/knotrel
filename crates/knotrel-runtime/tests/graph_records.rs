//! Functional tests of graph records and paged listing (issue #155): records
//! are tenant-scoped like lookups, revisions advance only on change and
//! support compare-and-set, and pages never show another tenant's graphs,
//! the default graph or graphs being deleted. Functional checks only; no
//! performance claim.

use knotrel_runtime::{
    AdmissionLimits, GraphId, GraphRecord, GraphStatus, RecordError, RecordPatch, Runtime,
    RuntimeConfig, TenantId, UpdateError,
};

fn limits() -> AdmissionLimits {
    AdmissionLimits::new(4, 0, 0).unwrap()
}

fn tenant(name: &str) -> TenantId {
    TenantId::new(name).unwrap()
}

fn named(name: &str) -> RecordPatch {
    RecordPatch {
        name: Some(Some(name.into())),
        ..RecordPatch::default()
    }
}

#[test]
fn records_are_kept_and_updated_per_tenant() {
    let runtime: Runtime<()> = Runtime::new(RuntimeConfig::default());
    let acme = tenant("acme");
    let record = GraphRecord::new(42)
        .with_engine("compact-bfs")
        .unwrap()
        .with_mode("standalone")
        .unwrap()
        .with_patch(&named("billing"))
        .unwrap();
    let graph = runtime
        .create_with_record(&acme, limits(), record.clone(), ())
        .unwrap();
    assert_eq!(graph.record(), record);

    // Another tenant cannot see or change it.
    assert_eq!(
        runtime.update_record(&tenant("globex"), graph.id(), None, &named("x")),
        Err(UpdateError::NotFound)
    );

    // Compare-and-set on the revision.
    assert_eq!(
        runtime.update_record(&acme, graph.id(), Some(2), &named("ledger")),
        Err(UpdateError::RevisionMismatch)
    );
    let updated = runtime
        .update_record(&acme, graph.id(), Some(1), &named("ledger"))
        .unwrap();
    assert_eq!((updated.revision(), updated.name()), (2, Some("ledger")));
    // A no-op patch keeps the revision.
    let same = runtime
        .update_record(&acme, graph.id(), Some(2), &named("ledger"))
        .unwrap();
    assert_eq!(same.revision(), 2);

    // An invalid patch changes nothing.
    let mut reserved = RecordPatch::default();
    reserved
        .metadata
        .insert("knotrel.created_at".into(), Some("0".into()));
    assert_eq!(
        runtime.update_record(&acme, graph.id(), None, &reserved),
        Err(UpdateError::Invalid(RecordError::ReservedKey))
    );
    assert_eq!(graph.record().revision(), 2);
    assert_eq!(graph.record().created_at(), 42);
    assert_eq!(graph.record().engine(), Some("compact-bfs"));
    assert!(!UpdateError::RevisionMismatch.to_string().is_empty());
    assert!(
        UpdateError::Invalid(RecordError::Name)
            .to_string()
            .contains("name")
    );

    // A deleted graph's record is gone.
    let id = graph.id().clone();
    let _deletion = runtime.delete(&acme, &id).unwrap();
    assert_eq!(
        runtime.update_record(&acme, &id, None, &named("z")),
        Err(UpdateError::NotFound)
    );
}

#[test]
fn pages_are_scoped_ordered_and_complete() {
    let runtime: Runtime<()> = Runtime::new(RuntimeConfig::default());
    let acme = tenant("acme");
    runtime.create_default(limits(), ()).unwrap();
    let mut ids: Vec<GraphId> = (0..5)
        .map(|_| runtime.create(&acme, limits(), ()).unwrap().id().clone())
        .collect();
    ids.sort_unstable_by(|a, b| a.as_str().cmp(b.as_str()));
    runtime.create(&tenant("globex"), limits(), ()).unwrap();
    // The local default tenant's own graphs are listed, the default graph never.
    let local = runtime
        .create(&TenantId::local_default(), limits(), ())
        .unwrap();
    let local_page = runtime.list_page(&TenantId::local_default(), None, 10);
    assert_eq!(local_page.entries.len(), 1);
    assert_eq!(&local_page.entries[0].id, local.id());

    let mut seen = Vec::new();
    let mut after = None;
    loop {
        let page = runtime.list_page(&acme, after.as_ref(), 2);
        assert!(page.entries.len() <= 2);
        seen.extend(page.entries.iter().map(|entry| entry.id.clone()));
        assert!(
            page.entries
                .iter()
                .all(|entry| entry.status == GraphStatus::Active)
        );
        match page.next_after {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    assert_eq!(seen, ids);

    // A graph being deleted disappears from pages at once.
    let _deletion = runtime.delete(&acme, &ids[0]).unwrap();
    let page = runtime.list_page(&acme, None, 10);
    assert_eq!(page.entries.len(), 4);
    assert!(page.next_after.is_none());
    // `after` need not exist.
    let page = runtime.list_page(&acme, Some(&ids[0]), 10);
    assert_eq!(page.entries.len(), 4);
    assert!(
        runtime
            .list_page(&tenant("nobody"), None, 10)
            .entries
            .is_empty()
    );
}

#[test]
fn deletion_can_require_a_revision() {
    let runtime: Runtime<()> = Runtime::new(RuntimeConfig::default());
    let acme = tenant("acme");
    let id = runtime.create(&acme, limits(), ()).unwrap().id().clone();
    runtime
        .update_record(&acme, &id, None, &named("v2"))
        .unwrap();
    assert_eq!(
        runtime.delete_at_revision(&acme, &id, 1).unwrap_err(),
        knotrel_runtime::DeleteError::RevisionMismatch
    );
    assert!(runtime.get(&acme, &id).is_ok(), "nothing was deleted");
    assert_eq!(
        runtime
            .delete_at_revision(&tenant("globex"), &id, 2)
            .unwrap_err(),
        knotrel_runtime::DeleteError::NotFound
    );
    assert_eq!(
        knotrel_runtime::DeleteError::NotFound.to_string(),
        "graph not found"
    );
    let deletion = runtime.delete_at_revision(&acme, &id, 2).unwrap();
    assert!(deletion.is_drained());
    assert!(runtime.get(&acme, &id).is_err());
    assert!(
        !knotrel_runtime::DeleteError::RevisionMismatch
            .to_string()
            .is_empty()
    );
}
