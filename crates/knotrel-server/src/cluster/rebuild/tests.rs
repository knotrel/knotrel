//! `inventory` and `repin` on the data directories of stopped nodes: what
//! an inventory says of each kind of copy, every refusal of a repin, and
//! each command completed after an interruption at each of its steps. The
//! whole procedure on a real etcd is in `cluster::layout2_etcd_tests`.

use std::sync::Arc;

use knotrel_cluster::MemoryControlPlane;
use serde_json::json;

use super::*;
use crate::migration::destination::crash_tests::{
    Step, commit_image, destination, patient_source, run_until,
};
use crate::migration::test_support::{Process, TempDir, create, fed, link, node_built, post_json};

const OLD: u64 = 0xa1;
const NEW: u64 = 0xb2;

fn cluster(id: u64) -> EtcdClusterId {
    EtcdClusterId::new(id).unwrap()
}

/// Runs `cluster <args>` on `dir` as node n1.
async fn command(dir: &TempDir, args: &[&str]) -> Done {
    let root = dir.0.display().to_string();
    let env = |name: &str| match name {
        "KNOTREL_DATA_DIR" => Some(root.clone()),
        "KNOTREL_CLUSTER_NODE_ID" => Some("n1".to_owned()),
        _ => None,
    };
    let args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
    run(&args, &env).await.expect("a command of this module")
}

fn open(dir: &TempDir) -> Node {
    let root = dir.0.display().to_string();
    Node::open(&|name| match name {
        "KNOTREL_DATA_DIR" => Some(root.clone()),
        "KNOTREL_CLUSTER_NODE_ID" => Some("n1".to_owned()),
        _ => None,
    })
    .unwrap()
}

fn says(done: &Done, text: &str) {
    let error = done.as_ref().expect_err("a refusal").to_string();
    assert!(error.contains(text), "{error}");
}

/// Records `dir`'s etcd cluster, as a started node does.
fn pin(dir: &TempDir, id: u64) {
    let store = LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()).unwrap();
    let catalog = store.load().unwrap();
    let mut catalog =
        Catalog::from_parts(catalog.graphs().cloned(), catalog.creations().to_vec()).unwrap();
    catalog.set_etcd_cluster_id(id).unwrap();
    store.publish(&catalog).unwrap();
}

/// Takes the inventory of `dir` into the file `name` beside it.
async fn inventoried(dir: &TempDir, name: &str) -> NodeInventory {
    let file = dir.0.with_extension(name);
    command(dir, &["inventory", "--out", file.to_str().unwrap()])
        .await
        .unwrap();
    let text = std::fs::read_to_string(&file).unwrap();
    std::fs::remove_file(&file).unwrap();
    NodeInventory::parse(&text).unwrap()
}

fn copy_of<'a>(inventory: &'a NodeInventory, id: &str) -> &'a InventoryCopy {
    inventory
        .copies
        .iter()
        .find(|copy| copy.graph.as_str() == id)
        .unwrap()
}

fn position_of(inventory: &NodeInventory, id: &str) -> CopyPosition {
    match &copy_of(inventory, id).content {
        CopyContent::Verified(position) => *position,
        other => panic!("{id}: {other:?}"),
    }
}

/// The catalog entry a rebuild writes for the copy of `id`.
fn entry(inventory: &NodeInventory, id: &str, epoch: u64) -> CatalogEntry {
    let copy = copy_of(inventory, id);
    CatalogEntry {
        graph: copy.graph.clone(),
        tenant: copy.tenant.clone(),
        record: copy.record.clone(),
        owner: inventory.node.clone(),
        epoch: Epoch::new(epoch),
        state: knotrel_cluster::GraphState::Active,
        created_at_ms: copy.created_at_ms,
        replica_set: None,
    }
}

fn rebuilt(inventory: &NodeInventory, owned: Vec<CatalogEntry>) -> CatalogRebuild {
    CatalogRebuild {
        old_cluster: cluster(OLD),
        finished: true,
        inventory: Some(inventory.digest()),
        owned,
    }
}

/// Every file under `dir` with its bytes, except the mark and the lock.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut left = vec![dir.to_owned()];
    while let Some(next) = left.pop() {
        for entry in std::fs::read_dir(next).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if path.is_dir() {
                left.push(path);
            } else if !name.contains("lock") && name != "catalog-rebuild.mark" {
                found.insert(path.clone(), std::fs::read(&path).unwrap());
            }
        }
    }
    found
}

/// The lifecycle and stamp of `id` in the local catalog of `dir`.
fn recorded(dir: &TempDir, id: &str) -> Option<(GraphLifecycle, Option<OwnershipStamp>)> {
    let catalog = open(dir).catalog().unwrap();
    let graph = catalog.graph(id)?;
    Some((graph.lifecycle, graph.ownership.clone()))
}

fn stamp(epoch: u64) -> Option<OwnershipStamp> {
    Some(OwnershipStamp {
        node: "n1".into(),
        epoch,
    })
}

/// A stopped node n1, pinned to etcd cluster [`OLD`], with a durable graph
/// of two edges and a `source_managed` one with a snapshot.
async fn stopped() -> (Arc<TempDir>, String, String) {
    let plane = MemoryControlPlane::new();
    let mut n1 = Process::start(&plane, "n1", destination).await;
    let durable = create(n1.node(), json!({"mode": "durable", "name": "orders"})).await;
    link(n1.node(), &durable, 0).await;
    link(n1.node(), &durable, 5).await;
    let managed = fed(n1.node(), 2).await;
    let snapshots = format!("/v1/graphs/{managed}/snapshots");
    let (status, body) = post_json(&n1.node().app, &snapshots, json!({})).await;
    assert!(status.is_success(), "{body}");
    n1.crash().await;
    let dir = n1.dir();
    pin(&dir, OLD);
    (dir, durable, managed)
}

#[tokio::test(flavor = "multi_thread")]
async fn an_inventory_describes_every_copy_and_keeps_the_server_out() {
    let (dir, durable, managed) = stopped().await;
    let before = files(&dir.0);
    let inventory = inventoried(&dir, "a").await;
    assert_eq!(files(&dir.0), before, "no graph changes");
    assert_eq!(inventory.node.as_str(), "n1");
    assert_eq!(inventory.etcd_cluster, Some(cluster(OLD)));
    assert_eq!(inventory.copies.len(), 2);
    for id in [&durable, &managed] {
        let copy = copy_of(&inventory, id);
        assert_eq!(copy.state, InventoryState::Active);
        let claim = copy.claim.as_ref().unwrap();
        assert_eq!((claim.0.as_str(), claim.1.get()), ("n1", 1));
    }
    assert_eq!(
        position_of(&inventory, &durable),
        CopyPosition {
            generation: 0,
            position: 2
        }
    );
    let managed_at = position_of(&inventory, &managed);
    assert!(
        managed_at.generation > 0 && managed_at.position > 0,
        "{managed_at:?}"
    );
    let record = super::super::decode_record(&copy_of(&inventory, &durable).record).unwrap();
    assert_eq!(record.record.name(), Some("orders"));
    // The same command again gives the same inventory; no server starts.
    assert_eq!(inventoried(&dir, "a").await, inventory);
    let started = crate::ServerConfig::default().with_data_dir(&dir.0);
    let refusal = started.expect_err("refused").to_string();
    assert!(refusal.contains("repin"), "{refusal}");
    // Given up, the server starts again.
    let cancelled = command(&dir, &["inventory", "--cancel"]).await.unwrap();
    assert!(cancelled.contains("was_marked: true"), "{cancelled}");
    crate::ServerConfig::default()
        .with_storage_format_upgrade(true)
        .with_data_dir(&dir.0)
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_interrupted_inventory_is_completed_by_the_same_command() {
    let (dir, ..) = stopped().await;
    let file = dir.0.with_extension("out");
    let args = ["inventory", "--out", file.to_str().unwrap()];
    // Stopped after the mark; then while writing the file.
    open(&dir).store.mark_for_rebuild().unwrap();
    std::fs::write(dir.0.with_extension("out.tmp"), "half").unwrap();
    let first = command(&dir, &args).await.unwrap();
    assert!(!dir.0.with_extension("out.tmp").exists());
    // Stopped after the file, before its answer.
    assert_eq!(command(&dir, &args).await.unwrap(), first);
    // Another file is never replaced.
    std::fs::write(&file, "mine").unwrap();
    says(&command(&dir, &args).await, "never replaces a file");
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "mine");
    std::fs::remove_file(&file).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn damaged_copies_are_unusable_and_say_why() {
    let (dir, durable, managed) = stopped().await;
    let layout = DataLayout::new(&dir.0);
    let dirs = |id: &str| layout.graph(&GraphId::parse(id).unwrap());
    // The snapshot's bytes changed; the log is gone.
    for entry in std::fs::read_dir(dirs(&managed).snapshots).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "knrs") {
            let mut bytes = std::fs::read(&path).unwrap();
            let middle = bytes.len() / 2;
            bytes[middle] ^= 1;
            std::fs::write(&path, bytes).unwrap();
        }
    }
    std::fs::remove_dir_all(dirs(&durable).wal).unwrap();
    let inventory = inventoried(&dir, "damaged").await;
    for id in [&durable, &managed] {
        let content = &copy_of(&inventory, id).content;
        let CopyContent::Unusable(why) = content else {
            panic!("{id}: {content:?}");
        };
        assert!(!why.is_empty() && !why.contains('/'), "{why}");
    }
    assert!(!dirs(&durable).wal.exists(), "nothing is created");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repin_publishes_once_and_is_completed_by_the_same_command() {
    let (dir, durable, managed) = stopped().await;
    let inventory = inventoried(&dir, "repin").await;
    let rebuild = rebuilt(&inventory, vec![entry(&inventory, &durable, 4)]);
    let apply = |yes| apply_repin(&open(&dir), cluster(NEW), Some(rebuild.clone()), yes);
    let before = files(&dir.0);
    let plan = apply(false).unwrap();
    assert!(plan.contains("dry_run: true"), "{plan}");
    assert!(plan.contains(&format!("active: {durable}")), "{plan}");
    assert!(plan.contains(&format!("quarantined: {managed}")), "{plan}");
    assert_eq!(files(&dir.0), before, "a dry run writes nothing");
    apply(true).unwrap();
    let check = || {
        assert_eq!(
            recorded(&dir, &durable),
            Some((GraphLifecycle::Active, stamp(4)))
        );
        assert_eq!(
            recorded(&dir, &managed),
            Some((GraphLifecycle::Quarantined, stamp(1)))
        );
        let node = open(&dir);
        assert_eq!(node.catalog().unwrap().etcd_cluster_id(), Some(NEW));
        assert!(!node.store.is_marked_for_rebuild().unwrap());
    };
    check();
    // Stopped after the publication, before the mark went: the directory
    // keeps every server out until the same command completes.
    open(&dir).store.mark_for_rebuild().unwrap();
    assert!(
        crate::ServerConfig::default()
            .with_data_dir(&dir.0)
            .is_err()
    );
    let again = apply(true).unwrap();
    assert!(again.contains("already_repinned: true"), "{again}");
    check();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repin_refuses_what_the_rebuild_did_not_see() {
    let (dir, durable, _) = stopped().await;
    let inventory = inventoried(&dir, "refusals").await;
    let good = rebuilt(&inventory, vec![entry(&inventory, &durable, 1)]);
    let before = files(&dir.0);
    let apply = |rebuild| apply_repin(&open(&dir), cluster(NEW), rebuild, true);
    says(&apply(None), "holds no rebuilt catalog");
    let changed = |change: fn(&mut CatalogRebuild)| {
        let mut rebuild = good.clone();
        change(&mut rebuild);
        apply(Some(rebuild))
    };
    says(&changed(|r| r.finished = false), "not finished");
    says(&changed(|r| r.inventory = None), "without an inventory");
    says(
        &changed(|r| r.old_cluster = cluster(0xc3)),
        "belongs to etcd cluster",
    );
    says(
        &changed(|r| r.inventory = Some("0".repeat(64))),
        "changed after the inventory",
    );
    says(
        &changed(|r| r.owned[0].graph = knotrel_cluster::GraphId::new("other").unwrap()),
        "does not hold",
    );
    assert_eq!(files(&dir.0), before);
    assert!(open(&dir).store.is_marked_for_rebuild().unwrap());
    // A server that ran in between changed the directory.
    command(&dir, &["inventory", "--cancel"]).await.unwrap();
    {
        let store = LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()).unwrap();
        let mut graphs: Vec<_> = store.load().unwrap().graphs().cloned().collect();
        graphs[0].ownership.as_mut().unwrap().epoch += 1;
        let mut catalog = Catalog::from_parts(graphs, Vec::new()).unwrap();
        catalog.set_etcd_cluster_id(OLD).unwrap();
        store.publish(&catalog).unwrap();
    }
    says(&apply(Some(good.clone())), "changed after the inventory");
}

/// Copies that moves left on their destination: an incomplete one is
/// unusable; a published one, durable or an image, can be chosen, and a
/// repin installs it, also after it stopped between the files and the
/// publication.
#[tokio::test(flavor = "multi_thread")]
async fn copies_of_unfinished_moves_are_listed_and_installed_when_chosen() {
    let plane = MemoryControlPlane::new();
    let n0 = node_built(&plane, "n0", patient_source()).await;
    let mut n1 = Process::start(&plane, "n1", destination).await;
    let mut ids = Vec::new();
    for stop in [Step::Copied, Step::Published] {
        let id = create(&n0, json!({"mode": "durable"})).await;
        link(&n0, &id, 0).await;
        run_until(n1.node(), &id, stop).await;
        ids.push(id);
    }
    let image = fed(&n0, 1).await;
    commit_image(n1.node(), &image, false).await;
    n1.crash().await;
    let dir = n1.dir();
    pin(&dir, OLD);
    let (incomplete, published) = (&ids[0], &ids[1]);

    let inventory = inventoried(&dir, "moves").await;
    assert_eq!(inventory.copies.len(), 3);
    for copy in &inventory.copies {
        assert_eq!((copy.state, &copy.claim), (InventoryState::Moving, &None));
    }
    assert_eq!(
        copy_of(&inventory, incomplete).content,
        CopyContent::Unusable("the copy is incomplete".into())
    );
    assert_eq!(position_of(&inventory, published).position, 1);
    position_of(&inventory, &image);

    let owned = vec![
        entry(&inventory, published, 2),
        entry(&inventory, &image, 3),
    ];
    // Stopped after some files were linked: they are replaced.
    link_files_of(&open(&dir), published);
    let rebuild = rebuilt(&inventory, owned);
    apply_repin(&open(&dir), cluster(NEW), Some(rebuild), true).unwrap();
    assert_eq!(
        recorded(&dir, published),
        Some((GraphLifecycle::Active, stamp(2)))
    );
    assert_eq!(
        recorded(&dir, &image),
        Some((GraphLifecycle::Active, stamp(3)))
    );
    assert_eq!(recorded(&dir, incomplete), None);
    // The installed graphs verify at the same positions.
    let node = open(&dir);
    let after = take(&node, &node.catalog().unwrap()).unwrap();
    for id in [published, &image] {
        assert_eq!(position_of(&after, id), position_of(&inventory, id));
    }
}

fn link_files_of(node: &Node, id: &str) {
    super::link(node, &GraphId::parse(id).unwrap()).unwrap();
}

#[tokio::test]
async fn wrong_command_lines_and_settings_are_refused() {
    let dir = TempDir::new("rebuild-usage");
    says(
        &command(&dir, &["inventory", "--cancel"]).await,
        "not found",
    );
    assert!(!dir.0.exists(), "a missing directory is not created");
    std::fs::create_dir_all(&dir.0).unwrap();
    for args in [
        &["inventory"][..],
        &["inventory", "--out"],
        &["repin"],
        &["repin", "b2"],
        &["repin", "zz", "--yes"],
        &["repin", "0", "--yes"],
    ] {
        let error = command(&dir, args).await.unwrap_err();
        assert_eq!(error.kind(), OperatorErrorKind::Usage, "{args:?}: {error}");
    }
    says(
        &command(&dir, &["repin", "b2", "--yes"]).await,
        "KNOTREL_CLUSTER_ETCD_AUTH must be password",
    );
    let unset = run(&["inventory".into(), "--cancel".into()], &|_| None).await;
    says(&unset.unwrap(), "KNOTREL_DATA_DIR is not set");
    assert!(run(&["init".into()], &|_| None).await.is_none());
    assert!(run(&[], &|_| None).await.is_none());
    // A running server's directory.
    let _held = LocalCatalogStore::open(&dir.0, LocalCatalogOptions::default()).unwrap();
    says(
        &command(&dir, &["inventory", "--cancel"]).await,
        "stop the server first",
    );
}
