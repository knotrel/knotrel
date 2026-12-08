//! What a restarted node finds to recover, and the rounds that meet a
//! control plane that fails. The crashes themselves are in the
//! destination's crash tests.

use knotrel_cluster::{
    ClusterNodeId, ControlPlane, ControlPlaneError, CutoverBound, CutoverPosition, DestinationMove,
    MemoryControlPlane, SourceMove,
};
use serde_json::json;

use super::*;
use crate::migration::test_support::*;
use crate::migration::transfer::{copy_dir, intent_file};
use crate::scripted_plane::ScriptedPlane;

fn graphs(node: &Node) -> Graphs {
    Graphs::new(&node.config)
}

fn root(node: &Node) -> std::path::PathBuf {
    let persistence = node.config.persistence().unwrap();
    persistence.catalog().layout().root().to_owned()
}

fn graph(id: &str) -> knotrel_cluster::GraphId {
    knotrel_cluster::GraphId::new(id).unwrap()
}

/// Writes the intent file of a move of `id` to `node`.
fn intent(node: &Node, id: &str) {
    let file = intent_file(&root(node), id);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(file, b"").unwrap();
}

/// Opens a move of `id` from n0 to n1, with its intent file, and commits it
/// by hand: no copy exists.
async fn committed(n0: &Node, n1: &Node, id: &str) -> DestinationMove {
    let (mut dest, _) = begin(n1, id).await;
    intent(n1, id);
    let n0_id = ClusterNodeId::new("n0").unwrap();
    let now = n0.cluster().now();
    let record = dest.record().clone();
    let mut source = SourceMove::suspend(record, &n0_id, CutoverBound::default(), now).unwrap();
    let position = CutoverPosition(0);
    source
        .enter_cutover(&n0.client, position, now)
        .await
        .unwrap();
    dest.observe(&n1.client).await.unwrap();
    dest.commit(&n1.client, position).await.unwrap();
    dest
}

#[test]
fn a_node_without_a_data_directory_has_nothing_to_recover() {
    let config = crate::ServerConfig::default();
    assert!(Recovery::scan(&Graphs::new(&config)).is_done());
}

#[tokio::test]
async fn a_scan_finds_local_graphs_and_moves_by_their_files() {
    let plane = MemoryControlPlane::new();
    let n1 = node(&plane, "n1").await;
    let local = create(&n1, json!({"mode": "durable"})).await;
    let (moving, copied) = (
        "g_01234567-89ab-4def-8123-456789abcdef",
        "g_11234567-89ab-4def-8123-456789abcdef",
    );
    intent(&n1, moving);
    std::fs::create_dir_all(copy_dir(&root(&n1), copied)).unwrap();
    // Other names are not moves.
    std::fs::write(intent_file(&root(&n1), "notes"), b"").unwrap();
    std::fs::write(copy_dir(&root(&n1), "notes.txt"), b"").unwrap();
    let recovery = Recovery::scan(&graphs(&n1));
    let sources: Vec<&str> = recovery
        .sources
        .iter()
        .map(|(id, ..)| id.as_str())
        .collect();
    assert_eq!(sources, [local.as_str()]);
    let destinations: Vec<&str> = recovery.destinations.iter().map(String::as_str).collect();
    assert_eq!(destinations, [moving, copied]);
    assert!(!recovery.is_done());
}

#[tokio::test]
async fn a_round_tries_again_what_it_cannot_read() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let moving = create(&n0, json!({"mode": "durable"})).await;
    create(&n1, json!({"mode": "durable"})).await;
    begin(&n1, &moving).await;
    intent(&n1, &moving);
    let graphs = graphs(&n1);
    let mut recovery = Recovery::scan(&graphs);
    n1.client.set_reachable(false);
    assert!(!recovery.round(&n1.service, &graphs).await);
    assert_eq!(
        (recovery.sources.len(), recovery.destinations.len()),
        (1, 1)
    );
    n1.client.set_reachable(true);
    assert!(recovery.round(&n1.service, &graphs).await);
    // The move that did not commit is aborted and forgotten.
    assert!(n1.client.migration(graph(&moving)).await.unwrap().is_none());
    assert!(!intent_file(&root(&n1), &moving).exists());
}

#[tokio::test]
async fn only_a_committed_move_deletes_a_quarantined_copy_at_restart() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let tenant = knotrel_runtime::TenantId::local_default();
    let (moved, unlisted, copying) = (
        create(&n0, json!({"mode": "durable"})).await,
        create(&n0, json!({"mode": "durable"})).await,
        create(&n0, json!({"mode": "durable"})).await,
    );
    let mut dest = committed(&n0, &n1, &moved).await;
    begin(&n1, &copying).await;
    for id in [&moved, &unlisted, &copying] {
        n0.cluster().quarantine_durably(&tenant, id).await;
    }
    let kept = |id: &str| {
        n0.cluster()
            .data_dir()
            .catalog()
            .snapshot()
            .graph(id)
            .is_some()
    };
    let graphs = graphs(&n0);
    let mut recovery = Recovery::scan(&graphs);
    // Quarantined copies are read as sources only, never adopted.
    assert_eq!((recovery.sources.len(), recovery.adoptions.len()), (3, 0));
    n0.client.set_reachable(false);
    assert!(!recovery.round(&n0.service, &graphs).await);
    assert_eq!(recovery.sources.len(), 3);
    n0.client.set_reachable(true);
    assert!(recovery.round(&n0.service, &graphs).await);
    // The commit names this node as the source: its copy is deleted once
    // the destination claimed the graph, not before.
    assert!(kept(&moved));
    let mut claimed = None;
    for _ in 0..500 {
        claimed = n1.cluster().take_over(&tenant, &mut dest).await.unwrap();
        if claimed.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(claimed, Some(knotrel_cluster::Epoch::new(2)));
    eventually(async || !kept(&moved)).await;
    // Without a record, or with a move not committed, the copy stays, and
    // the open move is left to its destination.
    assert!(kept(&unlisted) && kept(&copying));
    let record = n0.client.migration(graph(&copying)).await.unwrap().unwrap();
    assert_eq!(record.value.state, knotrel_cluster::MigrationState::Copying);
    assert_eq!(n0.cluster().capacity().kept_copies, 2);
    assert_eq!(n0.cluster().capacity().graphs, 0);
}

#[cfg(unix)]
#[tokio::test]
async fn a_handed_over_copy_that_cannot_be_deleted_stays_quarantined() {
    use std::os::unix::fs::PermissionsExt;
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let tenant = knotrel_runtime::TenantId::local_default();
    let id = create(&n0, json!({"mode": "durable"})).await;
    n0.cluster().quarantine_durably(&tenant, &id).await;
    let parsed = crate::graphs::graph_id(&id).unwrap();
    let mode = std::fs::metadata(root(&n0)).unwrap().permissions();
    std::fs::set_permissions(root(&n0), std::fs::Permissions::from_mode(0o500)).unwrap();
    crate::graphs::remove_handed_over(&n0.service, tenant.clone(), parsed.clone()).await;
    std::fs::set_permissions(root(&n0), mode.clone()).unwrap();
    let kept = || {
        n0.cluster()
            .data_dir()
            .catalog()
            .snapshot()
            .graph(&id)
            .is_some()
    };
    assert!(kept());
    assert!(n0.service.runtime().get(&tenant, &parsed).is_ok());
    // A copy this node does not have: nothing is left to delete.
    let unloaded = "g_21234567-89ab-4def-8123-456789abcdef";
    let unloaded = crate::graphs::graph_id(unloaded).unwrap();
    crate::graphs::remove_handed_over(&n0.service, tenant.clone(), unloaded).await;
    // Once it can be written, the copy is deleted.
    crate::graphs::remove_handed_over(&n0.service, tenant, parsed).await;
    assert!(!kept());
}

#[tokio::test]
async fn an_abort_whose_answer_is_lost_is_tried_again() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let script = Arc::new(ScriptedPlane::new(plane.connect()));
    let build = Build {
        plane: Some(Arc::clone(&script) as Arc<dyn ControlPlane>),
        ..Build::default()
    };
    let n1 = node_built(&plane, "n1", build).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    begin(&n1, &id).await;
    intent(&n1, &id);
    let graphs = graphs(&n1);
    let lost = ControlPlaneError::OutcomeUnknown("lost".into());
    script.fail("abort_migration", lost, 1);
    let parsed = crate::graphs::graph_id(&id).unwrap();
    assert!(!super::super::destination::recover(&n1.service, &graphs, parsed.clone()).await);
    assert!(intent_file(&root(&n1), &id).exists());
    assert!(super::super::destination::recover(&n1.service, &graphs, parsed).await);
    assert!(!intent_file(&root(&n1), &id).exists());
}

#[tokio::test]
async fn a_committed_move_without_its_copy_waits_unless_the_graph_is_gone() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let graphs = graphs(&n1);
    let recover = async |id: &str| {
        let parsed = crate::graphs::graph_id(id).unwrap();
        super::super::destination::recover(&n1.service, &graphs, parsed).await
    };
    // The copy cannot be installed: the move waits for a later round.
    let kept = create(&n0, json!({"mode": "durable"})).await;
    committed(&n0, &n1, &kept).await;
    assert!(!recover(&kept).await);
    assert!(intent_file(&root(&n1), &kept).exists());
    // The graph was deleted meanwhile: its copy is not needed.
    let deleted = create(&n0, json!({"mode": "durable"})).await;
    committed(&n0, &n1, &deleted).await;
    let entry = n0.client.graph(graph(&deleted)).await.unwrap().unwrap();
    let entry = n0
        .client
        .mark_deleting(graph(&deleted), entry.revision)
        .await
        .unwrap();
    let n0_id = ClusterNodeId::new("n0").unwrap();
    n0.client
        .remove_graph(graph(&deleted), entry.revision, n0_id)
        .await
        .unwrap();
    assert!(recover(&deleted).await);
    assert!(!intent_file(&root(&n1), &deleted).exists());
}

#[tokio::test]
async fn a_move_whose_opening_may_be_recorded_stays_for_recovery() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let script = Arc::new(ScriptedPlane::new(plane.connect()));
    let build = Build {
        plane: Some(Arc::clone(&script) as Arc<dyn ControlPlane>),
        ..Build::default()
    };
    let n1 = node_built(&plane, "n1", build).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let graphs = graphs(&n1);
    let migrate = async || super::super::destination::migrate(&n1.service, &graphs, &id).await;
    // Not delivered: nothing to recover.
    let down = ControlPlaneError::Unavailable("down".into());
    script.fail("begin_migration", down, 1);
    assert!(migrate().await.is_err());
    assert!(!intent_file(&root(&n1), &id).exists());
    // Delivered perhaps: the intent stays for recovery.
    let lost = ControlPlaneError::OutcomeUnknown("lost".into());
    script.fail("begin_migration", lost, 1);
    assert!(migrate().await.is_err());
    assert!(intent_file(&root(&n1), &id).exists());
}
