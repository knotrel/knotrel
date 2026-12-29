//! Writing a rebuilt catalog (ADR 0053 decision 5): interrupted before
//! every write and with every answer lost, every refusal, and nodes that
//! claim their graphs on the result.

use super::*;
use crate::etcd::layout2::upgrade::rebuild::{Rebuilt, read_catalog_rebuild, read_record};
use crate::ids::EtcdClusterId;
use crate::rebuild::{
    CopyContent, CopyPosition, Decisions, InventoryCopy, InventoryState, NodeInventory, Plan, plan,
};

const NODES: [&str; 2] = ["n1", "n2"];

/// The etcd cluster that was lost; the test's own has another ID.
fn old() -> EtcdClusterId {
    EtcdClusterId::new(0xabc).unwrap()
}

fn copy(graph: &str, by: &str, epoch: u64, position: u64) -> InventoryCopy {
    InventoryCopy {
        graph: gid(graph),
        tenant: if graph == "g2" {
            acme()
        } else {
            TenantId::local_default()
        },
        record: "{}".to_owned(),
        created_at_ms: 7,
        state: InventoryState::Active,
        claim: Some((id(by), Epoch::new(epoch))),
        content: CopyContent::Verified(CopyPosition {
            generation: 0,
            position,
        }),
    }
}

/// n1 holds g1 (epoch 3) and g2; n2 holds an older g1, quarantined, and
/// g3, g4, g5.
fn inventories(position: u64) -> Vec<NodeInventory> {
    let mut stale = copy("g1", "n2", 2, 1);
    stale.state = InventoryState::Quarantined;
    vec![
        NodeInventory {
            node: id("n1"),
            etcd_cluster: Some(old()),
            copies: vec![copy("g1", "n1", 3, position), copy("g2", "n1", 1, 4)],
        },
        NodeInventory {
            node: id("n2"),
            etcd_cluster: Some(old()),
            copies: vec![
                stale,
                copy("g3", "n2", 1, 0),
                copy("g4", "n2", 8, 2),
                copy("g5", "n2", 1, 2),
            ],
        },
    ]
}

fn planned(position: u64) -> Plan {
    let decisions = Decisions {
        nodes: NODES.iter().map(|name| id(name)).collect(),
        ..Decisions::default()
    };
    let plan = plan(&inventories(position), &decisions).unwrap();
    assert!(plan.undecided.is_empty());
    plan
}

fn graphs() -> Vec<GraphId> {
    ["g1", "g2", "g3", "g4", "g5"].map(gid).to_vec()
}

/// A new cluster on layout 2 with `names` provisioned; their keys.
async fn fresh(env: &Env, names: &[&str]) -> Vec<Vec<u8>> {
    wipe(env).await;
    cli(env, &["init"]).await.unwrap();
    let mut keys = Vec::new();
    for name in names {
        let (pkcs8, signer, _) = new_key();
        let public = hex(&signer.public_key().expect("ed25519"));
        let password = env.password_file(name, &password(name));
        let password = password.to_str().unwrap();
        let args = [
            "provision",
            name,
            "--password-file",
            password,
            "--public-key",
            &public,
        ];
        cli(env, &args).await.unwrap();
        keys.push(pkcs8);
    }
    keys
}

/// Batches of six graphs' keys at most, so a rebuild takes several.
fn small(env: &Env) -> Upgrade {
    tool_with(env, Duration::ZERO, 8)
}

/// What n1 reads of the rebuild with its own user: whether it finished.
async fn finished(env: &Env) -> Option<bool> {
    let auth = EtcdAuth::password("n1", env.password_file("n1", &password("n1")));
    let (cluster, rebuild) = read_catalog_rebuild(&env.config(), &auth, &id("n1"), 128)
        .await
        .unwrap();
    assert_ne!(cluster, old());
    rebuild.map(|rebuild| {
        assert_eq!(rebuild.old_cluster, old());
        assert_eq!(rebuild.inventory, Some(inventories(9)[0].digest()));
        let owned: Vec<_> = rebuild
            .owned
            .iter()
            .map(|entry| (entry.graph.as_str(), entry.epoch.get()))
            .collect();
        let expected: &[_] = if rebuild.finished {
            &[("g1", 3), ("g2", 1)]
        } else {
            &[]
        };
        assert_eq!(owned, expected);
        rebuild.finished
    })
}

async fn check_rebuilt(env: &Env, plan: &Plan, keys: &[Vec<u8>]) {
    assert_eq!(finished(env).await, Some(true));
    let reader = layout2_client(env, "n1", &keys[0]);
    let expected: BTreeMap<_, _> = plan
        .graphs
        .iter()
        .map(|(graph, planned)| (graph.clone(), planned.entry.clone()))
        .collect();
    assert_eq!(catalog(&reader, &graphs()).await, expected);
}

#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn a_rebuild_stopped_before_any_write_completes_when_run_again() {
    let env = env();
    let plan = planned(9);
    let keys = fresh(&env, &NODES).await;
    assert_eq!(finished(&env).await, None);
    let whole = small(&env);
    let done = whole.rebuild(&plan).await.unwrap();
    assert_eq!(
        done.written, 13,
        "a creation mark and a record per graph, a count per node and tenant"
    );
    check_rebuilt(&env, &plan, &keys).await;
    let total = whole.faults.writes.load(SeqCst);
    assert!(total > 3, "{total}");
    for (fault, lose) in (0..total).flat_map(|n| [(n, false), (n, true)]) {
        let at = format!("write {fault}, answer lost: {lose}");
        let keys = fresh(&env, &NODES).await;
        let first = small(&env);
        if lose {
            first.faults.lose_at.store(fault, SeqCst);
            first.rebuild(&plan).await.expect(&at);
        } else {
            first.faults.crash_after.store(fault, SeqCst);
            let result = first.rebuild(&plan).await;
            assert!(
                matches!(&result, Err(ControlPlaneError::Invalid(m)) if m.contains(CRASHED)),
                "{at}: {result:?}"
            );
            let started = (fault > 0).then_some(false);
            assert_eq!(finished(&env).await, started, "{at}");
            assert_eq!(
                root(&env).catalog_rebuild_unfinished().await.unwrap(),
                fault > 0,
                "{at}"
            );
            // Other inventories never complete it.
            if fault > 0 {
                let other = small(&env).rebuild(&planned(10)).await;
                assert!(
                    matches!(&other, Err(ControlPlaneError::Invalid(m))
                        if m.contains("unfinished rebuild with other")),
                    "{at}: {other:?}"
                );
            }
            small(&env).rebuild(&plan).await.expect(&at);
        }
        check_rebuilt(&env, &plan, &keys).await;
        assert!(!root(&env).catalog_rebuild_unfinished().await.unwrap());
        let again = small(&env);
        assert_eq!(
            again.rebuild(&plan).await.unwrap(),
            Rebuilt {
                written: 0,
                already: true
            },
            "{at}"
        );
        assert_eq!(again.faults.writes.load(SeqCst), 0, "{at}");
    }
}

#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn a_rebuild_is_refused_unless_the_cluster_is_new() {
    let env = env();
    let plan = planned(9);
    let refusal = |result: ControlPlaneResult<Rebuilt>, text: &str| match result {
        Err(ControlPlaneError::Invalid(message)) if message.contains(text) => {}
        other => panic!("expected {text:?}, got {other:?}"),
    };
    // No layout 2; then an owner not provisioned.
    wipe(&env).await;
    refusal(
        small(&env).rebuild(&plan).await,
        "no control-plane layout 2",
    );
    fresh(&env, &["n1"]).await;
    refusal(small(&env).rebuild(&plan).await, "n2");
    // The etcd the nodes belong to already.
    fresh(&env, &NODES).await;
    let mut same = plan.clone();
    same.old_cluster = root(&env).cluster_id().await.unwrap();
    refusal(small(&env).rebuild(&same).await, "already belong to");
    // A key nobody but a node writes.
    put_raw(&env, "stray", b"x").await;
    refusal(small(&env).rebuild(&plan).await, "stray");
    delete_raw(&env, "stray").await;
    assert_eq!(read_record(&root(&env)).await.unwrap(), None);
    // A graph a node created: this is a cluster in use.
    let keys = fresh(&env, &NODES).await;
    let n1 = start(layout2_client(&env, "n1", &keys[0]), "n1").await;
    n1.create_active(&gid("new"), TenantId::local_default(), None)
        .await;
    n1.stop().await;
    refusal(small(&env).rebuild(&plan).await, "holds more than");
    assert_eq!(read_record(&root(&env)).await.unwrap(), None);
    // A record that etcd gives back changed never finishes the rebuild.
    fresh(&env, &NODES).await;
    let tool = small(&env);
    *tool.faults.corrupt.lock().unwrap() = Some("n/n2/graphs/g4".to_owned());
    let changed = tool.rebuild(&plan).await;
    assert!(changed.is_err(), "{changed:?}");
    assert_eq!(finished(&env).await, Some(false));
}

/// The command with inventory files, then the nodes: each claims its graph
/// at the next epoch, and creates new ones.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn the_command_rebuilds_from_inventory_files_and_nodes_claim() {
    let env = env();
    let keys = fresh(&env, &NODES).await;
    let files: Vec<String> = inventories(9)
        .iter()
        .map(|inventory| {
            let path = env.secrets.join(format!("{}.inventory", inventory.node));
            std::fs::write(&path, inventory.encode()).unwrap();
            path.display().to_string()
        })
        .collect();
    let args = |last: &'static str| {
        vec![
            "rebuild-catalog",
            "--nodes",
            "n1,n2",
            "--inventory",
            &files[0],
            "--inventory",
            &files[1],
            "--disks-intact",
            last,
        ]
    };
    let missing: Vec<&str> = [&args("--yes")[..5], &args("--yes")[7..]].concat();
    refused(cli(&env, &missing).await, "n2");
    let dry = cli(&env, &args("--dry-run")).await.unwrap();
    assert_eq!(field(&dry, "graphs"), "5");
    assert_eq!(field(&dry, "already_rebuilt"), "false");
    assert_eq!(read_record(&root(&env)).await.unwrap(), None);
    let done = cli(&env, &args("--yes")).await.unwrap();
    assert_eq!(field(&done, "keys_written"), "13");
    assert_eq!(field(&done, "plan_digest"), field(&dry, "plan_digest"));
    check_rebuilt(&env, &planned(9), &keys).await;
    let n1 = start(layout2_client(&env, "n1", &keys[0]), "n1").await;
    let n2 = start(layout2_client(&env, "n2", &keys[1]), "n2").await;
    assert_eq!(n1.claim(&gid("g1")).await, Epoch::new(4));
    assert_eq!(n2.claim(&gid("g4")).await, Epoch::new(9));
    n1.hand_over(&n2, &gid("g1")).await;
    n1.create_active(&gid("new"), acme(), Some("k")).await;
    // Run again on the cluster in use: found done.
    let again = cli(&env, &args("--yes")).await.unwrap();
    assert_eq!(field(&again, "already_rebuilt"), "true");
    n1.stop().await;
    n2.stop().await;
}
