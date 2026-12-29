//! ADR 0053 decision 3 on the implemented rule: every refusal, the scenario
//! of the ADR's context, and random histories of one graph on four nodes
//! that end with etcd lost.

use super::*;

fn node(name: &str) -> ClusterNodeId {
    ClusterNodeId::new(name).unwrap()
}

fn copy(state: InventoryState, claim: Option<(&str, u64)>, position: u64) -> InventoryCopy {
    InventoryCopy {
        graph: GraphId::new("g1").unwrap(),
        tenant: TenantId::named("acme").unwrap(),
        record: "{}".to_owned(),
        created_at_ms: 7,
        state,
        claim: claim.map(|(by, epoch)| (node(by), Epoch::new(epoch))),
        content: CopyContent::Verified(CopyPosition {
            generation: 0,
            position,
        }),
    }
}

fn active(by: &str, epoch: u64, position: u64) -> InventoryCopy {
    copy(InventoryState::Active, Some((by, epoch)), position)
}

fn unusable(mut copy: InventoryCopy) -> InventoryCopy {
    copy.content = CopyContent::Unusable("torn\nsegment".to_owned());
    copy
}

fn inventory(name: &str, copies: Vec<InventoryCopy>) -> NodeInventory {
    NodeInventory {
        node: node(name),
        etcd_cluster: EtcdClusterId::new(0xabc),
        copies,
    }
}

fn decisions(names: &[&str]) -> Decisions {
    Decisions {
        nodes: names.iter().map(|name| node(name)).collect(),
        ..Decisions::default()
    }
}

/// The plan for one copy of g1 per node: n1, n2, ...
fn planned(
    copies: Vec<InventoryCopy>,
    change: impl Fn(&mut Decisions),
) -> ControlPlaneResult<Plan> {
    let names = ["n1", "n2", "n3"];
    let mut held = copies.into_iter();
    let inventories: Vec<NodeInventory> = names
        .iter()
        .map(|name| inventory(name, held.next().into_iter().collect()))
        .collect();
    let mut decisions = decisions(&names);
    change(&mut decisions);
    plan(&inventories, &decisions)
}

fn owner(plan: &Plan) -> Option<(&str, u64)> {
    plan.graphs
        .values()
        .next()
        .map(|planned| (planned.entry.owner.as_str(), planned.entry.epoch.get()))
}

fn undecided(copies: Vec<InventoryCopy>) -> String {
    let plan = planned(copies, |_| {}).unwrap();
    assert!(plan.graphs.is_empty());
    plan.undecided.into_values().next().unwrap().reason
}

#[test]
fn an_inventory_round_trips_and_a_changed_one_is_refused() {
    let mut second = unusable(copy(InventoryState::Moving, None, 0));
    second.graph = GraphId::new("g2").unwrap();
    second.tenant = TenantId::local_default();
    let mut third = copy(InventoryState::Deleting, Some(("n2", 4)), 0);
    third.graph = GraphId::new("g3").unwrap();
    third.content = CopyContent::None;
    let full = inventory("n1", vec![active("n1", 3, 9), second, third]);
    let mut empty = inventory("n2", Vec::new());
    empty.etcd_cluster = None;
    for inventory in [&full, &empty] {
        let text = inventory.encode();
        assert_eq!(NodeInventory::parse(&text).unwrap(), *inventory);
        assert!(text.ends_with(&format!("sha256: {}\n", inventory.digest())));
    }
    let text = full.encode();
    let refusal = |text: &str| NodeInventory::parse(text).unwrap_err().to_string();
    assert!(refusal(&text.replace("\"position\": 9", "\"position\": 8")).contains("changed"));
    for cut in [0, 1, text.len() / 2, text.len() - 1] {
        assert!(NodeInventory::parse(&text[..cut]).is_err(), "cut at {cut}");
    }
    // Another version, with a right checksum.
    let body = text.split(TRAILER).next().unwrap();
    let newer = body.replace("\"knotrel_inventory\": 1", "\"knotrel_inventory\": 2");
    let sum = hex(digest(&SHA256, newer.as_bytes()).as_ref());
    assert!(refusal(&format!("{newer}{TRAILER}{sum}\n")).contains("version 2"));
    // The same graph twice.
    let twice = inventory("n1", vec![active("n1", 1, 1), active("n1", 1, 1)]);
    assert!(refusal(&twice.encode()).contains("graph order"));
}

/// The scenario of the ADR's context: n1 is lost at epoch 3, n2 adopts at
/// epoch 4 and acknowledges writes, n1 returns while etcd is down.
#[test]
fn a_returning_former_owner_never_wins_over_the_node_that_adopted() {
    let returned = active("n1", 3, 10);
    let adopted = active("n2", 4, 15);
    let both = planned(vec![returned.clone(), adopted.clone()], |_| {}).unwrap();
    assert_eq!(owner(&both), Some(("n2", 4)));
    // Without n2's inventory the rebuild refuses, instead of serving n1's.
    let alone = [inventory("n1", vec![returned.clone()])];
    let refused = plan(&alone, &decisions(&["n1", "n2"])).unwrap_err();
    assert!(refused.to_string().contains("node n2 has no inventory"));
    // Not naming n2 at all does not hide it once a stamp names it.
    let mut later = returned;
    later.claim = Some((node("n2"), Epoch::new(4)));
    let refused = plan(&[inventory("n1", vec![later])], &decisions(&["n1"])).unwrap_err();
    assert!(refused.to_string().contains("list every node"));
}

#[test]
fn a_copy_wins_alone_only_under_the_three_conditions() {
    use InventoryState::{Deleting, Moving, Quarantined};
    let plan = planned(vec![active("n1", 1, 5)], |_| {}).unwrap();
    assert_eq!(owner(&plan), Some(("n1", 1)));
    // Older copies in any state decide nothing, unless they reach further.
    for old in [
        copy(Quarantined, Some(("n2", 2)), 5),
        copy(Deleting, Some(("n2", 2)), 3),
        unusable(copy(Deleting, Some(("n2", 2)), 0)),
        copy(Moving, None, 5),
    ] {
        let plan = planned(vec![active("n1", 3, 5), old], |_| {}).unwrap();
        assert_eq!(owner(&plan), Some(("n1", 3)));
    }
    for (copies, why) in [
        (
            vec![active("n1", 3, 5), active("n2", 3, 5)],
            "more than one",
        ),
        (
            vec![active("n1", 3, 5), active("n2", 2, 6)],
            "higher position",
        ),
        (
            vec![active("n1", 3, 5), copy(Moving, None, 6)],
            "higher position",
        ),
        (vec![copy(Quarantined, Some(("n1", 3)), 5)], "quarantined"),
        (vec![copy(InventoryState::Active, None, 5)], "no recorded"),
        (vec![active("n2", 3, 5)], "another node, n2"),
        (vec![copy(Moving, None, 5)], "unfinished move"),
        (
            vec![copy(Deleting, Some(("n1", 3)), 5), active("n2", 2, 5)],
            "being deleted",
        ),
        (vec![unusable(active("n1", 3, 5))], "does not verify"),
        (
            vec![active("n1", 3, 5), unusable(active("n2", 2, 0))],
            "may be newer",
        ),
    ] {
        let found = undecided(copies);
        assert!(found.contains(why), "{found} / {why}");
    }
}

#[test]
fn positions_of_source_managed_graphs_compare_by_generation_first() {
    let at = |generation, position| CopyPosition {
        generation,
        position,
    };
    assert!(at(2, 1) > at(1, 9));
    let mut newer = active("n1", 3, 0);
    newer.content = CopyContent::Verified(at(2, 1));
    let mut older = active("n2", 2, 0);
    older.content = CopyContent::Verified(at(1, 9));
    let plan = planned(vec![newer, older], |_| {}).unwrap();
    assert_eq!(owner(&plan), Some(("n1", 3)));
}

#[test]
fn the_operator_decides_and_the_epoch_is_the_highest_recorded() {
    let copies = || vec![active("n1", 5, 3), active("n2", 2, 6)];
    let g1 = || GraphId::new("g1").unwrap();
    let choose = |name: &'static str| {
        move |d: &mut Decisions| {
            d.graphs.insert(g1(), Some(node(name)));
        }
    };
    let chosen = planned(copies(), choose("n2")).unwrap();
    assert_eq!(owner(&chosen), Some(("n2", 5)));
    assert!(chosen.graphs[&g1()].by_operator);
    let out = planned(copies(), |d| {
        d.graphs.insert(g1(), None);
    })
    .unwrap();
    assert!(out.graphs.is_empty() && out.undecided.is_empty());
    assert_eq!(out.left_out, BTreeSet::from([g1()]));
    assert_ne!(chosen.digest(), out.digest());
    // A move's copy takes the description of the newest catalogued copy.
    let mut described = unusable(active("n1", 5, 3));
    described.record = "described".to_owned();
    let moved = planned(
        vec![described, copy(InventoryState::Moving, None, 9)],
        choose("n2"),
    )
    .unwrap();
    assert_eq!(moved.graphs[&g1()].entry.record, "described");
    // An epoch is written even when no copy recorded one.
    let unclaimed = vec![copy(InventoryState::Active, None, 5)];
    assert_eq!(
        owner(&planned(unclaimed, choose("n1")).unwrap()),
        Some(("n1", 1))
    );
    for (copies, name, why) in [
        (copies(), "n3", "has no copy"),
        (vec![unusable(active("n1", 1, 1))], "n1", "does not verify"),
        (
            vec![copy(InventoryState::Deleting, Some(("n1", 1)), 1)],
            "n1",
            "being deleted",
        ),
        (Vec::new(), "n1", "no inventory has a copy"),
    ] {
        let refused = planned(copies, choose(name)).unwrap_err().to_string();
        assert!(refused.contains(why), "{refused} / {why}");
    }
}

#[test]
fn every_node_is_accounted_for() {
    let one = || inventory("n1", vec![active("n1", 1, 1)]);
    let refusal = |inventories: &[NodeInventory], decisions: &Decisions| {
        plan(inventories, decisions).unwrap_err().to_string()
    };
    let without = |mut decisions: Decisions, name: &str| {
        decisions.without.insert(node(name));
        decisions
    };
    let two = decisions(&["n1", "n2"]);
    assert!(refusal(&[one()], &two).contains("node n2 has no inventory"));
    let plan_without = plan(&[one()], &without(two.clone(), "n2")).unwrap();
    assert_eq!(plan_without.nodes[&node("n2")], None);
    assert!(refusal(&[one(), one()], &two).contains("two inventories"));
    assert!(refusal(&[one()], &decisions(&["n2"])).contains("not in --nodes"));
    assert!(refusal(&[one()], &without(two.clone(), "n3")).contains("not in --nodes"));
    assert!(refusal(&[one()], &without(two.clone(), "n1")).contains("--without"));
    let mut other = inventory("n2", Vec::new());
    other.etcd_cluster = EtcdClusterId::new(0xdef);
    assert!(refusal(&[one(), other.clone()], &two).contains("different etcd clusters"));
    // A replaced directory never joined: only as a lost disk.
    other.etcd_cluster = None;
    assert!(refusal(&[one(), other.clone()], &two).contains("--disk-lost n2"));
    let mut lost = two;
    lost.disk_lost.insert(node("n2"));
    assert!(plan(&[one(), other.clone()], &lost).is_ok());
    other.copies = vec![active("n2", 1, 1)];
    assert!(refusal(&[one(), other], &lost).contains("--disk-lost n2"));
}

#[test]
fn graphs_without_files_are_listed_and_not_rebuilt() {
    let mut bare = active("n1", 1, 0);
    bare.content = CopyContent::None;
    let plan = planned(vec![bare], |_| {}).unwrap();
    assert!(plan.graphs.is_empty() && plan.undecided.is_empty());
    assert_eq!(plan.without_files.len(), 1);
}

// ----- The random model ----------------------------------------------------------

/// xorshift64*: a fixed sequence for a seed, without a dependency.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % n
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

const NODES: usize = 4;

/// One copy in the model: its stamp, its writes by number, its state.
#[derive(Clone, Debug)]
struct Copy {
    stamp: Option<(usize, u64)>,
    writes: Vec<u64>,
    state: InventoryState,
}

#[derive(Default, Debug)]
struct World {
    copies: [Option<Copy>; NODES],
    acked: Vec<u64>,
}

/// The model of `docs/design/adr-0053-rebuild/model.py`: one graph under
/// writes, crashes, returns, moves, adoptions, failed claims and
/// interrupted deletions. Returns what the disks hold when etcd is lost,
/// and the writes that were acknowledged.
fn history(rng: &mut Rng) -> World {
    use InventoryState::{Active, Deleting, Moving, Quarantined};
    let mut world = World::default();
    world.copies[0] = Some(Copy {
        stamp: Some((0, 1)),
        writes: Vec::new(),
        state: Active,
    });
    let (mut owner, mut epoch) = (0, 1);
    let mut claim = Some(0);
    let mut up = [true; NODES];
    let mut next = 1;
    // A committed move whose destination has not claimed: source, destination.
    let mut pending: Option<(usize, usize)> = None;
    let steps = 3 + rng.below(38);
    for _ in 0..steps {
        let op = rng.below(9);
        let n = usize::try_from(rng.below(NODES as u64)).unwrap();
        match op {
            0..=2 => {
                if let Some(holder) = claim {
                    let copy = world.copies[holder].as_mut().unwrap();
                    copy.writes.push(next);
                    next += 1;
                    // Else durable, with its answer lost.
                    if rng.chance(80) {
                        world.acked.clone_from(&copy.writes);
                    }
                }
            }
            3 => {
                up[n] = false;
                if claim == Some(n) {
                    claim = None;
                }
            }
            4 => {
                up[n] = true;
                let mine = pending.is_some_and(|(from, to)| from == n || to == n);
                let Some(copy) = world.copies[n].as_mut() else {
                    continue;
                };
                if copy.state == Moving && pending.is_none_or(|(_, to)| to != n) {
                    if rng.chance(70) {
                        world.copies[n] = None;
                    }
                    continue;
                }
                let Some((by, stamped)) = copy.stamp else {
                    continue;
                };
                if copy.state != Active || claim == Some(n) || by != n || mine {
                    continue;
                }
                let current = epoch == stamped || epoch + 1 == stamped;
                if owner == n && claim.is_none() && current {
                    copy.stamp = Some((n, epoch + 1));
                    if rng.chance(60) {
                        epoch += 1;
                        claim = Some(n);
                    }
                } else if owner != n && epoch + 1 == stamped {
                    // An unfinished adoption: left to the operator.
                } else if owner != n || !current {
                    copy.state = Quarantined;
                }
            }
            5 => {
                if claim.is_some() || pending.is_some() || up[owner] || n == owner || !up[n] {
                    continue;
                }
                let Some(source) = world.copies[owner].clone() else {
                    continue;
                };
                let known = [(owner, epoch), (owner, epoch + 1)];
                if source.state != Active || !source.stamp.is_some_and(|s| known.contains(&s)) {
                    continue;
                }
                world.copies[n] = Some(Copy {
                    stamp: Some((n, epoch + 1)),
                    ..source
                });
                if rng.chance(50) {
                    owner = n;
                    epoch += 1;
                    claim = Some(n);
                }
            }
            6 => {
                let Some(source) = claim else { continue };
                let free = world.copies[n].as_ref().is_none_or(|c| c.state == Moving);
                if n == source || !up[n] || pending.is_some() || !free {
                    continue;
                }
                let mut writes = world.copies[source].as_ref().unwrap().writes.clone();
                let outcome = rng.below(10);
                if outcome < 3 {
                    // Aborted while copying.
                    let kept = rng.below(writes.len() as u64 + 1);
                    writes.truncate(usize::try_from(kept).unwrap());
                }
                world.copies[n] = Some(Copy {
                    stamp: None,
                    writes,
                    state: Moving,
                });
                if outcome >= 4 {
                    owner = n;
                    world.copies[source].as_mut().unwrap().state = Quarantined;
                    claim = None;
                    pending = Some((source, n));
                }
            }
            7 => {
                let Some((from, to)) = pending.filter(|(_, to)| up[*to]) else {
                    continue;
                };
                let copy = world.copies[to].as_mut().unwrap();
                if copy.state == Moving {
                    if rng.chance(70) {
                        copy.state = Active;
                    }
                } else if copy.stamp != Some((to, epoch + 1)) {
                    copy.stamp = Some((to, epoch + 1));
                } else if claim.is_none() {
                    epoch += 1;
                    claim = Some(to);
                    pending = None;
                    if rng.chance(35) {
                        world.copies[from] = None;
                    } else if rng.chance(54)
                        && let Some(copy) = world.copies[from].as_mut()
                    {
                        copy.state = Deleting;
                    }
                }
            }
            _ => {
                let quarantined = world.copies[n]
                    .as_ref()
                    .is_some_and(|copy| copy.state == Quarantined);
                if !quarantined || pending.is_some_and(|(from, _)| from == n) {
                    continue;
                }
                if rng.chance(50) {
                    world.copies[n].as_mut().unwrap().state = Deleting;
                } else {
                    world.copies[n] = None;
                }
            }
        }
    }
    world
}

/// With every node's inventory, no graph chosen without the operator lacks
/// an acknowledged write.
#[test]
fn no_automatic_choice_loses_an_acknowledged_write() {
    const HISTORIES: u32 = 100_000;
    let names = ["n1", "n2", "n3", "n4"];
    let all = decisions(&names);
    let mut rng = Rng(0x0053_2026_1229);
    let (mut alone, mut by_epoch_lost) = (0_u32, 0_u32);
    for at in 0..HISTORIES {
        let world = history(&mut rng);
        let inventories: Vec<NodeInventory> = names
            .iter()
            .zip(&world.copies)
            .map(|(name, held)| {
                let copies = held.iter().map(|held| {
                    let claim = held.stamp.map(|(by, epoch)| (names[by], epoch));
                    copy(held.state, claim, held.writes.len() as u64)
                });
                inventory(name, copies.collect())
            })
            .collect();
        let plan = plan(&inventories, &all).unwrap();
        if let Some(planned) = plan.graphs.values().next() {
            alone += 1;
            let at_node = names
                .iter()
                .position(|name| *name == planned.entry.owner.as_str())
                .unwrap();
            let held = &world.copies[at_node].as_ref().unwrap().writes;
            assert!(held.starts_with(&world.acked), "history {at}: {world:?}");
        }
        // The rule the ADR rejected loses writes on the same histories, so
        // they do contain the cases that matter.
        let newest = world
            .copies
            .iter()
            .flatten()
            .filter(|copy| copy.state != InventoryState::Moving)
            .max_by_key(|copy| copy.stamp.map_or(0, |(_, epoch)| epoch));
        if newest.is_some_and(|copy| !copy.writes.starts_with(&world.acked)) {
            by_epoch_lost += 1;
        }
    }
    assert!(alone > HISTORIES / 2, "chosen alone: {alone}");
    assert!(by_epoch_lost > 100, "lost by epoch alone: {by_epoch_lost}");
}
