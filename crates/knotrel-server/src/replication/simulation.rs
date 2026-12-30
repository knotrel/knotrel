//! A deterministic simulation of one replicated graph on three nodes.
//!
//! Every step is drawn from a seeded generator, so a seed replays. The real
//! rules ([`Leader`], [`Replica`]) decide; this file stands for what surrounds
//! them:
//!
//! - **network:** fetches and answers arrive late, twice, out of order or
//!   never;
//! - **etcd:** transactions that compare the revision, the epoch and the
//!   claim, may apply long after they were sent, and may get no answer;
//! - **disks:** a crash loses what was not synced; a disk may be lost whole;
//! - **clients:** writes with keys, retried when the outcome is unknown, and
//!   reads. What they saw goes to the [`checker`](super::checker).
//!
//! A leader stops before its claim ends, in one step (ADR 0026 decision 4).
//! Not simulated: clocks, lossy promotions, the engine.
//!
//! [`Flaw`] leaves out one rule at a time; the checks must then fail, which
//! shows that the simulation reaches the cases that need the rule.

use std::collections::{BTreeMap, BTreeSet};

use knotrel_cluster::{ClusterNodeId, Epoch, Revision};
use knotrel_storage::wal::{CommitPosition, EpochHistory};

use super::checker::{Call, Operation, linearizable};
use super::leader::{Change, Fetch, FetchDecision, InSyncSet, Leader};
use super::replica::{Answer, FetchId, Replica, Step};
use super::{AckLevel, CopyId};

const NODES: usize = 3;
/// Small enough for the checker.
const MAX_CALLS: usize = 40;

/// A rule left out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Flaw {
    /// None: the rules as they are.
    None,
    /// A member that lost its disk gets a new copy without leaving the set.
    CopyWhileMember,
    /// A read of an unchanged record settles a change.
    ReadSettlesChange,
    /// Confirmations of a lost copy count.
    AnyCopy,
    /// The replica takes answers to earlier fetches.
    AnyAnswer,
    /// A new leader serves its whole log at once.
    ServeAtOnce,
    /// The leader counts its own sync as a commit.
    CommitAlone,
    /// The set may shrink before etcd confirms.
    ShrinkEarly,
}

/// xorshift64*: a fixed sequence for a seed.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) as usize % n
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Record {
    epoch: u64,
    key: u32,
}

/// A copy on disk. The records before `base` are in a checkpoint.
#[derive(Debug, Clone)]
struct Disk {
    copy: CopyId,
    base: usize,
    records: Vec<Record>,
    synced: usize,
}

impl Disk {
    fn epochs(&self) -> EpochHistory {
        let tag = |end: usize| end.checked_sub(1).map_or(0, |n| self.records[n].epoch);
        let mut epochs = EpochHistory::new(at(self.base), tag(self.base));
        for before in self.base..self.records.len() {
            epochs.record(at(before), tag(before + 1));
        }
        epochs
    }
}

/// A group of writes that waits for its commit.
struct Group {
    end: usize,
    /// Per write, its number in the history and its position.
    writes: Vec<(usize, usize)>,
}

struct Leading {
    rules: Leader,
    epoch: u64,
    applied: usize,
    queue: Vec<usize>,
    group: Option<Group>,
}

struct Node {
    disk: Option<Disk>,
    /// `None` while the node is down, has no copy or leads.
    replica: Option<Replica>,
    leading: Option<Leading>,
    /// The highest epoch the node recorded, which survives a crash.
    epoch: u64,
    /// Counts its runs: an answer reaches only the run that asked.
    run: u64,
    /// The new copy it asks for.
    wanted: Option<CopyId>,
}

struct Etcd {
    epoch: u64,
    owner: usize,
    claim: bool,
    set: InSyncSet,
}

#[derive(Clone)]
enum Message {
    Fetch {
        id: (u64, FetchId),
        fetch: Fetch,
    },
    WantsCopy {
        node: usize,
        epoch: u64,
        copy: CopyId,
    },
    Answer {
        to: usize,
        id: (u64, FetchId),
        answer: Answer,
        from: usize,
        records: Vec<Record>,
    },
    Copy {
        to: usize,
        epoch: u64,
        disk: Disk,
    },
}

struct Simulation {
    rng: Rng,
    flaw: Flaw,
    level: AckLevel,
    now: u64,
    nodes: Vec<Node>,
    etcd: Etcd,
    network: Vec<Message>,
    /// Transactions sent and not applied yet, with the epoch of the sender.
    transactions: Vec<(u64, Change)>,
    history: Vec<Operation>,
    keys: u32,
    copies: u128,
    disks_to_lose: usize,
    /// Cases reached, for the test that they are.
    seen: BTreeMap<&'static str, usize>,
}

fn at(position: usize) -> CommitPosition {
    CommitPosition::new(position as u64)
}

fn index(position: CommitPosition) -> usize {
    position.get() as usize
}

fn name(node: usize) -> ClusterNodeId {
    ClusterNodeId::new(format!("n{node}")).unwrap()
}

fn number(node: &ClusterNodeId) -> usize {
    node.as_str()[1..].parse().unwrap()
}

type Checked = Result<(), String>;

impl Simulation {
    fn new(seed: u64, flaw: Flaw, level: AckLevel) -> Self {
        let set = InSyncSet {
            revision: Revision::new(1),
            members: (0..NODES).map(name).collect(),
        };
        let nodes = (0..NODES)
            .map(|n| Node {
                disk: Some(Disk {
                    copy: CopyId(n as u128),
                    base: 0,
                    records: Vec::new(),
                    synced: 0,
                }),
                replica: Some(Replica::new(Epoch::new(0), at(0), at(0))),
                leading: None,
                epoch: 0,
                run: 0,
                wanted: None,
            })
            .collect();
        let mut simulation = Self {
            // Never 0, which the generator cannot leave.
            rng: Rng((seed + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15)),
            flaw,
            level,
            now: 0,
            nodes,
            etcd: Etcd {
                epoch: 0,
                owner: 0,
                claim: false,
                set,
            },
            network: Vec::new(),
            transactions: Vec::new(),
            history: Vec::new(),
            keys: 0,
            copies: NODES as u128,
            disks_to_lose: 2,
            seen: BTreeMap::new(),
        };
        simulation.claim(0);
        simulation
    }

    fn saw(&mut self, case: &'static str) {
        *self.seen.entry(case).or_default() += 1;
    }

    /// Runs `steps` random steps, then lets the graph recover and reads it.
    fn run(&mut self, steps: usize) -> Checked {
        for _ in 0..steps {
            self.now += 1;
            self.step()?;
        }
        self.recover()?;
        if !linearizable(&self.history) {
            return Err(format!("not linearizable: {:#?}", self.history));
        }
        Ok(())
    }

    fn step(&mut self) -> Checked {
        let node = self.rng.below(NODES);
        let owner = self.etcd.owner;
        match self.rng.below(1000) {
            0..100 => self.call(owner),
            100..200 => self.plan_group(owner),
            200..320 => self.commit(owner),
            320..560 => self.fetch(node),
            560..840 => self.deliver()?,
            840..870 => self.change_set(node),
            870..910 => self.apply_transaction(),
            910..930 => self.read_set(owner),
            930..940 => self.checkpoint(node),
            940..942 => self.crash(node),
            942..944 => self.lose_lease(),
            944..946 => self.lose_disk(node),
            946..970 => self.start(node),
            _ => self.claim(node),
        }
        Ok(())
    }

    /// A client asks `node`: a new write, a retry, or a read.
    fn call(&mut self, node: usize) {
        if self.history.len() == MAX_CALLS {
            return;
        }
        let number = self.history.len();
        let new = self.keys == 0 || self.rng.one_in(2);
        let read = self.rng.one_in(3);
        let retried = self.rng.below(self.keys.max(1) as usize) as u32;
        let Some(leading) = &mut self.nodes[node].leading else {
            return;
        };
        if leading.rules.commit().is_none() {
            return;
        }
        let (call, ended) = if read {
            let disk = self.nodes[node].disk.as_ref().unwrap();
            let applied = self.nodes[node].leading.as_ref().unwrap().applied;
            let answer = disk.records[..applied].iter().map(|r| r.key).collect();
            (Call::Read { answer }, Some(self.now))
        } else {
            if !leading.rules.accepts_writes() {
                return;
            }
            leading.queue.push(number);
            let key = if new { self.keys } else { retried };
            self.keys = self.keys.max(key + 1);
            (Call::Write { key, answer: None }, None)
        };
        self.history.push(Operation {
            call,
            began: self.now,
            ended,
        });
    }

    /// The writer's turn: append the queued writes and sync them.
    fn plan_group(&mut self, node: usize) {
        let crashes = self.rng.one_in(20);
        let Node {
            leading: Some(leading),
            disk: Some(disk),
            ..
        } = &mut self.nodes[node]
        else {
            return;
        };
        if leading.group.is_some() || leading.queue.is_empty() || !leading.rules.accepts_writes() {
            return;
        }
        let mut writes = Vec::new();
        for call in std::mem::take(&mut leading.queue) {
            let Call::Write { key, .. } = self.history[call].call else {
                unreachable!()
            };
            let before = disk.records.iter().position(|record| record.key == key);
            let position = before.unwrap_or_else(|| {
                let epoch = leading.epoch;
                disk.records.push(Record { epoch, key });
                disk.records.len() - 1
            });
            writes.push((call, position + 1));
        }
        if crashes {
            self.saw("crash before the sync");
            return self.crash(node);
        }
        disk.synced = disk.records.len();
        leading.rules.synced(at(disk.synced));
        leading.group = Some(Group {
            end: disk.synced,
            writes,
        });
    }

    fn commit(&mut self, node: usize) {
        let alone = self.flaw == Flaw::CommitAlone;
        let Node {
            leading: Some(leading),
            disk: Some(disk),
            ..
        } = &mut self.nodes[node]
        else {
            return;
        };
        let served = leading.rules.commit().is_some();
        leading.rules.advance();
        let Some(mut commit) = leading.rules.commit().map(index) else {
            return;
        };
        if alone {
            commit = disk.synced;
        }
        match leading.group.take() {
            Some(group) if group.end <= commit => {
                leading.applied = leading.applied.max(group.end);
                for (call, position) in group.writes {
                    let Call::Write { answer, .. } = &mut self.history[call].call else {
                        unreachable!()
                    };
                    *answer = Some(position);
                    self.history[call].ended = Some(self.now);
                }
            }
            // The graph changes only by whole groups.
            Some(group) => leading.group = Some(group),
            None => leading.applied = commit,
        }
        if !served {
            self.saw("served after committing again");
        }
    }

    /// A replica asks the current leader for more, or for a new copy.
    fn fetch(&mut self, node: usize) {
        let epoch = self.etcd.epoch;
        self.copies += 1;
        let copy = CopyId(self.copies);
        let n = &mut self.nodes[node];
        if n.leading.is_some() || epoch < n.epoch {
            return;
        }
        match (&mut n.replica, &n.disk) {
            (Some(replica), Some(disk)) => {
                n.epoch = epoch;
                replica.learn_epoch(Epoch::new(epoch));
                let id = (n.run, replica.start_fetch());
                let fetch = Fetch {
                    node: name(node),
                    epoch: replica.epoch(),
                    copy: disk.copy,
                    end: at(disk.synced),
                    epochs: disk.epochs(),
                };
                self.network.push(Message::Fetch { id, fetch });
            }
            (None, None) => {
                n.epoch = epoch;
                let copy = *n.wanted.get_or_insert(copy);
                self.network.push(Message::WantsCopy { node, epoch, copy });
            }
            _ => {}
        }
    }

    /// Delivers a message in any order; it may be lost, or arrive again.
    fn deliver(&mut self) -> Checked {
        if self.network.is_empty() {
            return Ok(());
        }
        let chosen = self.rng.below(self.network.len());
        if self.rng.one_in(10) {
            self.network.swap_remove(chosen);
            return Ok(());
        }
        let again = self.rng.one_in(4);
        let message = if again {
            self.network[chosen].clone()
        } else {
            self.network.swap_remove(chosen)
        };
        match message {
            Message::Fetch { id, fetch } => self.answer(id, fetch),
            Message::WantsCopy { node, epoch, copy } => self.give_copy(node, epoch, copy),
            Message::Answer {
                to,
                id,
                answer,
                from,
                records,
            } => self.accept(to, id, answer, from, &records)?,
            Message::Copy { to, epoch, disk } => {
                let node = &mut self.nodes[to];
                let wanted = node.wanted == Some(disk.copy) || self.flaw == Flaw::AnyCopy;
                if node.disk.is_none() && wanted && node.epoch == epoch {
                    node.wanted = None;
                    let end = at(disk.synced);
                    node.run += 1;
                    node.replica = Some(Replica::new(Epoch::new(epoch), end, end));
                    node.disk = Some(disk);
                    self.saw("new copy");
                }
            }
        }
        Ok(())
    }

    fn answer(&mut self, id: (u64, FetchId), mut fetch: Fetch) {
        let any_copy = self.flaw == Flaw::AnyCopy;
        let owner = self.etcd.owner;
        let Node {
            leading: Some(leading),
            disk: Some(disk),
            ..
        } = &mut self.nodes[owner]
        else {
            return;
        };
        if any_copy {
            fetch.copy = CopyId(0);
        }
        let to = number(&fetch.node);
        let from = index(fetch.end);
        let (answer, records) = match leading.rules.fetch(&disk.epochs(), &fetch) {
            FetchDecision::Stale => return self.saw("stale fetch"),
            FetchDecision::Records => {
                let commit = leading.rules.commit();
                let to = (from + 1 + self.rng.below(3)).min(disk.synced);
                (Answer::Records { commit }, disk.records[from..to].to_vec())
            }
            FetchDecision::Diverged(position) => (Answer::Diverged(position), Vec::new()),
            FetchDecision::NewCopy => (Answer::NewCopy, Vec::new()),
        };
        self.network.push(Message::Answer {
            to,
            id,
            answer,
            from,
            records,
        });
    }

    fn give_copy(&mut self, node: usize, epoch: u64, mut copy: CopyId) {
        let (any_copy, while_member) = (
            self.flaw == Flaw::AnyCopy,
            self.flaw == Flaw::CopyWhileMember,
        );
        let owner = &mut self.nodes[self.etcd.owner];
        let (Some(leading), Some(disk)) = (&mut owner.leading, &owner.disk) else {
            return;
        };
        if leading.epoch != epoch {
            return;
        }
        if any_copy {
            copy = CopyId(0);
        }
        if leading.rules.start_copy(&name(node), copy).is_err() && !while_member {
            return self.saw("copy refused to a member");
        }
        let mut disk = disk.clone();
        disk.copy = copy;
        disk.records.truncate(disk.base);
        disk.synced = disk.base;
        self.network.push(Message::Copy {
            to: node,
            epoch,
            disk,
        });
    }

    fn accept(
        &mut self,
        to: usize,
        id: (u64, FetchId),
        answer: Answer,
        from: usize,
        records: &[Record],
    ) -> Checked {
        let any = self.flaw == Flaw::AnyAnswer;
        let node = &mut self.nodes[to];
        let (Some(replica), Some(disk)) = (&mut node.replica, &mut node.disk) else {
            return Ok(());
        };
        let (run, id) = id;
        if run != node.run {
            return Ok(());
        }
        let step = match (any, answer) {
            (true, Answer::Diverged(position)) if index(position) < disk.synced => {
                Step::SetAside(position)
            }
            _ => replica
                .accept(id, answer)
                .map_err(|refused| format!("{refused:?}"))?,
        };
        match step {
            Step::Ignore => self.saw("late answer"),
            Step::StartAgain => {
                node.disk = None;
                node.replica = None;
                self.saw("copy given up");
            }
            Step::Append => {
                if any && from != disk.records.len() {
                    return Ok(());
                }
                assert_eq!(from, disk.records.len());
                disk.records.extend_from_slice(records);
                disk.synced = disk.records.len();
                replica.synced(at(disk.synced));
            }
            Step::SetAside(position) if index(position) < disk.base => {
                return Err("records of a checkpoint were to be set aside".into());
            }
            Step::SetAside(position) => {
                disk.records.truncate(index(position));
                disk.synced = disk.records.len();
                replica.set_aside(position);
                self.saw("set aside");
            }
        }
        Ok(())
    }

    /// The leader asks etcd to change the set, or sends an unanswered
    /// request again.
    fn change_set(&mut self, node: usize) {
        let (joins, again) = (!self.rng.one_in(4), self.rng.one_in(3));
        let early = self.flaw == Flaw::ShrinkEarly;
        let Some(leading) = &mut self.nodes[self.etcd.owner].leading else {
            return;
        };
        let change = if let Some(change) = leading.rules.in_flight() {
            if !again {
                return;
            }
            change.clone()
        } else {
            let change = if joins {
                leading.rules.add(&name(node))
            } else {
                leading.rules.remove(&name(node))
            };
            let Ok(change) = change else {
                return;
            };
            if early && !change.joins {
                leading.rules.observe(InSyncSet {
                    revision: Revision::new(change.against.get() + 1),
                    members: change.members.clone(),
                });
            }
            change
        };
        self.transactions.push((leading.epoch, change));
    }

    /// A transaction reaches etcd; the leader may not hear of it.
    fn apply_transaction(&mut self) {
        if self.transactions.is_empty() {
            return;
        }
        let chosen = self.rng.below(self.transactions.len());
        let (epoch, change) = self.transactions.swap_remove(chosen);
        if self.rng.one_in(8) {
            return;
        }
        let etcd = &mut self.etcd;
        if !etcd.claim || etcd.epoch != epoch || etcd.set.revision != change.against {
            return self.saw("transaction refused");
        }
        etcd.set = InSyncSet {
            revision: Revision::new(etcd.set.revision.get() + 1),
            members: change.members,
        };
        if self.rng.one_in(2) {
            self.read_set(self.etcd.owner);
        } else {
            self.saw("unanswered transaction");
        }
    }

    /// The leader reads the record. Other fields of it may change too, which
    /// moves its revision.
    fn read_set(&mut self, node: usize) {
        let touched = self.rng.one_in(4);
        let settles = self.flaw == Flaw::ReadSettlesChange;
        let Some(leading) = &mut self.nodes[node].leading else {
            return;
        };
        if touched {
            let revision = self.etcd.set.revision.get() + 1;
            self.etcd.set.revision = Revision::new(revision);
        }
        let unsettled = leading
            .rules
            .in_flight()
            .is_some_and(|change| change.against == self.etcd.set.revision);
        if unsettled && settles {
            let set = self.etcd.set.clone();
            leading.rules.forget_change_for_test(set);
        }
        leading.rules.observe(self.etcd.set.clone());
        if unsettled {
            self.saw("read did not settle a change");
        }
    }

    /// A checkpoint at the applied position lets the log drop its start.
    fn checkpoint(&mut self, node: usize) {
        let node = &mut self.nodes[node];
        let applied = match (&node.leading, &node.replica) {
            (Some(leading), _) => leading.applied,
            (None, Some(replica)) => index(replica.applicable()),
            _ => return,
        };
        if let Some(disk) = &mut node.disk {
            disk.base = disk.base.max(applied);
        }
    }

    /// The leader stops, and its claim ends after it.
    fn lose_lease(&mut self) {
        let owner = &mut self.nodes[self.etcd.owner];
        let Some(leading) = owner.leading.take() else {
            return;
        };
        self.etcd.claim = false;
        let disk = owner.disk.as_mut().unwrap();
        disk.synced = disk.records.len();
        // What it had committed, at least; its log may go further.
        let known = at(leading.applied);
        owner.run += 1;
        owner.replica = Some(Replica::new(
            Epoch::new(leading.epoch),
            at(disk.synced),
            known,
        ));
    }

    fn crash(&mut self, node: usize) {
        let n = &mut self.nodes[node];
        if n.leading.take().is_some() {
            self.etcd.claim = false;
        }
        n.replica = None;
        if let Some(disk) = &mut n.disk {
            disk.records.truncate(disk.synced);
        }
    }

    fn may_lead(&self, node: usize) -> bool {
        // At level `leader` a promotion may lose writes, with consent.
        let member = self.level != AckLevel::Leader && self.etcd.set.members.contains(&name(node));
        self.nodes[node].disk.is_some() && (node == self.etcd.owner || member)
    }

    fn lose_disk(&mut self, node: usize) {
        // One copy that may lead always survives (ADR 0039 decision 5).
        let survives = (0..NODES).any(|n| n != node && self.may_lead(n));
        if self.disks_to_lose == 0 || self.nodes[node].leading.is_some() || !survives {
            return;
        }
        self.disks_to_lose -= 1;
        self.nodes[node].replica = None;
        self.nodes[node].disk = None;
    }

    /// A node that is down starts from its disk. It knows only what its
    /// checkpoint holds to be committed.
    fn start(&mut self, node: usize) {
        let node = &mut self.nodes[node];
        if let (None, None, Some(disk)) = (&node.leading, &node.replica, &node.disk) {
            node.run += 1;
            node.replica = Some(Replica::new(
                Epoch::new(node.epoch),
                at(disk.synced),
                at(disk.base),
            ));
        }
    }

    /// The last owner or a member claims the graph once no claim is left.
    fn claim(&mut self, node: usize) {
        if self.etcd.claim || !self.may_lead(node) {
            return;
        }
        let etcd = &mut self.etcd;
        let n = &mut self.nodes[node];
        let (Some(disk), Some(replica)) = (&n.disk, &n.replica) else {
            return;
        };
        let known = match self.flaw {
            Flaw::ServeAtOnce => at(disk.synced),
            _ => replica.commit(),
        };
        etcd.epoch += 1;
        let members = if node == etcd.owner {
            etcd.set.members.clone()
        } else {
            BTreeSet::from([name(node)])
        };
        etcd.owner = node;
        etcd.claim = true;
        etcd.set = InSyncSet {
            revision: Revision::new(etcd.set.revision.get() + 1),
            members,
        };
        n.epoch = etcd.epoch;
        let rules = Leader::new(
            name(node),
            Epoch::new(etcd.epoch),
            self.level,
            etcd.set.clone(),
            at(disk.synced),
            known,
        );
        n.leading = Some(Leading {
            applied: rules.commit().map_or(0, index),
            rules,
            epoch: etcd.epoch,
            queue: Vec::new(),
            group: None,
        });
        n.replica = None;
    }

    /// No more faults: every node runs, the network and etcd answer most of
    /// the time, and the graph must be served again. A client reads it.
    fn recover(&mut self) -> Checked {
        self.network.clear();
        for round in 0..200 {
            self.now += 1;
            for node in 0..NODES {
                self.start(node);
                self.claim((self.etcd.owner + node) % NODES);
                self.fetch(node);
                while let Some(message) = self.network.pop() {
                    let mut only = vec![message];
                    std::mem::swap(&mut only, &mut self.network);
                    // Delivered at once; one in ten is still lost.
                    self.deliver()?;
                }
                self.change_set(node);
                self.apply_transaction();
                self.read_set(self.etcd.owner);
                self.commit(self.etcd.owner);
            }
            let owner = &self.nodes[self.etcd.owner];
            if let (Some(leading), Some(disk)) = (&owner.leading, &owner.disk)
                && leading.rules.accepts_writes()
                && leading.group.is_none()
            {
                let answer = disk.records[..leading.applied]
                    .iter()
                    .map(|record| record.key)
                    .collect();
                self.history.push(Operation {
                    call: Call::Read { answer },
                    began: self.now + round,
                    ended: Some(self.now + round),
                });
                self.saw("recovered");
                return Ok(());
            }
        }
        Err("the graph did not come back".into())
    }
}

const IN_SYNC: AckLevel = AckLevel::InSync { min_in_sync: 2 };
const STEPS: usize = 600;
const SEEDS: u64 = 10_000;

#[test]
fn no_client_sees_a_write_lost_or_replaced() {
    let mut seen: BTreeMap<&str, usize> = BTreeMap::new();
    let mut acknowledged = 0;
    for seed in 0..SEEDS {
        let mut simulation = Simulation::new(seed, Flaw::None, IN_SYNC);
        if let Err(error) = simulation.run(STEPS) {
            panic!("seed {seed}: {error}");
        }
        for (case, times) in simulation.seen {
            *seen.entry(case).or_default() += times;
        }
        acknowledged += simulation
            .history
            .iter()
            .filter(|o| {
                matches!(
                    o.call,
                    Call::Write {
                        answer: Some(_),
                        ..
                    }
                )
            })
            .count();
    }
    println!("{acknowledged} acknowledged writes, {seen:?}");
    for case in [
        "copy given up",
        "copy refused to a member",
        "crash before the sync",
        "late answer",
        "new copy",
        "read did not settle a change",
        "recovered",
        "served after committing again",
        "set aside",
        "stale fetch",
        "transaction refused",
        "unanswered transaction",
    ] {
        assert!(seen.contains_key(case), "never reached: {case}");
    }
    assert!(acknowledged as u64 > SEEDS * 2, "{acknowledged}");
}

#[test]
fn at_level_leader_only_a_promotion_can_lose_a_write() {
    for seed in 0..SEEDS / 5 {
        if let Err(error) = Simulation::new(seed, Flaw::None, AckLevel::Leader).run(STEPS) {
            panic!("seed {seed}: {error}");
        }
    }
}

#[test]
fn every_rule_left_out_is_noticed() {
    for flaw in [
        Flaw::CopyWhileMember,
        Flaw::ReadSettlesChange,
        Flaw::AnyCopy,
        Flaw::AnyAnswer,
        Flaw::ServeAtOnce,
        Flaw::CommitAlone,
        Flaw::ShrinkEarly,
    ] {
        let found = (0..60_000).find_map(|seed| {
            let error = Simulation::new(seed, flaw, IN_SYNC).run(STEPS).err()?;
            Some((seed, error.lines().next().unwrap_or_default().to_owned()))
        });
        println!("{flaw:?}: {found:?}");
        assert!(found.is_some(), "{flaw:?} was not noticed");
    }
}
