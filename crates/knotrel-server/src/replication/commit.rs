//! The leader of one graph at run time: the rules of [`Leader`] under the
//! short lock of ADR 0056 decision 4, for the writer that waits for a commit
//! and for the replicas' fetches.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use knotrel_cluster::{ClusterNodeId, Epoch};
use knotrel_runtime::{CommitGate, Wait, Waiting};
use knotrel_storage::wal::{CommitPosition, EpochHistory, LogStore, WalError};
use parking_lot::{Condvar, Mutex};
use tokio::sync::watch;

use super::lag::Lag;
#[cfg(test)]
use super::leader::ChangeRefused;
use super::leader::{Change, Fetch, FetchDecision, InSyncSet, Leader, StillMember};
use super::{AckLevel, CopyId};
use crate::ReplicationLimits;

/// How often a waiting commit checks the claim and refuses the writes queued
/// behind it. A confirmation wakes it at once.
const POLL: Duration = Duration::from_millis(20);

/// What a replica can be sent: a waiting fetch answers when it moves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Progress {
    /// The end of the leader's synced log.
    pub(super) synced: CommitPosition,
    /// `None` while the graph is not served.
    pub(super) commit: Option<CommitPosition>,
}

/// The leader of a graph in one epoch, shared by its writers and its
/// replicas' fetches. The [`CommitGate`] of the graph's log.
#[derive(Debug)]
pub(crate) struct Commits {
    epoch: Epoch,
    state: Mutex<State>,
    /// Signalled when the commit position may have moved, or at the end.
    moved: Condvar,
    progress: watch::Sender<Progress>,
    /// What no replica has. Separate from `state`: a sync
    /// reads the log for it.
    lag: Option<LagOf>,
    /// A write was refused for lag, and no audit event tells it yet.
    refused: AtomicBool,
}

/// The lag of the replicas behind `log`.
struct LagOf {
    log: Arc<dyn LogStore>,
    lag: Mutex<Lag>,
}

impl std::fmt::Debug for LagOf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.lag.lock().fmt(f)
    }
}

#[derive(Debug)]
struct State {
    leader: Leader,
    /// Set for good when the node stops leading, or stops.
    ended: bool,
    /// When each replica was last known to have the whole log.
    heard: BTreeMap<ClusterNodeId, Heard>,
    /// No member counts as lagging for what happened before this instant.
    since: Instant,
    /// Whether writes are refused while the replicas lag: at level `leader`,
    /// with replicas.
    limited: bool,
    /// Whether a write in the log waits for its commit with too few members
    /// in sync to commit it.
    blocked: bool,
}

/// How far a graph's replicas are behind its leader: the furthest of them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Behind {
    /// The records that the replica lacks. A replica that this leader has not
    /// heard of yet does not count.
    pub(crate) records: u64,
    /// The time since a replica last had the whole log, or since the node
    /// leads; zero for one that lacks nothing.
    pub(crate) time: Duration,
}

/// The last fetch of a replica.
#[derive(Debug, Clone, Copy)]
struct Heard {
    /// The latest instant at which the replica had everything that the
    /// leader had synced. A replica that fetches all the time under constant
    /// writes is never level with the log when it asks, so it also counts if
    /// it now has what was synced at its fetch before.
    caught_up: Option<Instant>,
    at: Instant,
    /// The end of the leader's log at that fetch.
    end: CommitPosition,
    /// What the replica had synced then.
    synced: CommitPosition,
}

/// What the leader knows of one replica from its fetches in this epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Known {
    pub(crate) synced: CommitPosition,
    /// The time since the replica last confirmed what it has.
    pub(crate) since: Duration,
}

/// A graph's replication, as its leader sees it now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Status {
    /// The end of the leader's synced log.
    pub(crate) synced: CommitPosition,
    /// `None` while the graph is not served.
    pub(crate) commit: Option<CommitPosition>,
    /// Whether a new write would be accepted.
    pub(crate) accepts_writes: bool,
    pub(crate) in_sync: BTreeSet<ClusterNodeId>,
    pub(crate) replicas: BTreeMap<ClusterNodeId, Known>,
}

impl Commits {
    /// `leader` leads in `epoch`, with its log synced up to `synced`.
    pub(super) fn new(epoch: Epoch, leader: Leader, synced: CommitPosition) -> Self {
        let commit = leader.commit();
        Self {
            epoch,
            state: Mutex::new(State {
                leader,
                ended: false,
                heard: BTreeMap::new(),
                since: Instant::now(),
                limited: false,
                blocked: false,
            }),
            moved: Condvar::new(),
            progress: watch::Sender::new(Progress { synced, commit }),
            lag: None,
            refused: AtomicBool::new(false),
        }
    }

    /// Measures what no replica has of `log`. At level `leader`, whose commits
    /// wait for no replica, writes are refused while that is not within
    /// `limits`.
    ///
    /// # Errors
    ///
    /// The log cannot be read.
    pub(super) fn limited(
        mut self,
        limits: ReplicationLimits,
        log: Arc<dyn LogStore>,
    ) -> Result<Self, WalError> {
        let lag = Mutex::new(Lag::new(limits, log.as_ref())?);
        self.lag = Some(LagOf { log, lag });
        let state = self.state.get_mut();
        state.limited = state.leader.level() == AckLevel::Leader;
        Ok(self)
    }

    /// Whether a new write must be refused, because what no replica has is
    /// at a limit. Remembers a refusal for [`Commits::take_refused`].
    pub(super) fn refuses_for_lag(&self) -> bool {
        let refuses = self.is_lagging();
        if refuses {
            self.refused.store(true, Ordering::Relaxed);
        }
        refuses
    }

    /// Whether what no replica has is at a limit.
    pub(super) fn is_lagging(&self) -> bool {
        let at_limit = |of: &LagOf| of.lag.lock().at_limit(Instant::now());
        self.state.lock().limited && self.lag.as_ref().is_some_and(at_limit)
    }

    /// Whether a write was refused for lag since the last call.
    pub(super) fn take_refused(&self) -> bool {
        self.refused.swap(false, Ordering::Relaxed)
    }

    /// The epoch in which the node leads.
    pub(super) fn epoch(&self) -> Epoch {
        self.epoch
    }

    /// Follows the positions a fetch can be answered with.
    pub(super) fn progress(&self) -> watch::Receiver<Progress> {
        self.progress.subscribe()
    }

    /// Runs `change` on the rules, then commits what it allows and wakes who
    /// waits for it: no change of the rules can forget to.
    fn with<R>(&self, change: impl FnOnce(&mut Leader) -> R) -> R {
        let mut state = self.state.lock();
        let result = change(&mut state.leader);
        if !state.ended && state.leader.advance().is_some() {
            let commit = state.leader.commit();
            self.progress
                .send_modify(|progress| progress.commit = commit);
        }
        // Also when nothing was committed: a waiting commit may be blocked
        // now, or no longer.
        self.moved.notify_all();
        result
    }

    /// Takes in a fetch and decides the answer; `epochs` are those of the
    /// leader's log. The caller has checked the peer and its membership.
    pub(super) fn fetch(&self, epochs: &EpochHistory, fetch: &Fetch) -> FetchDecision {
        let decision = self.with(|leader| leader.fetch(epochs, fetch));
        if decision == FetchDecision::Records {
            let mut state = self.state.lock();
            let (at, end) = (Instant::now(), state.leader.end());
            let before = state.heard.get(&fetch.node).copied();
            let caught_up = if fetch.end >= end {
                Some(at)
            } else {
                before.and_then(|before| {
                    if fetch.end >= before.end {
                        Some(before.at)
                    } else {
                        before.caught_up
                    }
                })
            };
            let heard = Heard {
                caught_up,
                at,
                end,
                synced: fetch.end,
            };
            state.heard.insert(fetch.node.clone(), heard);
            drop(state);
            if let Some(of) = &self.lag {
                of.lag.lock().confirmed(fetch.end);
            }
        }
        decision
    }

    /// The change of the in-sync set to send to etcd now, if any: the one
    /// without an answer, again; a member to remove, because it lost its copy
    /// or has not had the whole log for longer than `lag`; or one of
    /// `replicas` to add, because it has.
    pub(super) fn next_change(
        &self,
        replicas: &BTreeSet<ClusterNodeId>,
        lag: Duration,
    ) -> Option<Change> {
        let mut state = self.state.lock();
        let State {
            leader,
            ended,
            heard,
            since,
            limited: _,
            blocked: _,
        } = &mut *state;
        if *ended {
            return None;
        }
        if let Some(change) = leader.in_flight() {
            return Some(change.clone());
        }
        let caught_up = |node: &ClusterNodeId| heard.get(node).and_then(|heard| heard.caught_up);
        let left = |node: &&ClusterNodeId| {
            let last = caught_up(node).map_or(*since, |at| at.max(*since));
            leader.lost_copy(node) || last.elapsed() > lag
        };
        let leaves = leader.others().find(left).cloned();
        if let Some(node) = leaves {
            return leader.remove(&node).ok();
        }
        // An old confirmation is not enough: a node that is down has all of a
        // log that does not grow.
        let mut fresh = replicas
            .iter()
            .filter(|node| caught_up(node).is_some_and(|at| at.elapsed() <= lag));
        fresh.find_map(|node| leader.add(node).ok())
    }

    /// What the leader knows now.
    pub(crate) fn status(&self) -> Status {
        let lagging = self.is_lagging();
        let state = self.state.lock();
        let known = |heard: &Heard| Known {
            synced: heard.synced,
            since: heard.at.elapsed(),
        };
        Status {
            synced: state.leader.end(),
            commit: state.leader.commit(),
            accepts_writes: !state.ended && !lagging && state.leader.accepts_writes(),
            in_sync: state.leader.others().cloned().collect(),
            replicas: (state.heard.iter())
                .map(|(node, heard)| (node.clone(), known(heard)))
                .collect(),
        }
    }

    /// How far `replicas` are behind.
    pub(super) fn behind(&self, replicas: &BTreeSet<ClusterNodeId>) -> Behind {
        let state = self.state.lock();
        let end = state.leader.end();
        let mut furthest = Behind::default();
        for node in replicas {
            let heard = state.heard.get(node);
            if heard.is_some_and(|heard| heard.synced >= end) {
                continue;
            }
            let records = heard.map_or(0, |heard| end.get() - heard.synced.get());
            let last = heard.and_then(|heard| heard.caught_up);
            let time = last.map_or(state.since, |at| at.max(state.since)).elapsed();
            furthest.records = furthest.records.max(records);
            furthest.time = furthest.time.max(time);
        }
        furthest
    }

    /// Whether a write that is in the leader's log waits for its commit with
    /// too few members in sync.
    pub(super) fn is_blocked(&self) -> bool {
        self.state.lock().blocked
    }

    /// Judges the members' lag only from now on: this node refused their
    /// fetches until now.
    pub(super) fn restart_lag(&self) {
        self.state.lock().since = Instant::now();
    }

    /// Whether the graph cannot be served, because its last records may never
    /// have been committed.
    pub(super) fn in_doubt(&self) -> bool {
        self.state.lock().leader.commit().is_none()
    }

    /// Whether [`end`](Self::end) was called, or a commit lost the claim.
    pub(super) fn has_ended(&self) -> bool {
        self.state.lock().ended
    }

    /// See [`Leader::start_copy`].
    pub(super) fn start_copy(&self, node: &ClusterNodeId, id: CopyId) -> Result<(), StillMember> {
        self.with(|leader| leader.start_copy(node, id))
    }

    /// See [`Leader::observe`].
    pub(super) fn observe(&self, set: InSyncSet) {
        self.with(|leader| leader.observe(set));
    }

    /// Takes in the set and the level of one record of etcd, as
    /// [`Leader::observe_setting`]. Without a level the graph has no replicas
    /// any more, and the leader commits alone.
    pub(super) fn observe_setting(&self, set: InSyncSet, level: Option<AckLevel>) {
        let rule = level.unwrap_or(AckLevel::Leader);
        if self.with(|leader| leader.observe_setting(set, rule)) {
            self.state.lock().limited = level == Some(AckLevel::Leader);
        }
    }

    /// Ends every wait without a commit: the node lost the claim, or stops.
    /// Nothing is committed through this value afterwards.
    pub(crate) fn end(&self) {
        self.state.lock().ended = true;
        self.moved.notify_all();
    }
}

impl CommitGate for Commits {
    fn epoch(&self) -> u64 {
        self.epoch.get()
    }

    fn accepts_writes(&self) -> bool {
        let state = self.state.lock();
        !state.ended && state.leader.accepts_writes()
    }

    fn commit(&self, end: CommitPosition, waiting: &mut Waiting<'_>) -> bool {
        if let Some(of) = &self.lag
            && let Err(error) = of.lag.lock().synced(of.log.as_ref(), Instant::now())
        {
            // The log failed, and the graph with it at its next write.
            tracing::error!(%error, "the lag of the replicas cannot be measured");
        }
        self.with(|leader| leader.synced(end));
        // After the lock: a fetch must find the records it is woken for.
        self.progress
            .send_modify(|progress| progress.synced = progress.synced.max(end));
        let mut state = self.state.lock();
        let committed = loop {
            if state.leader.commit() >= Some(end) {
                break true;
            }
            if state.ended {
                break false;
            }
            let wait = if state.leader.accepts_writes() {
                Wait::Confirming
            } else {
                Wait::Blocked
            };
            state.blocked = wait == Wait::Blocked;
            // Without the lock: it refuses queued writes and asks for the
            // claim. A confirmation that arrives meanwhile is seen below.
            let go_on = parking_lot::MutexGuard::unlocked(&mut state, || waiting(wait));
            if state.leader.commit() >= Some(end) {
                break true;
            }
            if !go_on {
                state.ended = true;
                break false;
            }
            self.moved.wait_for(&mut state, POLL);
        };
        state.blocked = false;
        committed
    }
}

#[cfg(test)]
impl Commits {
    /// See [`Leader::add`].
    pub(super) fn add(&self, node: &ClusterNodeId) -> Result<Change, ChangeRefused> {
        self.with(|leader| leader.add(node))
    }

    /// The leader `n1` of epoch 3 at level `in_sync`, with `min_in_sync` 2.
    pub(crate) fn for_test(members: &[&str], synced: u64, known: u64) -> std::sync::Arc<Self> {
        let set = Self::set_for_test(1, members);
        let node = ClusterNodeId::new("n1").unwrap();
        let level = AckLevel::InSync { min_in_sync: 2 };
        let (synced, known) = (CommitPosition::new(synced), CommitPosition::new(known));
        let epoch = Epoch::new(3);
        let leader = Leader::new(node, epoch, level, set, synced, known);
        std::sync::Arc::new(Self::new(epoch, leader, synced))
    }

    fn set_for_test(revision: u64, members: &[&str]) -> InSyncSet {
        let members = members
            .iter()
            .map(|id| ClusterNodeId::new(*id).unwrap())
            .collect();
        InSyncSet {
            revision: knotrel_cluster::Revision::new(revision),
            members,
        }
    }

    /// The set as etcd holds it at `revision`.
    pub(crate) fn observe_for_test(&self, revision: u64, members: &[&str]) {
        self.observe(Self::set_for_test(revision, members));
    }

    /// A fetch of `node`, whose copy of `log` is synced up to `end`.
    pub(crate) fn confirm_for_test(
        &self,
        node: &str,
        log: &dyn knotrel_storage::wal::LogStore,
        end: u64,
    ) {
        let fetch = Fetch {
            node: ClusterNodeId::new(node).unwrap(),
            epoch: self.epoch,
            copy: CopyId(1),
            end: CommitPosition::new(end),
            epochs: log.epochs(),
        };
        assert_eq!(self.fetch(&log.epochs(), &fetch), FetchDecision::Records);
    }

    /// How far `node` is behind, and whether a commit is blocked.
    pub(crate) fn behind_for_test(&self, node: &str) -> (Behind, bool) {
        let nodes = BTreeSet::from([ClusterNodeId::new(node).unwrap()]);
        (self.behind(&nodes), self.is_blocked())
    }

    /// Asks etcd to add `node`; the answer is still to come.
    pub(crate) fn add_for_test(&self, node: &str) {
        self.add(&ClusterNodeId::new(node).unwrap()).unwrap();
    }

    /// Lets `node` start the copy `id`.
    pub(crate) fn start_copy_for_test(&self, node: &str, id: u128) {
        let node = ClusterNodeId::new(node).unwrap();
        self.start_copy(&node, CopyId(id)).unwrap();
    }

    /// Notes that the leader's log is synced up to `end`.
    pub(crate) fn synced_for_test(&self, end: u64) {
        self.with(|leader| leader.synced(CommitPosition::new(end)));
    }

    /// The synced and the commit position that a fetch is answered with.
    pub(crate) fn progress_for_test(&self) -> (u64, Option<u64>) {
        let progress = *self.progress().borrow();
        (
            progress.synced.get(),
            progress.commit.map(CommitPosition::get),
        )
    }
}
