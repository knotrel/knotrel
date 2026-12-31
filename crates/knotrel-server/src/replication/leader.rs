//! The leader's side: what is committed, and who must confirm it.

use std::collections::{BTreeMap, BTreeSet};

use knotrel_cluster::{ClusterNodeId, Epoch, Revision};
use knotrel_storage::wal::{CommitPosition, EpochHistory};

use super::{AckLevel, CopyId};

/// The in-sync set as etcd holds it, with the revision of its record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct InSyncSet {
    pub(super) revision: Revision,
    pub(super) members: BTreeSet<ClusterNodeId>,
}

/// A change of the in-sync set that the leader asks etcd for. The
/// transaction must compare the record's revision with `against`, the epoch,
/// and the leader's claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Change {
    pub(super) node: ClusterNodeId,
    /// Whether the node joins; otherwise it leaves.
    pub(super) joins: bool,
    pub(super) against: Revision,
    /// The members after the change.
    pub(super) members: BTreeSet<ClusterNodeId>,
}

/// Why a change cannot be asked for now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ChangeRefused {
    /// The outcome of an earlier change is not known yet.
    InFlight,
    /// The node is in the set already, or is not in it.
    NothingToChange,
    /// The leader never leaves its own set.
    Leader,
    /// The node has not confirmed everything a member must hold.
    Behind,
}

/// A replica's request for the records after `end`. It also confirms that
/// everything up to `end` is synced in the copy `copy`.
#[derive(Debug, Clone)]
pub(super) struct Fetch {
    pub(super) node: ClusterNodeId,
    /// The epoch the replica believes current.
    pub(super) epoch: Epoch,
    pub(super) copy: CopyId,
    /// The end of the replica's synced log.
    pub(super) end: CommitPosition,
    /// The epochs of the replica's log.
    pub(super) epochs: EpochHistory,
}

/// What to answer a [`Fetch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FetchDecision {
    /// Send the synced records after the replica's end, and the commit
    /// position.
    Records,
    /// The replica's log agrees with the leader's only up to this position.
    Diverged(CommitPosition),
    /// The replica has to ask for a new copy ([`Leader::start_copy`]): the
    /// leader's log does not reach back to where the two logs agree, or this
    /// is not the node's copy that the leader knows.
    NewCopy,
    /// Not of this epoch: refuse it.
    Stale,
}

/// The node is in the in-sync set, or may be: remove it first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StillMember;

/// What the leader of one epoch knows about a graph's copies.
///
/// All of it changes together, under one short lock of the caller
/// (ADR 0056 decision 4).
///
/// **Invariant (INV-5).** The nodes [`waited_for`](Self::waited_for) include
/// every member of any in-sync set that etcd may hold: the set last known,
/// plus the node of a joining change until that change is known to have
/// happened or to be impossible. So every member holds every committed
/// record, and any of them can be promoted without losing one.
#[derive(Debug, Clone)]
pub(super) struct Leader {
    node: ClusterNodeId,
    epoch: Epoch,
    level: AckLevel,
    /// The end of the leader's own synced log.
    synced: CommitPosition,
    /// `None` until everything the leader started with is committed: until
    /// then the graph is not served (ADR 0056 decision 5).
    commit: Option<CommitPosition>,
    /// The newest set known to be in etcd.
    set: InSyncSet,
    change: Option<Change>,
    copies: BTreeMap<ClusterNodeId, Copy>,
}

/// What a replica has confirmed in this epoch.
#[derive(Debug, Clone)]
struct Copy {
    id: CopyId,
    /// `None` while the copy is being built.
    synced: Option<CommitPosition>,
}

impl Leader {
    /// The leader of `epoch`, whose synced log ends at `synced` and who had
    /// learned that everything up to `known` is committed.
    pub(super) fn new(
        node: ClusterNodeId,
        epoch: Epoch,
        level: AckLevel,
        set: InSyncSet,
        synced: CommitPosition,
        known: CommitPosition,
    ) -> Self {
        // With nothing in doubt, the graph is served at once. At level
        // `leader` the leader's own log decides.
        let certain = known == synced || level == AckLevel::Leader;
        Self {
            node,
            epoch,
            level,
            synced,
            commit: certain.then_some(synced),
            set,
            change: None,
            copies: BTreeMap::new(),
        }
    }

    /// When a write is committed.
    pub(super) fn level(&self) -> AckLevel {
        self.level
    }

    /// The commit position, or `None` if the graph cannot be served yet.
    pub(super) fn commit(&self) -> Option<CommitPosition> {
        self.commit
    }

    /// The end of the leader's own synced log.
    pub(super) fn end(&self) -> CommitPosition {
        self.synced
    }

    /// The members that must confirm a commit besides the leader itself.
    pub(super) fn others(&self) -> impl Iterator<Item = &ClusterNodeId> {
        self.set.members.iter().filter(|node| **node != self.node)
    }

    /// Whether `node` has asked for a new copy and has confirmed nothing
    /// with it yet.
    pub(super) fn lost_copy(&self, node: &ClusterNodeId) -> bool {
        self.copies
            .get(node)
            .is_some_and(|copy| copy.synced.is_none())
    }

    /// Whether new writes may be planned: the graph is served, and the set
    /// is large enough to commit them.
    pub(super) fn accepts_writes(&self) -> bool {
        self.commit.is_some() && self.enough_members()
    }

    fn enough_members(&self) -> bool {
        match self.level {
            AckLevel::InSync { min_in_sync } => self.set.members.len() >= min_in_sync,
            AckLevel::Leader => true,
        }
    }

    /// Notes that the leader's own log is synced up to `end`.
    pub(super) fn synced(&mut self, end: CommitPosition) {
        self.synced = self.synced.max(end);
    }

    /// Whether no commit may happen without `node`.
    fn waited_for(&self, node: &ClusterNodeId) -> bool {
        let joining = self
            .change
            .as_ref()
            .is_some_and(|change| change.joins && change.node == *node);
        joining || self.set.members.contains(node)
    }

    fn confirmed(&self, node: &ClusterNodeId) -> Option<CommitPosition> {
        self.copies.get(node).and_then(|copy| copy.synced)
    }

    /// Commits what every copy waited for has confirmed, and returns the
    /// commit position if it moved. To call after anything that may move it:
    /// a sync, a fetch, a change of the set (INV-1).
    ///
    /// The caller checks its lease afterwards, before it shows or answers
    /// anything. `O(members)`.
    pub(super) fn advance(&mut self) -> Option<CommitPosition> {
        let reached = match self.level {
            AckLevel::Leader => self.synced,
            AckLevel::InSync { .. } => {
                if !self.enough_members() {
                    return None;
                }
                let joining = self.change.iter().filter(|c| c.joins).map(|c| &c.node);
                let mut reached = self.synced;
                for node in self.set.members.iter().chain(joining) {
                    if *node != self.node {
                        reached = reached.min(self.confirmed(node)?);
                    }
                }
                reached
            }
        };
        let moved = match self.commit {
            Some(commit) => reached > commit,
            // Nothing is appended before the graph is served, so this is the
            // whole log the leader started with.
            None => reached == self.synced,
        };
        if !moved {
            return None;
        }
        self.commit = Some(reached);
        self.commit
    }

    /// Takes in a replica's fetch and decides the answer. `epochs` are those
    /// of the leader's log.
    ///
    /// A fetch counts as a confirmation only if the replica's whole log is
    /// also the leader's. Confirmations may arrive late or twice: within one
    /// copy and epoch a log that agrees only grows, so the highest counts.
    pub(super) fn fetch(&mut self, epochs: &EpochHistory, fetch: &Fetch) -> FetchDecision {
        if fetch.epoch != self.epoch {
            return FetchDecision::Stale;
        }
        let known = self.copies.get(&fetch.node);
        if known.is_some_and(|copy| copy.id != fetch.copy) {
            // Usually a late fetch from a lost copy, whose node no longer
            // waits for the answer.
            return FetchDecision::NewCopy;
        }
        match epochs.agrees_until(self.synced, &fetch.epochs, fetch.end) {
            None => FetchDecision::NewCopy,
            Some(position) if position < fetch.end => FetchDecision::Diverged(position),
            Some(_) => {
                let copy = self.copies.entry(fetch.node.clone()).or_insert(Copy {
                    id: fetch.copy,
                    synced: None,
                });
                copy.synced = copy.synced.max(Some(fetch.end));
                FetchDecision::Records
            }
        }
    }

    /// Allows `node` to start the new copy `id`. From now on only this copy's
    /// fetches count, also when it is refused: the node has no other copy, so
    /// what an earlier one confirmed must not make it a member again.
    ///
    /// # Errors
    ///
    /// [`StillMember`] if a commit may count on the node's old copy
    /// (ADR 0056 decision 4). Nothing commits until the node is removed.
    pub(super) fn start_copy(
        &mut self,
        node: &ClusterNodeId,
        id: CopyId,
    ) -> Result<(), StillMember> {
        self.copies.insert(node.clone(), Copy { id, synced: None });
        if self.waited_for(node) {
            return Err(StillMember);
        }
        Ok(())
    }

    /// Starts adding `node` to the set. The leader waits for it from now on.
    ///
    /// The node must hold everything committed. At level `leader` everything
    /// synced is committed at once, so under constant writes no replica ever
    /// holds it all; and no commit counts on a member. There it is enough
    /// that the node has confirmed something, and the caller judges whether
    /// it keeps up.
    ///
    /// # Errors
    ///
    /// See [`ChangeRefused`].
    pub(super) fn add(&mut self, node: &ClusterNodeId) -> Result<Change, ChangeRefused> {
        let confirmed = self.confirmed(node);
        let behind = match self.level {
            AckLevel::Leader => confirmed.is_none(),
            AckLevel::InSync { .. } => confirmed < Some(self.commit.unwrap_or(self.synced)),
        };
        if self.change.is_none() && !self.set.members.contains(node) && behind {
            return Err(ChangeRefused::Behind);
        }
        self.start_change(node, true)
    }

    /// Starts removing `node` from the set. The leader waits for it until
    /// etcd confirms.
    ///
    /// # Errors
    ///
    /// See [`ChangeRefused`].
    pub(super) fn remove(&mut self, node: &ClusterNodeId) -> Result<Change, ChangeRefused> {
        if *node == self.node {
            return Err(ChangeRefused::Leader);
        }
        self.start_change(node, false)
    }

    fn start_change(&mut self, node: &ClusterNodeId, joins: bool) -> Result<Change, ChangeRefused> {
        if self.change.is_some() {
            return Err(ChangeRefused::InFlight);
        }
        if self.set.members.contains(node) == joins {
            return Err(ChangeRefused::NothingToChange);
        }
        let mut members = self.set.members.clone();
        if joins {
            members.insert(node.clone());
        } else {
            members.remove(node);
        }
        let change = Change {
            node: node.clone(),
            joins,
            against: self.set.revision,
            members,
        };
        self.change = Some(change.clone());
        Ok(change)
    }

    /// The change whose outcome is not known. If its transaction got no
    /// answer, send the same one again: at most one of them can apply.
    pub(super) fn in_flight(&self) -> Option<&Change> {
        self.change.as_ref()
    }

    /// Takes in the set as read from etcd, or as an answered transaction
    /// left it.
    ///
    /// A set at the revision that the change compares does **not** settle
    /// it: the transaction may still be on its way and apply later. Only a
    /// newer revision shows that it applied, or never will. A transaction
    /// refused at the revision it compares means that the claim or the epoch
    /// is gone, and this leader with it.
    pub(super) fn observe(&mut self, set: InSyncSet) {
        if set.revision <= self.set.revision {
            return;
        }
        self.set = set;
        self.change = None;
    }

    /// Takes in a set like [`observe`](Self::observe), with the level that
    /// the same record holds. Returns whether it is news.
    ///
    /// What is committed stays so. A graph that goes from level `leader` to
    /// `in_sync` must start with a set of the leader alone, because a member
    /// may lack writes that were acknowledged without it.
    pub(super) fn observe_setting(&mut self, set: InSyncSet, level: AckLevel) -> bool {
        let newer = set.revision > self.set.revision;
        if newer {
            self.level = level;
            self.observe(set);
        }
        newer
    }

    /// The rule of [`observe`](Self::observe) left out, for the simulation.
    #[cfg(test)]
    pub(super) fn forget_change_for_test(&mut self, set: InSyncSet) {
        self.set = set;
        self.change = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(id: &str) -> ClusterNodeId {
        ClusterNodeId::new(id).unwrap()
    }

    fn p(position: u64) -> CommitPosition {
        CommitPosition::new(position)
    }

    fn set(revision: u64, members: &[&str]) -> InSyncSet {
        InSyncSet {
            revision: Revision::new(revision),
            members: members.iter().map(|id| n(id)).collect(),
        }
    }

    const IN_SYNC: AckLevel = AckLevel::InSync { min_in_sync: 2 };

    /// The leader `a` of epoch 3, whose log is in epoch 3 from position 0.
    fn leader(level: AckLevel, members: &[&str], synced: u64, known: u64) -> Leader {
        let set = set(1, members);
        Leader::new(n("a"), Epoch::new(3), level, set, p(synced), p(known))
    }

    fn epochs() -> EpochHistory {
        EpochHistory::new(p(0), 3)
    }

    fn fetch(leader: &mut Leader, node: &str, copy: u128, end: u64) -> FetchDecision {
        let fetch = Fetch {
            node: n(node),
            epoch: Epoch::new(3),
            copy: CopyId(copy),
            end: p(end),
            epochs: epochs(),
        };
        leader.fetch(&epochs(), &fetch)
    }

    #[test]
    fn a_commit_needs_every_member_and_enough_of_them() {
        let mut l = leader(IN_SYNC, &["a", "b", "c"], 4, 4);
        assert!(l.accepts_writes());
        l.synced(p(7));
        assert_eq!(l.advance(), None);
        fetch(&mut l, "b", 1, 7);
        assert_eq!(l.advance(), None, "c has confirmed nothing");
        fetch(&mut l, "c", 2, 5);
        assert_eq!(l.advance(), Some(p(5)));
        assert_eq!(l.advance(), None);
        // A late confirmation takes nothing back.
        fetch(&mut l, "c", 2, 7);
        fetch(&mut l, "c", 2, 5);
        assert_eq!(l.advance(), Some(p(7)));

        // Alone, nothing commits, and reads go on.
        let mut l = leader(IN_SYNC, &["a"], 4, 4);
        l.synced(p(5));
        assert_eq!((l.advance(), l.commit()), (None, Some(p(4))));
        assert!(!l.accepts_writes());
        // At level `leader` its own sync is enough.
        let mut l = leader(AckLevel::Leader, &["a"], 4, 0);
        assert!(l.accepts_writes());
        l.synced(p(5));
        assert_eq!(l.advance(), Some(p(5)));
    }

    #[test]
    fn a_leader_in_doubt_serves_only_once_its_whole_log_is_committed() {
        let mut l = leader(IN_SYNC, &["a"], 4, 3);
        assert_eq!(l.commit(), None);
        assert!(!l.accepts_writes());
        fetch(&mut l, "b", 1, 3);
        assert_eq!(l.add(&n("b")), Err(ChangeRefused::Behind));
        fetch(&mut l, "b", 1, 4);
        let change = l.add(&n("b")).unwrap();
        assert_eq!(l.advance(), None, "etcd has not confirmed b");
        l.observe(InSyncSet {
            revision: Revision::new(2),
            members: change.members,
        });
        assert_eq!(l.advance(), Some(p(4)));
        assert!(l.accepts_writes());

        let mut l = leader(IN_SYNC, &["a", "b"], 4, 3);
        fetch(&mut l, "b", 1, 3);
        assert_eq!(l.advance(), None, "a part of the log is not enough");
    }

    #[test]
    fn a_joining_node_is_waited_for_until_its_change_is_settled() {
        let mut l = leader(IN_SYNC, &["a", "b"], 4, 4);
        fetch(&mut l, "b", 1, 4);
        assert_eq!(l.add(&n("c")), Err(ChangeRefused::Behind));
        fetch(&mut l, "c", 2, 4);
        let change = l.add(&n("c")).unwrap();
        assert_eq!(change.against, Revision::new(1));
        assert_eq!(change.members, set(0, &["a", "b", "c"]).members);
        assert_eq!(l.in_flight(), Some(&change));
        assert_eq!(l.remove(&n("b")), Err(ChangeRefused::InFlight));
        l.synced(p(5));
        fetch(&mut l, "b", 1, 5);
        assert_eq!(l.advance(), None);
        // The record is unchanged: the transaction may still be on its way.
        l.observe(set(1, &["a", "b"]));
        assert_eq!(l.advance(), None);
        // Another write of the record makes it impossible.
        l.observe(set(2, &["a", "b"]));
        assert_eq!(l.advance(), Some(p(5)));

        fetch(&mut l, "c", 2, 5);
        assert_eq!(l.in_flight(), None);
        // An older read changes nothing.
        l.observe(set(1, &["a", "c"]));
        assert_eq!(l.add(&n("b")), Err(ChangeRefused::NothingToChange));
    }

    #[test]
    fn a_leaving_node_is_waited_for_until_etcd_confirms() {
        let mut l = leader(IN_SYNC, &["a", "b", "c"], 4, 4);
        l.synced(p(5));
        fetch(&mut l, "b", 1, 5);
        assert_eq!(l.remove(&n("a")), Err(ChangeRefused::Leader));
        assert_eq!(l.remove(&n("d")), Err(ChangeRefused::NothingToChange));
        let change = l.remove(&n("c")).unwrap();
        assert_eq!(l.advance(), None);
        assert_eq!(l.start_copy(&n("c"), CopyId(9)), Err(StillMember));
        l.observe(InSyncSet {
            revision: Revision::new(2),
            members: change.members,
        });
        assert_eq!(l.advance(), Some(p(5)));
        assert_eq!(l.start_copy(&n("c"), CopyId(9)), Ok(()));
    }

    #[test]
    fn a_member_that_lost_its_copy_does_not_come_back_without_one() {
        let mut l = leader(IN_SYNC, &["a", "b"], 4, 4);
        fetch(&mut l, "b", 1, 4);
        assert_eq!(l.start_copy(&n("b"), CopyId(2)), Err(StillMember));
        l.synced(p(5));
        // Late, from the copy that was lost.
        assert_eq!(fetch(&mut l, "b", 1, 5), FetchDecision::NewCopy);
        assert_eq!(l.advance(), None);
        l.observe(set(2, &["a"]));
        assert_eq!(l.add(&n("b")), Err(ChangeRefused::Behind));
        assert_eq!(l.start_copy(&n("b"), CopyId(3)), Ok(()));
        fetch(&mut l, "b", 3, 5);
        assert!(l.add(&n("b")).is_ok());
    }

    #[test]
    fn only_confirmations_of_the_current_copy_and_epoch_count() {
        let mut l = leader(IN_SYNC, &["a", "b"], 4, 4);
        assert_eq!(fetch(&mut l, "c", 2, 4), FetchDecision::Records);
        l.start_copy(&n("c"), CopyId(3)).unwrap();
        // The copy that was lost confirmed more than the new one has.
        assert_eq!(fetch(&mut l, "c", 2, 4), FetchDecision::NewCopy);
        assert_eq!(l.add(&n("c")), Err(ChangeRefused::Behind));
        assert_eq!(fetch(&mut l, "c", 3, 2), FetchDecision::Records);
        assert_eq!(l.add(&n("c")), Err(ChangeRefused::Behind));
        fetch(&mut l, "c", 3, 4);
        assert!(l.add(&n("c")).is_ok());

        let mut other = Fetch {
            node: n("d"),
            epoch: Epoch::new(2),
            copy: CopyId(4),
            end: p(4),
            epochs: epochs(),
        };
        assert_eq!(l.fetch(&epochs(), &other), FetchDecision::Stale);
        // A log that parts from the leader's, or has nothing in common.
        other.epoch = Epoch::new(3);
        other.epochs = EpochHistory::new(p(0), 2);
        let mut own = EpochHistory::new(p(0), 2);
        own.record(p(2), 3);
        assert_eq!(l.fetch(&own, &other), FetchDecision::Diverged(p(2)));
        let late = EpochHistory::new(p(3), 3);
        assert_eq!(l.fetch(&late, &other), FetchDecision::NewCopy);
        assert_eq!(l.add(&n("d")), Err(ChangeRefused::InFlight));
    }

    /// Lowering the level commits what waits. Raising it again takes nothing
    /// back, and nothing commits until a replica has everything.
    #[test]
    fn the_level_changes_with_the_record() {
        let mut l = leader(IN_SYNC, &["a"], 4, 4);
        l.synced(p(6));
        assert_eq!(l.advance(), None);
        assert!(!l.observe_setting(set(1, &["a"]), AckLevel::Leader), "old");
        assert_eq!(l.advance(), None);
        assert!(l.observe_setting(set(2, &["a"]), AckLevel::Leader));
        assert_eq!(l.advance(), Some(p(6)));
        assert!(l.accepts_writes());

        fetch(&mut l, "b", 1, 5);
        assert!(l.observe_setting(set(3, &["a"]), IN_SYNC));
        assert_eq!(l.commit(), Some(p(6)));
        assert!(!l.accepts_writes());
        assert_eq!(l.add(&n("b")), Err(ChangeRefused::Behind));
        fetch(&mut l, "b", 1, 6);
        assert!(l.add(&n("b")).is_ok());
    }
}
