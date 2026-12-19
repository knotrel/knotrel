//! An etcd-like key-value store with the role-based access control of
//! layout 2 ([ADR 0037](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0037-per-node-write-isolation.md)
//! decision 1).
//!
//! What it models, because the protocol's safety depends on it:
//!
//! - one global revision that grows by one per successful write
//!   transaction (or lease expiry that deletes keys);
//! - per key: its value, create revision, modification revision and the
//!   lease it is bound to;
//! - a transaction is a list of compares on any key (a node may compare
//!   what it may only read, decision 2) and a list of puts and deletes,
//!   applied atomically at one new revision, or not at all;
//! - **authorization:** node `x` may write only keys under `n/x/` (the
//!   trailing `/` keeps `n1` from covering `n10`); the operator writes
//!   `admin/`; everyone reads everything; a node whose write role was
//!   removed writes nothing (ADR 0033 decision 6, "revoke ownership");
//! - **leases:** expiry deletes every bound key in one revision; keep-alives
//!   are *not* authorized, so any principal can renew any lease (ADR 0035,
//!   Verification); a lease revoke needs write permission on every key bound
//!   to it, as etcd checks, so a node that binds its own keys to another
//!   node's lease makes that node's graceful revoke fail (ADR 0037
//!   decision 6, residual);
//! - **`--max-txn-ops`:** etcd refuses a transaction whose compares, or
//!   whose operations, number more than the limit (default 128).
//!
//! # Partial snapshots
//!
//! The etcd implementation runs the same reader and transaction code on a
//! [`Kv::partial`] snapshot: the keys, prefixes and leases it read from
//! etcd at one revision. Every point read, range or lease lookup that the
//! snapshot cannot answer is recorded as a [`Miss`] (and answered as
//! absent); the caller reads what is missing at the same revision and runs
//! the code again, until a run misses nothing. Such a run read only what
//! the snapshot holds, so its result is the result on the whole store at
//! that revision. Clones share the record of misses.
//!
//! Complexity: point operations are `O(log n)` in the number of keys;
//! lease expiry scans every key (`O(n)`), which is acceptable for test
//! infrastructure.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use crate::ids::{ClusterNodeId, LeaseId};

use super::values::Value;

/// etcd's default `--max-txn-ops`.
pub(crate) const DEFAULT_MAX_TXN_OPS: usize = 128;

/// Who sends a request: a node, by its own etcd user, or the operator.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Principal {
    Node(ClusterNodeId),
    Operator,
}

impl Principal {
    /// Whether this principal may write `key`.
    fn may_write(&self, key: &str, revoked: &BTreeSet<ClusterNodeId>) -> bool {
        match self {
            Self::Node(node) => {
                !revoked.contains(node)
                    && key
                        .strip_prefix("n/")
                        .and_then(|rest| rest.strip_prefix(node.as_str()))
                        .is_some_and(|rest| rest.starts_with('/'))
            }
            Self::Operator => key.starts_with("admin/"),
        }
    }
}

/// One stored key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Entry {
    pub(crate) value: Value,
    pub(crate) create_rev: u64,
    pub(crate) mod_rev: u64,
    pub(crate) lease: Option<LeaseId>,
}

/// A compare: the key's modification revision equals the given one (0
/// means the key is absent). Every guard of the protocol is of this form:
/// a transaction compares the revision of everything it read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Cmp {
    pub(crate) key: String,
    pub(crate) mod_rev: u64,
}

/// A write of a transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    Put {
        key: String,
        value: Value,
        lease: Option<LeaseId>,
    },
    Delete {
        key: String,
    },
}

impl Op {
    pub(crate) fn key(&self) -> &str {
        match self {
            Self::Put { key, .. } | Self::Delete { key } => key,
        }
    }
}

/// One transaction by one principal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Txn {
    pub(crate) actor: Principal,
    pub(crate) cmps: Vec<Cmp>,
    pub(crate) ops: Vec<Op>,
}

/// Why a transaction was refused; it changed nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TxnError {
    /// etcd's "permission denied": a write outside the principal's range.
    PermissionDenied(String),
    /// A compare failed: something read before the transaction changed.
    CompareFailed,
    /// A put names a lease that does not exist.
    LeaseNotFound(LeaseId),
    /// More compares or operations than `--max-txn-ops`.
    TooManyOps(usize),
    /// etcd refuses a key named twice in one transaction.
    DuplicateKey(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LeaseState {
    pub(crate) ttl_ms: u64,
    pub(crate) expires_at_ms: u64,
}

/// What a partial snapshot could not answer.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Misses {
    /// Point keys never read.
    pub(crate) keys: BTreeSet<String>,
    /// Prefixes never ranged over.
    pub(crate) prefixes: BTreeSet<String>,
    /// Leases whose liveness was never asked.
    pub(crate) leases: BTreeSet<LeaseId>,
}

impl Misses {
    pub(crate) fn is_empty(&self) -> bool {
        self.keys.is_empty() && self.prefixes.is_empty() && self.leases.is_empty()
    }
}

/// One lookup a partial snapshot could not answer.
#[derive(Debug)]
enum Miss<'a> {
    Key(&'a str),
    Prefix(&'a str),
    Lease(LeaseId),
}

/// What a partial snapshot holds, and what it was asked for and lacks.
#[derive(Debug, Default)]
pub(crate) struct Partial {
    /// Point keys read (present or absent).
    pub(crate) keys: BTreeSet<String>,
    /// Prefixes read completely.
    pub(crate) prefixes: BTreeSet<String>,
    /// Leases whose liveness was asked (the live ones are in the store's
    /// leases).
    pub(crate) leases: BTreeSet<LeaseId>,
    misses: Mutex<Misses>,
}

impl Partial {
    /// What a snapshot read: `keys` (present or absent), whole
    /// `prefixes`, and the liveness of `leases`.
    pub(crate) fn new(
        keys: BTreeSet<String>,
        prefixes: BTreeSet<String>,
        leases: BTreeSet<LeaseId>,
    ) -> Self {
        Self {
            keys,
            prefixes,
            leases,
            misses: Mutex::default(),
        }
    }

    fn covers(&self, key: &str) -> bool {
        self.keys.contains(key) || self.covered_by_prefix(key)
    }

    fn covered_by_prefix(&self, key: &str) -> bool {
        // Few prefixes are read per snapshot (one per node namespace at
        // most), so a linear scan is enough.
        self.prefixes
            .iter()
            .any(|prefix| key.starts_with(prefix.as_str()))
    }

    fn miss(&self, miss: Miss<'_>) {
        let mut misses = self.misses.lock().unwrap_or_else(PoisonError::into_inner);
        match miss {
            Miss::Key(key) => {
                misses.keys.insert(key.to_owned());
            }
            Miss::Prefix(prefix) => {
                misses.prefixes.insert(prefix.to_owned());
            }
            Miss::Lease(lease) => {
                misses.leases.insert(lease);
            }
        }
    }

    /// The misses recorded so far, emptied.
    pub(crate) fn take_misses(&self) -> Misses {
        std::mem::take(&mut *self.misses.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// The store.
#[derive(Clone, Debug)]
pub(crate) struct Kv {
    rev: u64,
    map: BTreeMap<String, Entry>,
    leases: BTreeMap<LeaseId, LeaseState>,
    next_lease: u64,
    /// Nodes whose write role the operator removed.
    revoked: BTreeSet<ClusterNodeId>,
    /// The node users that exist (etcd users created by the operator). A
    /// reader enumerates node namespaces from this set.
    users: BTreeSet<ClusterNodeId>,
    pub(crate) max_txn_ops: usize,
    /// Set for a partial snapshot (see the module documentation).
    partial: Option<Arc<Partial>>,
    /// Whether this store records its events (tests; never a clone).
    #[cfg(test)]
    recording: recording::Flag,
}

/// The event log of a store, for replaying a model run against etcd
/// (`etcd::layout2::replay`). Only the store [`recording::start`] marks
/// records, never one of its clones (the adapter projects transactions
/// on clones).
#[cfg(test)]
pub(crate) mod recording {
    use std::cell::RefCell;

    use super::{ClusterNodeId, LeaseId, Principal, Txn, TxnError, Value};

    /// One event of the store, with the result the model gave it.
    #[derive(Clone, Debug)]
    pub(crate) enum Event {
        AddUser(ClusterNodeId),
        WriteRole(ClusterNodeId, bool),
        Grant {
            lease: LeaseId,
            ttl_ms: u64,
        },
        Revoke {
            actor: Principal,
            lease: LeaseId,
            result: Result<Vec<String>, TxnError>,
        },
        EndLease {
            lease: LeaseId,
            keys: Vec<String>,
        },
        Seed {
            key: String,
            value: Value,
        },
        Apply {
            txn: Txn,
            result: Result<u64, TxnError>,
        },
    }

    #[derive(Debug, Default)]
    pub(crate) struct Flag(pub(crate) bool);

    impl Clone for Flag {
        fn clone(&self) -> Self {
            Self(false)
        }
    }

    thread_local! {
        static LOG: RefCell<Option<Vec<Event>>> = const { RefCell::new(None) };
        static NEXT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    /// Starts recording on this thread: the next store created records.
    pub(crate) fn start_with_next_store() {
        NEXT.with(|next| next.set(true));
        LOG.with(|log| *log.borrow_mut() = Some(Vec::new()));
    }

    /// Whether a new store records (once per start).
    pub(super) fn new_store() -> Flag {
        Flag(NEXT.with(|next| next.replace(false)))
    }

    /// Stops recording on this thread and returns the events.
    pub(crate) fn take() -> Vec<Event> {
        LOG.with(|log| log.borrow_mut().take()).unwrap_or_default()
    }

    pub(super) fn push(flag: &Flag, event: impl FnOnce() -> Event) {
        if flag.0 {
            LOG.with(|log| {
                if let Some(log) = log.borrow_mut().as_mut() {
                    log.push(event());
                }
            });
        }
    }
}

impl Default for Kv {
    fn default() -> Self {
        Self {
            rev: 0,
            map: BTreeMap::new(),
            leases: BTreeMap::new(),
            next_lease: 0,
            revoked: BTreeSet::new(),
            users: BTreeSet::new(),
            max_txn_ops: DEFAULT_MAX_TXN_OPS,
            partial: None,
            #[cfg(test)]
            recording: recording::new_store(),
        }
    }
}

impl Kv {
    /// A partial snapshot at `revision`: `entries` are the keys found
    /// among those `partial` lists, `live_leases` the leases found alive
    /// (with their time to live) among those it asked about, and `users`
    /// the provisioned nodes. Nothing in it is ever written back: the etcd
    /// implementation only reads it and translates the transactions built
    /// from it.
    pub(crate) fn partial(
        revision: u64,
        entries: BTreeMap<String, Entry>,
        live_leases: BTreeMap<LeaseId, u64>,
        users: BTreeSet<ClusterNodeId>,
        max_txn_ops: usize,
        partial: Arc<Partial>,
    ) -> Self {
        Self {
            rev: revision,
            map: entries,
            leases: live_leases
                .into_iter()
                .map(|(lease, ttl_ms)| {
                    (
                        lease,
                        LeaseState {
                            ttl_ms,
                            expires_at_ms: u64::MAX,
                        },
                    )
                })
                .collect(),
            next_lease: 0,
            revoked: BTreeSet::new(),
            users,
            max_txn_ops,
            partial: Some(partial),
            #[cfg(test)]
            recording: recording::Flag::default(),
        }
    }

    /// A whole store mirroring etcd at `revision` (the routing watch of
    /// layout 2 on etcd, `etcd::layout2::mirror`): `entries` are every key
    /// under the prefix and `users` the provisioned nodes. Leases are not
    /// mirrored: the reader rule the mirror runs never asks about one, and
    /// etcd deletes a lease's keys when it ends.
    pub(crate) fn mirror(
        revision: u64,
        entries: BTreeMap<String, Entry>,
        users: BTreeSet<ClusterNodeId>,
        max_txn_ops: usize,
    ) -> Self {
        Self {
            rev: revision,
            map: entries,
            leases: BTreeMap::new(),
            next_lease: 0,
            revoked: BTreeSet::new(),
            users,
            max_txn_ops,
            partial: None,
            #[cfg(test)]
            recording: recording::Flag::default(),
        }
    }

    /// Applies one change etcd reported to a mirror: `entry` is the key's
    /// new state, `None` once deleted. Returns the previous state.
    pub(crate) fn mirror_set(&mut self, key: &str, entry: Option<Entry>) -> Option<Entry> {
        debug_assert!(
            self.partial.is_none(),
            "a partial snapshot is never written"
        );
        match entry {
            Some(entry) => self.map.insert(key.to_owned(), entry),
            None => self.map.remove(key),
        }
    }

    /// Moves a mirror to `revision`, with the provisioned nodes `users`.
    pub(crate) fn mirror_at(&mut self, revision: u64, users: BTreeSet<ClusterNodeId>) {
        self.rev = self.rev.max(revision);
        self.users = users;
    }

    /// The record of what this partial snapshot lacks; `None` for a whole
    /// store.
    pub(crate) fn partial_state(&self) -> Option<&Arc<Partial>> {
        self.partial.as_ref()
    }

    pub(crate) fn revision(&self) -> u64 {
        self.rev
    }

    pub(crate) fn get(&self, key: &str) -> Option<&Entry> {
        if let Some(partial) = &self.partial
            && !partial.covers(key)
        {
            partial.miss(Miss::Key(key));
        }
        self.map.get(key)
    }

    pub(crate) fn mod_rev(&self, key: &str) -> u64 {
        self.get(key).map_or(0, |entry| entry.mod_rev)
    }

    /// Every key under `prefix`, in key order.
    pub(crate) fn range<'a>(
        &'a self,
        prefix: &'a str,
    ) -> impl Iterator<Item = (&'a String, &'a Entry)> + 'a {
        if let Some(partial) = &self.partial
            && !partial.covered_by_prefix(prefix)
        {
            partial.miss(Miss::Prefix(prefix));
        }
        self.map
            .range(prefix.to_owned()..)
            .take_while(move |(key, _)| key.starts_with(prefix))
    }

    pub(crate) fn users(&self) -> &BTreeSet<ClusterNodeId> {
        &self.users
    }

    /// Creates a node's etcd user (the operator's provisioning step).
    pub(crate) fn add_user(&mut self, node: ClusterNodeId) {
        #[cfg(test)]
        recording::push(&self.recording, || recording::Event::AddUser(node.clone()));
        self.users.insert(node);
    }

    /// Removes or restores a node's write role (`user revoke-role`).
    #[cfg(test)]
    pub(crate) fn set_write_role(&mut self, node: &ClusterNodeId, granted: bool) {
        recording::push(&self.recording, || {
            recording::Event::WriteRole(node.clone(), granted)
        });
        if granted {
            self.revoked.remove(node);
        } else {
            self.revoked.insert(node.clone());
        }
    }

    pub(crate) fn may_write(&self, actor: &Principal, key: &str) -> bool {
        actor.may_write(key, &self.revoked)
    }

    // ----- Leases ---------------------------------------------------------

    pub(crate) fn grant(&mut self, ttl_ms: u64, now_ms: u64) -> LeaseId {
        self.next_lease += 1;
        let lease = LeaseId::new(self.next_lease);
        self.leases.insert(
            lease,
            LeaseState {
                ttl_ms,
                expires_at_ms: now_ms.saturating_add(ttl_ms),
            },
        );
        #[cfg(test)]
        recording::push(&self.recording, || recording::Event::Grant {
            lease,
            ttl_ms,
        });
        lease
    }

    #[cfg(test)]
    pub(crate) fn lease(&self, lease: LeaseId) -> Option<&LeaseState> {
        self.leases.get(&lease)
    }

    pub(crate) fn lease_alive(&self, lease: LeaseId) -> bool {
        self.asked_lease(lease);
        self.leases.contains_key(&lease)
    }

    fn asked_lease(&self, lease: LeaseId) {
        if let Some(partial) = &self.partial
            && !partial.leases.contains(&lease)
        {
            partial.miss(Miss::Lease(lease));
        }
    }

    /// Renews `lease`, whoever asks: etcd does not authorize keep-alives.
    pub(crate) fn keep_alive(&mut self, lease: LeaseId, now_ms: u64) -> Option<u64> {
        let state = self.leases.get_mut(&lease)?;
        state.expires_at_ms = now_ms.saturating_add(state.ttl_ms);
        Some(state.ttl_ms)
    }

    /// Revokes `lease`, deleting its keys in one revision. etcd requires
    /// write permission on every key bound to it. Revoking a lease that no
    /// longer exists succeeds. Returns the keys deleted.
    #[cfg(test)]
    pub(crate) fn revoke(
        &mut self,
        actor: &Principal,
        lease: LeaseId,
    ) -> Result<Vec<String>, TxnError> {
        let flag = std::mem::take(&mut self.recording);
        let result = self.revoke_unrecorded(actor, lease);
        self.recording = flag;
        recording::push(&self.recording, || recording::Event::Revoke {
            actor: actor.clone(),
            lease,
            result: result.clone(),
        });
        result
    }

    #[cfg(test)]
    fn revoke_unrecorded(
        &mut self,
        actor: &Principal,
        lease: LeaseId,
    ) -> Result<Vec<String>, TxnError> {
        if !self.leases.contains_key(&lease) {
            return Ok(Vec::new());
        }
        if let Some(key) = self
            .map
            .iter()
            .find(|(key, entry)| entry.lease == Some(lease) && !self.may_write(actor, key))
            .map(|(key, _)| key.clone())
        {
            return Err(TxnError::PermissionDenied(key));
        }
        Ok(self.end_lease(lease))
    }

    /// Ends `lease` as etcd's clock or root would: no permission check.
    pub(crate) fn end_lease(&mut self, lease: LeaseId) -> Vec<String> {
        let keys = self.end_lease_unrecorded(lease);
        #[cfg(test)]
        recording::push(&self.recording, || recording::Event::EndLease {
            lease,
            keys: keys.clone(),
        });
        keys
    }

    fn end_lease_unrecorded(&mut self, lease: LeaseId) -> Vec<String> {
        if self.leases.remove(&lease).is_none() {
            return Vec::new();
        }
        let keys: Vec<String> = self
            .map
            .iter()
            .filter(|(_, entry)| entry.lease == Some(lease))
            .map(|(key, _)| key.clone())
            .collect();
        if !keys.is_empty() {
            self.rev += 1;
            for key in &keys {
                self.map.remove(key);
            }
        }
        keys
    }

    /// Expires the leases due at `now_ms`; returns the deleted keys of each
    /// expiry, with the revision it took.
    pub(crate) fn expire(&mut self, now_ms: u64) -> Vec<(u64, Vec<String>)> {
        let due: Vec<LeaseId> = self
            .leases
            .iter()
            .filter(|(_, state)| now_ms >= state.expires_at_ms)
            .map(|(lease, _)| *lease)
            .collect();
        due.into_iter()
            .filter_map(|lease| {
                let keys = self.end_lease(lease);
                (!keys.is_empty()).then_some((self.rev, keys))
            })
            .collect()
    }

    /// Writes `key` as the operator's provisioning does before the nodes
    /// use it: outside the revision sequence of the cluster's transactions,
    /// at the current revision (at least 1, so that it never reads as
    /// absent in a compare).
    pub(crate) fn seed(&mut self, key: String, value: Value) {
        #[cfg(test)]
        recording::push(&self.recording, || recording::Event::Seed {
            key: key.clone(),
            value: value.clone(),
        });
        let rev = self.rev.max(1);
        let create_rev = self.map.get(&key).map_or(rev, |entry| entry.create_rev);
        self.map.insert(
            key,
            Entry {
                value,
                create_rev,
                mod_rev: rev,
                lease: None,
            },
        );
    }

    // ----- Transactions ---------------------------------------------------

    /// Checks a transaction without applying it.
    pub(crate) fn check(&self, txn: &Txn) -> Result<(), TxnError> {
        let ops = txn.cmps.len().max(txn.ops.len());
        if ops > self.max_txn_ops {
            return Err(TxnError::TooManyOps(ops));
        }
        let mut seen = BTreeSet::new();
        for op in &txn.ops {
            if !seen.insert(op.key()) {
                return Err(TxnError::DuplicateKey(op.key().to_owned()));
            }
            if !self.may_write(&txn.actor, op.key()) {
                return Err(TxnError::PermissionDenied(op.key().to_owned()));
            }
            if let Op::Put {
                lease: Some(lease), ..
            } = op
                && !self.lease_alive(*lease)
            {
                return Err(TxnError::LeaseNotFound(*lease));
            }
        }
        if txn
            .cmps
            .iter()
            .any(|cmp| self.mod_rev(&cmp.key) != cmp.mod_rev)
        {
            return Err(TxnError::CompareFailed);
        }
        Ok(())
    }

    /// Applies a transaction at one new revision, or refuses it and changes
    /// nothing. A transaction with no operation changes nothing and keeps
    /// the revision, as etcd does.
    pub(crate) fn apply(&mut self, txn: &Txn) -> Result<u64, TxnError> {
        let result = self.apply_unrecorded(txn);
        #[cfg(test)]
        recording::push(&self.recording, || recording::Event::Apply {
            txn: txn.clone(),
            result: result.clone(),
        });
        result
    }

    fn apply_unrecorded(&mut self, txn: &Txn) -> Result<u64, TxnError> {
        self.check(txn)?;
        if txn.ops.is_empty() {
            return Ok(self.rev);
        }
        self.rev += 1;
        let rev = self.rev;
        for op in &txn.ops {
            match op {
                Op::Put { key, value, lease } => {
                    let create_rev = self.map.get(key).map_or(rev, |entry| entry.create_rev);
                    self.map.insert(
                        key.clone(),
                        Entry {
                            value: value.clone(),
                            create_rev,
                            mod_rev: rev,
                            lease: *lease,
                        },
                    );
                }
                Op::Delete { key } => {
                    self.map.remove(key);
                }
            }
        }
        Ok(rev)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str) -> ClusterNodeId {
        ClusterNodeId::new(id).unwrap()
    }

    fn put(key: &str) -> Op {
        Op::Put {
            key: key.to_owned(),
            value: Value::Mark,
            lease: None,
        }
    }

    #[test]
    fn a_key_appears_once_per_transaction_and_an_empty_one_keeps_the_revision() {
        let mut kv = Kv::default();
        let n1 = Principal::Node(node("n1"));
        assert_eq!(
            kv.apply(&Txn {
                actor: n1.clone(),
                cmps: vec![],
                ops: vec![put("n/n1/graphs/g"), put("n/n1/graphs/g")],
            }),
            Err(TxnError::DuplicateKey("n/n1/graphs/g".into()))
        );
        assert_eq!(kv.apply(&txn_of(&n1, put("n/n1/graphs/g"))), Ok(1));
        assert_eq!(
            kv.apply(&Txn {
                actor: n1,
                cmps: vec![],
                ops: vec![],
            }),
            Ok(1)
        );
    }

    fn txn_of(actor: &Principal, op: Op) -> Txn {
        Txn {
            actor: actor.clone(),
            cmps: vec![],
            ops: vec![op],
        }
    }

    #[test]
    fn a_node_writes_only_its_own_prefix() {
        let mut kv = Kv::default();
        let n1 = Principal::Node(node("n1"));
        let txn = |key: &str| Txn {
            actor: n1.clone(),
            cmps: vec![],
            ops: vec![put(key)],
        };
        assert_eq!(kv.apply(&txn("n/n1/graphs/g")), Ok(1));
        // `n1` does not cover `n10`.
        assert_eq!(
            kv.apply(&txn("n/n10/graphs/g")),
            Err(TxnError::PermissionDenied("n/n10/graphs/g".into()))
        );
        assert!(kv.apply(&txn("admin/keys/n1/k")).is_err());
        assert!(
            kv.apply(&Txn {
                actor: Principal::Operator,
                cmps: vec![],
                ops: vec![put("admin/keys/n1/k")],
            })
            .is_ok()
        );
        kv.set_write_role(&node("n1"), false);
        assert!(kv.apply(&txn("n/n1/graphs/g")).is_err());
    }

    #[test]
    fn compares_guard_and_limits_apply() {
        let mut kv = Kv::default();
        let n1 = Principal::Node(node("n1"));
        kv.apply(&Txn {
            actor: n1.clone(),
            cmps: vec![],
            ops: vec![put("n/n1/a")],
        })
        .unwrap();
        let stale = Txn {
            actor: n1.clone(),
            cmps: vec![Cmp {
                key: "n/n1/a".into(),
                mod_rev: 0,
            }],
            ops: vec![put("n/n1/b")],
        };
        assert_eq!(kv.apply(&stale), Err(TxnError::CompareFailed));
        kv.max_txn_ops = 1;
        let big = Txn {
            actor: n1.clone(),
            cmps: vec![],
            ops: vec![put("n/n1/b"), put("n/n1/c")],
        };
        assert_eq!(kv.apply(&big), Err(TxnError::TooManyOps(2)));
        let duplicate = Txn {
            actor: n1,
            cmps: vec![],
            ops: vec![put("n/n1/b")],
        };
        kv.max_txn_ops = DEFAULT_MAX_TXN_OPS;
        assert!(kv.apply(&duplicate).is_ok());
    }

    #[test]
    fn a_partial_snapshot_records_what_it_lacks() {
        let state = Arc::new(Partial {
            keys: ["n/a/x".to_owned(), "n/a/gone".to_owned()].into(),
            prefixes: ["n/b/".to_owned()].into(),
            leases: [LeaseId::new(7)].into(),
            ..Partial::default()
        });
        let entry = |rev| Entry {
            value: Value::Mark,
            create_rev: rev,
            mod_rev: rev,
            lease: None,
        };
        let kv = Kv::partial(
            9,
            [
                ("n/a/x".to_owned(), entry(3)),
                ("n/b/y".to_owned(), entry(4)),
            ]
            .into(),
            [(LeaseId::new(7), 10_000)].into(),
            [node("a"), node("b")].into(),
            DEFAULT_MAX_TXN_OPS,
            Arc::clone(&state),
        );
        // Covered: no miss.
        assert_eq!(kv.mod_rev("n/a/x"), 3);
        assert_eq!(kv.mod_rev("n/a/gone"), 0);
        assert_eq!(kv.mod_rev("n/b/y"), 4);
        assert_eq!(kv.range("n/b/").count(), 1);
        assert_eq!(kv.range("n/b/y").count(), 1);
        assert!(kv.lease_alive(LeaseId::new(7)));
        assert!(state.take_misses().is_empty());
        // Not covered: answered as absent, and recorded, by clones too.
        let clone = kv.clone();
        assert!(clone.get("n/a/other").is_none());
        assert_eq!(clone.range("n/c/").count(), 0);
        assert!(!clone.lease_alive(LeaseId::new(8)));
        let misses = state.take_misses();
        assert_eq!(misses.keys, ["n/a/other".to_owned()].into());
        assert_eq!(misses.prefixes, ["n/c/".to_owned()].into());
        assert_eq!(misses.leases, [LeaseId::new(8)].into());
        assert!(state.take_misses().is_empty());
    }

    #[test]
    fn keep_alives_are_not_authorized_but_revokes_are() {
        let mut kv = Kv::default();
        let lease = kv.grant(10_000, 0);
        // Anyone renews.
        assert_eq!(kv.keep_alive(lease, 5_000), Some(10_000));
        // n2 binds its own key to n1's lease: n1's revoke then fails.
        kv.apply(&Txn {
            actor: Principal::Node(node("n2")),
            cmps: vec![],
            ops: vec![Op::Put {
                key: "n/n2/x".into(),
                value: Value::Mark,
                lease: Some(lease),
            }],
        })
        .unwrap();
        assert!(matches!(
            kv.revoke(&Principal::Node(node("n1")), lease),
            Err(TxnError::PermissionDenied(_))
        ));
        // Expiry needs no permission and deletes the keys in one revision.
        let before = kv.revision();
        let expired = kv.expire(15_000);
        assert_eq!(expired, vec![(before + 1, vec!["n/n2/x".to_owned()])]);
    }
}
