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
//! Complexity: point operations are `O(log n)` in the number of keys;
//! lease expiry scans every key (`O(n)`), which is acceptable for test
//! infrastructure.

use std::collections::{BTreeMap, BTreeSet};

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
        }
    }
}

impl Kv {
    pub(crate) fn revision(&self) -> u64 {
        self.rev
    }

    pub(crate) fn get(&self, key: &str) -> Option<&Entry> {
        self.map.get(key)
    }

    pub(crate) fn mod_rev(&self, key: &str) -> u64 {
        self.map.get(key).map_or(0, |entry| entry.mod_rev)
    }

    /// Every key under `prefix`, in key order.
    pub(crate) fn range<'a>(
        &'a self,
        prefix: &'a str,
    ) -> impl Iterator<Item = (&'a String, &'a Entry)> + 'a {
        self.map
            .range(prefix.to_owned()..)
            .take_while(move |(key, _)| key.starts_with(prefix))
    }

    pub(crate) fn users(&self) -> &BTreeSet<ClusterNodeId> {
        &self.users
    }

    /// Creates a node's etcd user (the operator's provisioning step).
    pub(crate) fn add_user(&mut self, node: ClusterNodeId) {
        self.users.insert(node);
    }

    /// Removes or restores a node's write role (`user revoke-role`).
    #[cfg(test)]
    pub(crate) fn set_write_role(&mut self, node: &ClusterNodeId, granted: bool) {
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
        lease
    }

    #[cfg(test)]
    pub(crate) fn lease(&self, lease: LeaseId) -> Option<&LeaseState> {
        self.leases.get(&lease)
    }

    pub(crate) fn lease_alive(&self, lease: LeaseId) -> bool {
        self.leases.contains_key(&lease)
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
                && !self.leases.contains_key(lease)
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
