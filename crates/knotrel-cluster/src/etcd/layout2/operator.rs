//! The operator tool's side of layout 2 on etcd: what only root writes
//! (`admin/`, etcd users and roles, other nodes' leases).
//!
//! Every operation reads at one revision through the same fixpoint as the
//! nodes ([`Store::fixpoint`]), builds its transaction with the model's
//! operator code ([`ops::operator_write`], [`ops::operator_cleanup`],
//! [`ops::anchor_writes`]) and sends it with the model's compares plus one
//! on `admin/members`. Each is retried until the tool knows whether it
//! applied: a lost answer is followed by a new read and the same decision,
//! which every operation here makes idempotent (gate section 9.1: "each
//! operator write retried until known applied").

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use serde_json::{Value as Json, json};

use crate::error::ControlPlaneError;
use crate::ids::{ClusterNodeId, Epoch, GraphId, LeaseId};
use crate::layout2::kv::{Misses, Op, Principal, Txn};
use crate::layout2::ops::{self, Scope};
use crate::layout2::reader::{Current, OutOfScope, Reader};
use crate::layout2::values::{
    KeyState, Kid, LAYOUT_KEY, OperatorKind, Phase, Receipt, Value, kid_of, signing_key_key,
};
use crate::plane::ControlPlaneResult;

use super::super::transport::Failure;
use super::super::{MAX_ATTEMPTS, base64_encode, committed, prefix_end};
use super::{Snap, Store, codec};

/// How many times an idempotent request whose answer was lost is sent
/// again before the tool gives up and reports the outcome as unknown.
const RESENDS: usize = 8;

/// The etcd role that grants node `x` its own namespace.
pub(crate) fn node_role(x: &ClusterNodeId) -> String {
    format!("knotrel-node-{x}")
}

/// The shared read role.
pub(crate) const READ_ROLE: &str = "knotrel-read";

/// The outcome of a provisioning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Provisioned {
    /// The provisioned nodes, this one included.
    pub(crate) members: usize,
    /// The largest node count `--max-txn-ops` allows.
    pub(crate) limit: usize,
    /// Whether the count reached 80 % of the limit.
    pub(crate) warn: bool,
}

/// An exclusion whose first two steps applied (gate section 9.1).
#[derive(Clone, Debug)]
pub(crate) struct Exclusion {
    pub(crate) node: ClusterNodeId,
    /// The leases revoked.
    pub(crate) leases: Vec<LeaseId>,
    /// When the exclusion is complete: the old lease's deadline plus the
    /// drift margin, TTL × (1 + ρ) after both steps were known applied.
    pub(crate) complete_at: Instant,
}

/// The operator tool, connected as etcd's root.
#[derive(Debug)]
pub(crate) struct Operator {
    pub(crate) store: Store,
    /// Faults the tests inject into the next request.
    #[cfg(test)]
    pub(crate) faults: super::TestFaults,
}

impl Operator {
    pub(crate) fn new(store: Store) -> Self {
        Self {
            store,
            #[cfg(test)]
            faults: super::TestFaults::default(),
        }
    }

    async fn call(&self, path: &str, body: &Json) -> Result<Json, Failure> {
        #[cfg(test)]
        return self.faults.call(&self.store.etcd, path, body).await;
        #[cfg(not(test))]
        self.store.etcd.call(path, body).await
    }

    /// Sends an idempotent request until etcd answers it; an answer whose
    /// message contains one of `done` means it was already applied.
    async fn until_applied(
        &self,
        path: &str,
        body: &Json,
        done: &[&str],
    ) -> ControlPlaneResult<()> {
        let mut last = String::new();
        for _ in 0..RESENDS {
            match self.call(path, body).await {
                Ok(_) => return Ok(()),
                Err(Failure::Status { message, .. })
                    if done.iter().any(|text| message.contains(text)) =>
                {
                    return Ok(());
                }
                Err(failure) => match failure.for_write() {
                    ControlPlaneError::OutcomeUnknown(detail)
                    | ControlPlaneError::Unavailable(detail) => last = detail,
                    refusal => return Err(refusal),
                },
            }
        }
        Err(ControlPlaneError::OutcomeUnknown(format!(
            "{path}: no answer after {RESENDS} attempts: {last}"
        )))
    }

    fn range_perm(&self, perm: &str, name_prefix: &str) -> Json {
        let start = self.store.etcd_key(name_prefix);
        json!({
            "permType": perm,
            "key": base64_encode(start.as_bytes()),
            "range_end": base64_encode(&prefix_end(&start)),
        })
    }

    /// Sends one operator transaction built from `snap`; `Ok(false)` when a
    /// compare failed (read again and decide again).
    async fn send(
        &self,
        snap: &Snap,
        txn: &Txn,
        public_key: Option<&[u8]>,
    ) -> ControlPlaneResult<bool> {
        debug_assert_eq!(txn.actor, Principal::Operator);
        let request = self.store.etcd_txn(txn, snap.members_rev, public_key);
        let answer = self
            .call("/v3/kv/txn", &request)
            .await
            .map_err(Failure::for_write)?;
        Ok(committed(&answer)?.is_some())
    }

    /// Runs `step` (read, decide, send) until it is decided: a compare
    /// failure and a lost answer both read again.
    async fn decide<T, F>(&self, mut step: impl FnMut() -> F) -> ControlPlaneResult<T>
    where
        F: Future<Output = ControlPlaneResult<Option<T>>>,
    {
        let mut last = String::new();
        for _ in 0..MAX_ATTEMPTS {
            match step().await {
                Ok(Some(value)) => return Ok(value),
                Ok(None) => {}
                Err(ControlPlaneError::OutcomeUnknown(detail)) => last = detail,
                Err(error) => return Err(error),
            }
        }
        Err(ControlPlaneError::Unavailable(format!(
            "the operator write was not decided after {MAX_ATTEMPTS} attempts {last}"
        )))
    }

    // ----- Setup and provisioning ---------------------------------------------

    /// Writes the layout record (version 2, `layout_id`), an empty node
    /// list and the shared read role, unless present. Idempotent.
    pub(crate) async fn set_up(&self, layout_id: u64) -> ControlPlaneResult<()> {
        self.until_applied(
            "/v3/auth/role/add",
            &json!({"name": READ_ROLE}),
            &["already exists"],
        )
        .await?;
        let perm = self.range_perm("READ", "");
        self.until_applied(
            "/v3/auth/role/grant",
            &json!({"name": READ_ROLE, "perm": perm}),
            &[],
        )
        .await?;
        self.decide(|| async {
            let snap = self.store.base().await?;
            if snap.layout_id != 0 && snap.members_rev != 0 {
                return if snap.layout_id == layout_id {
                    Ok(Some(()))
                } else {
                    Err(ControlPlaneError::Invalid(format!(
                        "layout 2 is set up with identifier {}, not {layout_id}",
                        snap.layout_id
                    )))
                };
            }
            let mut ops = Vec::new();
            let mut cmps = Vec::new();
            if snap.layout_id == 0 {
                cmps.push(crate::layout2::kv::Cmp {
                    key: LAYOUT_KEY.to_owned(),
                    mod_rev: 0,
                });
                ops.push(Op::Put {
                    key: LAYOUT_KEY.to_owned(),
                    value: Value::Layout {
                        version: 2,
                        id: layout_id,
                    },
                    lease: None,
                });
            }
            let mut request = self.store.etcd_txn(
                &Txn {
                    actor: Principal::Operator,
                    cmps,
                    ops,
                },
                snap.members_rev,
                None,
            );
            if snap.members_rev == 0 {
                request["success"].as_array_mut().expect("an array").push(json!({
                    "request_put": {
                        "key": base64_encode(self.store.etcd_key(codec::MEMBERS_NAME).as_bytes()),
                        "value": base64_encode(&codec::encode_members(&[])),
                    }
                }));
            }
            let answer = self
                .call("/v3/kv/txn", &request)
                .await
                .map_err(Failure::for_write)?;
            Ok(committed(&answer)?.map(|_| ()))
        })
        .await
    }

    /// Provisions node `x`: its etcd user (with `password`), its role
    /// (`readwrite` on its own namespace) and the read role, its signing
    /// key, and its place in `admin/members`. Refused when the node count
    /// would exceed what `--max-txn-ops` allows
    /// ([`ops::max_nodes_on_etcd`]); concurrent provisionings race on the
    /// node list's compare, so the limit holds for them too.
    pub(crate) async fn provision(
        &self,
        x: &ClusterNodeId,
        password: &str,
        public_key: Option<&[u8]>,
    ) -> ControlPlaneResult<Provisioned> {
        let limit = ops::max_nodes_on_etcd(self.store.max_txn_ops);
        // The list first: a node over the limit gets no user either.
        let members = self
            .decide(|| async {
                let snap = self.store.base().await?;
                if snap.members_rev == 0 {
                    return Err(ControlPlaneError::Invalid(
                        "layout 2 is not set up (no admin/members)".to_owned(),
                    ));
                }
                let mut members: Vec<ClusterNodeId> = snap.members.iter().cloned().collect();
                if !snap.members.contains(x) {
                    members.push(x.clone());
                }
                if members.len() > limit {
                    return Err(ControlPlaneError::Invalid(format!(
                        "layout 2 allows at most {limit} nodes with --max-txn-ops={} \
                         (KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS); node {x} would be number {}",
                        self.store.max_txn_ops,
                        members.len()
                    )));
                }
                let mut ops = Vec::new();
                if let Some(public_key) = public_key {
                    let key = signing_key_key(x, &kid_of(public_key));
                    if !snap.entries.contains_key(&key) {
                        ops.push(Op::Put {
                            key,
                            value: Value::Key(KeyState::Active),
                            lease: None,
                        });
                    }
                }
                let mut request = self.store.etcd_txn(
                    &Txn {
                        actor: Principal::Operator,
                        cmps: Vec::new(),
                        ops,
                    },
                    snap.members_rev,
                    public_key,
                );
                request["success"].as_array_mut().expect("an array").push(json!({
                    "request_put": {
                        "key": base64_encode(self.store.etcd_key(codec::MEMBERS_NAME).as_bytes()),
                        "value": base64_encode(&codec::encode_members(&members)),
                    }
                }));
                let answer = self
                    .call("/v3/kv/txn", &request)
                    .await
                    .map_err(Failure::for_write)?;
                Ok(committed(&answer)?.map(|_| members.len()))
            })
            .await?;
        let role = node_role(x);
        self.until_applied(
            "/v3/auth/user/add",
            &json!({"name": x.as_str(), "password": password}),
            &["already exists"],
        )
        .await?;
        self.until_applied(
            "/v3/auth/role/add",
            &json!({"name": role}),
            &["already exists"],
        )
        .await?;
        let perm = self.range_perm("READWRITE", &format!("n/{x}/"));
        self.until_applied(
            "/v3/auth/role/grant",
            &json!({"name": role, "perm": perm}),
            &[],
        )
        .await?;
        for role in [READ_ROLE, role.as_str()] {
            self.until_applied(
                "/v3/auth/user/grant",
                &json!({"user": x.as_str(), "role": role}),
                &[],
            )
            .await?;
        }
        Ok(Provisioned {
            members,
            limit,
            warn: members * 5 >= limit * 4,
        })
    }

    // ----- Exclusion (gate section 9.1) ---------------------------------------

    /// Steps (a) of an administrative exclusion of `x`: revokes its write
    /// role, then every lease its keys are attached to, each retried until
    /// known applied. The node detects the revocation at its next write
    /// (step b) and stops. The exclusion is complete at
    /// [`Exclusion::complete_at`] (step c): `ttl × (1 + drift)` after both
    /// were known applied, the old lease's deadline plus the drift margin.
    pub(crate) async fn exclude(
        &self,
        x: &ClusterNodeId,
        ttl: Duration,
        drift: f64,
    ) -> ControlPlaneResult<Exclusion> {
        self.until_applied(
            "/v3/auth/user/revoke",
            &json!({"name": x.as_str(), "role": node_role(x)}),
            &["is not granted"],
        )
        .await?;
        // The leases of x's keys, read after the role was revoked: x can
        // attach no new key to any lease from then on.
        let mut snap = self.store.base().await?;
        let misses = Misses {
            keys: BTreeSet::new(),
            prefixes: [format!("n/{x}/")].into(),
            leases: BTreeSet::new(),
        };
        self.store.fetch(&mut snap, misses).await?;
        let leases: BTreeSet<LeaseId> = snap
            .entries
            .iter()
            .filter(|(name, _)| name.starts_with(&format!("n/{x}/")))
            .filter_map(|(_, entry)| entry.lease)
            .collect();
        for lease in &leases {
            self.until_applied(
                "/v3/lease/revoke",
                &json!({"ID": lease.get().to_string()}),
                &["requested lease not found"],
            )
            .await?;
        }
        Ok(Exclusion {
            node: x.clone(),
            leases: leases.into_iter().collect(),
            complete_at: Instant::now() + ttl.mul_f64(1.0 + drift),
        })
    }

    /// The provisioned nodes (`admin/members`), and whether layout 2 is set
    /// up at all (`admin/members` exists). Writes nothing.
    pub(crate) async fn members(&self) -> ControlPlaneResult<(bool, Vec<ClusterNodeId>)> {
        let snap = self.store.base().await?;
        Ok((
            snap.members_rev != 0,
            snap.members.iter().cloned().collect(),
        ))
    }

    /// The leases the keys of `x` are attached to: what [`Self::exclude`]
    /// would revoke now. Writes nothing.
    pub(crate) async fn leases_of(&self, x: &ClusterNodeId) -> ControlPlaneResult<Vec<LeaseId>> {
        let mut snap = self.store.base().await?;
        let misses = Misses {
            keys: BTreeSet::new(),
            prefixes: [format!("n/{x}/")].into(),
            leases: BTreeSet::new(),
        };
        self.store.fetch(&mut snap, misses).await?;
        let leases: BTreeSet<LeaseId> = snap
            .entries
            .iter()
            .filter(|(name, _)| name.starts_with(&format!("n/{x}/")))
            .filter_map(|(_, entry)| entry.lease)
            .collect();
        Ok(leases.into_iter().collect())
    }

    /// What [`Self::provision`] of `x` would do, refused as it would be:
    /// whether `x` is listed already, and the node count and limit after
    /// it. Writes nothing.
    pub(crate) async fn provision_plan(
        &self,
        x: &ClusterNodeId,
    ) -> ControlPlaneResult<(bool, Provisioned)> {
        let limit = ops::max_nodes_on_etcd(self.store.max_txn_ops);
        let snap = self.store.base().await?;
        if snap.members_rev == 0 {
            return Err(ControlPlaneError::Invalid(
                "layout 2 is not set up (no admin/members)".to_owned(),
            ));
        }
        let listed = snap.members.contains(x);
        let members = snap.members.len() + usize::from(!listed);
        if members > limit {
            return Err(ControlPlaneError::Invalid(format!(
                "layout 2 allows at most {limit} nodes with --max-txn-ops={} \
                 (KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS); node {x} would be number {members}",
                self.store.max_txn_ops
            )));
        }
        Ok((
            listed,
            Provisioned {
                members,
                limit,
                warn: members * 5 >= limit * 4,
            },
        ))
    }

    /// Step (a)'s role revocation alone (tests).
    #[cfg(test)]
    pub(crate) async fn until_applied_for_tests(
        &self,
        x: &ClusterNodeId,
    ) -> ControlPlaneResult<()> {
        self.until_applied(
            "/v3/auth/user/revoke",
            &json!({"name": x.as_str(), "role": node_role(x)}),
            &["is not granted"],
        )
        .await
    }

    /// Readmits an excluded node: grants its write role again.
    pub(crate) async fn readmit(&self, x: &ClusterNodeId) -> ControlPlaneResult<()> {
        self.until_applied(
            "/v3/auth/user/grant",
            &json!({"user": x.as_str(), "role": node_role(x)}),
            &[],
        )
        .await
    }

    // ----- Operator records (ADR 0047) ----------------------------------------

    /// Writes the operator record of `kind` naming `x` at epoch `e` for
    /// `g`, under ADR 0047 decision 2 ([`ops::operator_assignable`]).
    pub(crate) async fn write_record(
        &self,
        kind: OperatorKind,
        g: &GraphId,
        e: Epoch,
        x: &ClusterNodeId,
    ) -> ControlPlaneResult<()> {
        self.decide(|| async {
            let scope = Scope {
                graphs: vec![g.clone()],
                ..Scope::default()
            };
            let (snap, txn) = self
                .store
                .fixpoint(None, scope, |plane, _| {
                    (
                        ops::operator_write(plane, kind, g, e, x),
                        OutOfScope::default(),
                    )
                })
                .await?;
            let txn =
                txn.map_err(|why| ControlPlaneError::Invalid(format!("operator record: {why}")))?;
            Ok(self.send(&snap, &txn, None).await?.then_some(()))
        })
        .await
    }

    /// The epoch an adoption of `g` names its candidate at: the logical
    /// epoch of the current record (the handed epoch of a handing record).
    pub(crate) async fn adoption_epoch(&self, g: &GraphId) -> ControlPlaneResult<Epoch> {
        let scope = Scope {
            graphs: vec![g.clone()],
            ..Scope::default()
        };
        let (_, epoch) = self
            .store
            .fixpoint(None, scope, |plane, _| {
                let reader = Reader::untracked(&plane.kv, &plane.ring);
                let epoch = match reader.current(g) {
                    Current::Holder { record, .. } => Some(match &record.phase {
                        Phase::Handed { at, .. } => *at,
                        _ => record.epoch,
                    }),
                    _ => None,
                };
                (epoch, OutOfScope::default())
            })
            .await?;
        epoch.ok_or_else(|| {
            ControlPlaneError::Invalid(format!("graph {g} has no single current record"))
        })
    }

    /// The owner the catalog entry of `g` names: the node an adoption of
    /// `g` takes the graph from.
    pub(crate) async fn catalog_owner(&self, g: &GraphId) -> ControlPlaneResult<ClusterNodeId> {
        let scope = Scope {
            graphs: vec![g.clone()],
            ..Scope::default()
        };
        let (_, owner) = self
            .store
            .fixpoint(None, scope, |plane, _| {
                let reader = Reader::untracked(&plane.kv, &plane.ring);
                (
                    reader.entry(g).map(|entry| entry.value.owner),
                    OutOfScope::default(),
                )
            })
            .await?;
        owner.ok_or_else(|| ControlPlaneError::Invalid(format!("graph {g} has no catalog entry")))
    }

    /// The adoption record naming `x` for `g` (ADR 0047 decisions 1 and 2):
    /// the tool's half of an adoption; `x` then adopts.
    pub(crate) async fn assign_adoption(
        &self,
        g: &GraphId,
        x: &ClusterNodeId,
    ) -> ControlPlaneResult<Epoch> {
        let e = self.adoption_epoch(g).await?;
        self.write_record(OperatorKind::Adoption, g, e, x).await?;
        Ok(e)
    }

    /// Deletes the operator record of `g` at `e` once it can no longer
    /// matter (ADR 0047 decision 5, [`ops::operator_cleanup`]).
    pub(crate) async fn cleanup(&self, g: &GraphId, e: Epoch) -> ControlPlaneResult<()> {
        self.decide(|| async {
            let scope = Scope {
                graphs: vec![g.clone()],
                ..Scope::default()
            };
            let (snap, txn) = self
                .store
                .fixpoint(None, scope, |plane, _| {
                    (
                        ops::operator_cleanup(plane, g, e, false),
                        OutOfScope::default(),
                    )
                })
                .await?;
            match txn {
                Ok(txn) => Ok(self.send(&snap, &txn, None).await?.then_some(())),
                // Gone already: a resent cleanup whose answer was lost.
                Err("no operator record") => Ok(Some(())),
                Err(why) => Err(ControlPlaneError::Invalid(format!("cleanup: {why}"))),
            }
        })
        .await
    }

    // ----- Signing keys (ADR 0045 decision 3, ADR 0047 decisions 6 and 8) -----

    /// Registers a new active key of `x` (rotation, steps 1 and 2).
    pub(crate) async fn add_key(
        &self,
        x: &ClusterNodeId,
        public_key: &[u8],
    ) -> ControlPlaneResult<Kid> {
        let kid = kid_of(public_key);
        self.set_key_state(x, &kid, KeyState::Active, Some(public_key))
            .await?;
        Ok(kid)
    }

    async fn set_key_state(
        &self,
        x: &ClusterNodeId,
        kid: &Kid,
        state: KeyState,
        public_key: Option<&[u8]>,
    ) -> ControlPlaneResult<()> {
        self.decide(|| async {
            let snap = self.store.base().await?;
            let key = signing_key_key(x, kid);
            // A state change keeps the registered public key.
            let stored = snap.public_key(&key);
            let public_key = public_key.map(<[u8]>::to_vec).or(stored);
            let txn = Txn {
                actor: Principal::Operator,
                cmps: Vec::new(),
                ops: vec![Op::Put {
                    key,
                    value: Value::Key(state),
                    lease: None,
                }],
            };
            Ok(self
                .send(&snap, &txn, public_key.as_deref())
                .await?
                .then_some(()))
        })
        .await
    }

    /// The graphs whose current record hands the graph over under a
    /// receipt signed with `kid`, not yet taken (ADR 0047 decision 8).
    pub(crate) async fn untaken_under(&self, kid: &Kid) -> ControlPlaneResult<Vec<GraphId>> {
        let (_, untaken) = self
            .store
            .whole(|plane| {
                let reader = Reader::untracked(&plane.kv, &plane.ring);
                reader
                    .all_graphs()
                    .into_iter()
                    .filter(|g| {
                        matches!(reader.current(g), Current::Holder { record, .. }
                            if matches!(&record.phase, Phase::Handed { receipt, .. }
                                if receipt.payload.kid == *kid))
                    })
                    .collect::<Vec<_>>()
            })
            .await?;
        Ok(untaken)
    }

    /// Retires `x`'s key `kid` (rotation, step 3), only when no handover
    /// it signed is untaken (ADR 0047 decision 8).
    pub(crate) async fn retire_key(&self, x: &ClusterNodeId, kid: &Kid) -> ControlPlaneResult<()> {
        let untaken = self.untaken_under(kid).await?;
        if !untaken.is_empty() {
            return Err(ControlPlaneError::Invalid(format!(
                "key {} signs untaken handovers of {untaken:?}: retire it once they are taken",
                kid.0
            )));
        }
        self.set_key_state(x, kid, KeyState::Retired, None).await
    }

    /// Revokes `x`'s key `kid` (ADR 0045 decision 3 with ADR 0047 decision
    /// 6): first an anchor for every graph whose current record, once the
    /// key is revoked, a receipt under `kid` justifies (counting only
    /// `confirmed` receipts when given: the ones the key's owner confirms),
    /// then the revoked state. Graphs whose holder cannot be confirmed are
    /// the caller's to resolve first (confirm, or stop the holder with
    /// [`Self::exclude`] and wait for the exclusion to complete).
    pub(crate) async fn revoke_key(
        &self,
        x: &ClusterNodeId,
        kid: &Kid,
        confirmed: Option<&[Receipt]>,
    ) -> ControlPlaneResult<Vec<GraphId>> {
        let anchored = self
            .decide(|| async {
                let (snap, txns) = self
                    .store
                    .whole(|plane| {
                        let graphs = Reader::untracked(&plane.kv, &plane.ring).all_graphs();
                        ops::anchor_writes(plane, &graphs, kid, confirmed)
                    })
                    .await?;
                let mut anchored = Vec::new();
                for (g, txn) in txns {
                    if !self.send(&snap, &txn, None).await? {
                        // Something changed: decide every anchor again.
                        return Ok(None);
                    }
                    anchored.push(g);
                }
                Ok(Some(anchored))
            })
            .await?;
        self.set_key_state(x, kid, KeyState::Revoked, None).await?;
        Ok(anchored)
    }
}
