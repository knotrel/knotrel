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
                    let kid = kid_of(public_key);
                    let key = signing_key_key(x, &kid);
                    match key_state(&snap, &key) {
                        None | Some(KeyState::Active) => {}
                        Some(state) => return Err(no_comeback(x, &kid, state)),
                    }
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
        public_key: Option<&[u8]>,
    ) -> ControlPlaneResult<(bool, Provisioned)> {
        let limit = ops::max_nodes_on_etcd(self.store.max_txn_ops);
        let snap = self.store.base().await?;
        if snap.members_rev == 0 {
            return Err(ControlPlaneError::Invalid(
                "layout 2 is not set up (no admin/members)".to_owned(),
            ));
        }
        if let Some(public_key) = public_key {
            let kid = kid_of(public_key);
            match key_state(&snap, &signing_key_key(x, &kid)) {
                None | Some(KeyState::Active) => {}
                Some(state) => return Err(no_comeback(x, &kid, state)),
            }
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

    /// The promotion record naming `x` for `g` at the catalog epoch `e`
    /// (ADR 0042 decisions 2 and 6): the tool's half of a promotion; `x`
    /// then calls [`ControlPlane::promote`](crate::ControlPlane::promote).
    pub(crate) async fn assign_promotion(
        &self,
        g: &GraphId,
        x: &ClusterNodeId,
        e: Epoch,
        accept_data_loss: bool,
    ) -> ControlPlaneResult<()> {
        self.decide(|| async {
            let scope = Scope {
                graphs: vec![g.clone()],
                nodes: vec![x.clone()],
                ..Scope::default()
            };
            let (snap, txn) = self
                .store
                .fixpoint(None, scope, |plane, scope| {
                    ops::promotion_write(plane, scope, g, e, x, accept_data_loss)
                })
                .await?;
            Ok(self.send(&snap, &txn?, None).await?.then_some(()))
        })
        .await
    }

    /// Whether [`Self::assign_promotion`] would be refused now. Writes
    /// nothing.
    pub(crate) async fn check_promotion(
        &self,
        g: &GraphId,
        x: &ClusterNodeId,
        e: Epoch,
        accept_data_loss: bool,
    ) -> ControlPlaneResult<()> {
        let scope = Scope {
            graphs: vec![g.clone()],
            nodes: vec![x.clone()],
            ..Scope::default()
        };
        let (_, txn) = self
            .store
            .fixpoint(None, scope, |plane, scope| {
                ops::promotion_write(plane, scope, g, e, x, accept_data_loss)
            })
            .await?;
        txn.map(|_| ())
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

    /// Registers a new active key of `x` (rotation, step 1). Registering
    /// an active key again changes nothing; a key registered as retired or
    /// revoked is refused, so a revoked key never verifies again.
    pub(crate) async fn add_key(
        &self,
        x: &ClusterNodeId,
        public_key: &[u8],
    ) -> ControlPlaneResult<Kid> {
        let kid = kid_of(public_key);
        self.decide(|| async {
            let snap = self.store.base().await?;
            let key = signing_key_key(x, &kid);
            if let Some(state) = key_state(&snap, &key) {
                return match state {
                    KeyState::Active => Ok(Some(())),
                    other => Err(no_comeback(x, &kid, other)),
                };
            }
            let txn = Txn {
                actor: Principal::Operator,
                cmps: vec![crate::layout2::kv::Cmp {
                    key: key.clone(),
                    mod_rev: 0,
                }],
                ops: vec![Op::Put {
                    key,
                    value: Value::Key(KeyState::Active),
                    lease: None,
                }],
            };
            Ok(self
                .send(&snap, &txn, Some(public_key))
                .await?
                .then_some(()))
        })
        .await?;
        Ok(kid)
    }

    /// The signing keys registered for `x` and whether `x` is provisioned.
    /// Writes nothing.
    pub(crate) async fn keys_of(&self, x: &ClusterNodeId) -> ControlPlaneResult<NodeKeys> {
        let snap = self.store.base().await?;
        if snap.members_rev == 0 {
            return Err(not_set_up());
        }
        Ok(NodeKeys {
            provisioned: snap.members.contains(x),
            keys: keys_in(&snap, x),
        })
    }

    /// Sends `txn` with every key of each prefix of `unchanged` compared
    /// unchanged since `snap` was read (modification revision at most
    /// `snap.revision`): one compare per prefix, however many keys it
    /// holds. `Ok(false)` when a compare failed.
    async fn send_unchanged(
        &self,
        snap: &Snap,
        txn: &Txn,
        public_key: Option<&[u8]>,
        unchanged: &[String],
    ) -> ControlPlaneResult<bool> {
        let mut request = self.store.etcd_txn(txn, snap.members_rev, public_key);
        let compare = request["compare"].as_array_mut().expect("an array");
        for prefix in unchanged {
            let start = self.store.etcd_key(prefix);
            compare.push(json!({
                "key": base64_encode(start.as_bytes()),
                "range_end": base64_encode(&prefix_end(&start)),
                "target": "MOD",
                "result": "LESS",
                "mod_revision": (snap.revision + 1).to_string(),
            }));
        }
        let answer = self
            .call("/v3/kv/txn", &request)
            .await
            .map_err(Failure::for_write)?;
        Ok(committed(&answer)?.is_some())
    }

    /// The graphs whose current record hands the graph over under a
    /// receipt signed with `kid`, not yet taken (ADR 0047 decision 8).
    pub(crate) async fn untaken_under(&self, kid: &Kid) -> ControlPlaneResult<Vec<GraphId>> {
        let (_, untaken) = self.store.whole(|plane| untaken(plane, kid)).await?;
        Ok(untaken)
    }

    /// What retiring `x`'s key `kid` finds, refused as the retirement would
    /// be ([`Self::retire_key`]). Writes nothing.
    pub(crate) async fn retire_plan(
        &self,
        x: &ClusterNodeId,
        kid: &Kid,
    ) -> ControlPlaneResult<RetirePlan> {
        let (snap, untaken) = self.store.whole(|plane| untaken(plane, kid)).await?;
        let keeps = self.keeps_a_key(&snap, x).await?;
        retire_check(&snap, x, kid, untaken, keeps)
    }

    /// Retires `x`'s key `kid` (rotation, step 3): it keeps verifying the
    /// receipts it signed and signs no new handover. Refused for an unknown
    /// node or key, a revoked key, the only active key of a provisioned
    /// node, or while a handover the key signed is untaken. The check and
    /// the write are one transaction (ADR 0047 decision 8): it compares the
    /// key record and every record of `x` (the only records that can carry
    /// a receipt under `kid`, which only `x` signs) unchanged since the
    /// read, so a handover committed meanwhile makes it read and decide
    /// again. Returns `true` when the key was retired already.
    pub(crate) async fn retire_key(
        &self,
        x: &ClusterNodeId,
        kid: &Kid,
    ) -> ControlPlaneResult<bool> {
        self.decide(|| async {
            let (snap, untaken) = self.store.whole(|plane| untaken(plane, kid)).await?;
            let keeps = self.keeps_a_key(&snap, x).await?;
            let plan = retire_check(&snap, x, kid, untaken, keeps)?;
            if plan.state == KeyState::Retired {
                return Ok(Some(true));
            }
            Ok(self
                .key_write(&snap, x, kid, KeyState::Retired)
                .await?
                .then_some(false))
        })
        .await
    }

    /// Writes `state` for `x`'s key `kid` in one transaction that compares
    /// the key record as `snap` read it and the records of the nodes whose
    /// receipts the check judged unchanged since `snap`: those of `x` for a
    /// retirement (only `x` signs under `kid`, and a handing record carries
    /// its source's receipt), those of every node for a revocation (a
    /// receipt is stored by its holder). Every key record of `x` is
    /// compared too, since the check that a running node keeps an active key
    /// read them. Each prefix is one range compare, whatever the number of
    /// keys or graphs under it. `Ok(false)` when a compare failed: read and
    /// decide again.
    pub(crate) async fn key_write(
        &self,
        snap: &Snap,
        x: &ClusterNodeId,
        kid: &Kid,
        state: KeyState,
    ) -> ControlPlaneResult<bool> {
        let key = signing_key_key(x, kid);
        let txn = Txn {
            actor: Principal::Operator,
            cmps: vec![crate::layout2::kv::Cmp {
                key: key.clone(),
                mod_rev: snap.entries.get(&key).map_or(0, |entry| entry.mod_rev),
            }],
            ops: vec![Op::Put {
                key: key.clone(),
                value: Value::Key(state),
                lease: None,
            }],
        };
        // x's other keys unchanged too: "a running node keeps an active
        // key" was judged on them, so two operators retiring or revoking
        // its last two active keys at once cannot both succeed.
        let mut unchanged: Vec<String> = vec![format!("admin/keys/{x}/")];
        if state == KeyState::Retired {
            unchanged.push(format!("n/{x}/graphs/"));
        } else {
            unchanged.extend(snap.members.iter().map(|y| format!("n/{y}/graphs/")));
        }
        let public = snap.public_key(&key);
        self.send_unchanged(snap, &txn, public.as_deref(), &unchanged)
            .await
    }

    /// What revoking `x`'s key `kid` finds (ADR 0045 decision 3 with ADR
    /// 0047 decision 6), with the holders `confirms` names confirmed by the
    /// operator, refused as [`Self::revoke_key`] would refuse it except for
    /// unconfirmed holders, which it lists. Writes nothing.
    pub(crate) async fn revoke_plan(
        &self,
        x: &ClusterNodeId,
        kid: &Kid,
        confirms: &[(GraphId, ClusterNodeId)],
    ) -> ControlPlaneResult<RevokePlan> {
        let (snap, plan) = self
            .store
            .whole(|plane| revoke_view(plane, kid, x, confirms))
            .await?;
        let (state, others_active) = key_check(&snap, x, kid)?;
        if state == KeyState::Revoked {
            return Ok(RevokePlan {
                state,
                others_active,
                held: Vec::new(),
                confirmed: Vec::new(),
                unconfirmed: Vec::new(),
                contested: Vec::new(),
                anchors: Vec::new(),
                to_anchor: Vec::new(),
            });
        }
        if others_active.is_empty() && self.keeps_a_key(&snap, x).await? {
            return Err(only_active(x, kid, "revoke"));
        }
        let mut plan = plan?;
        plan.state = state;
        plan.others_active = others_active;
        Ok(plan)
    }

    /// Whether node `y` is stopped: its write role revoked and no lease
    /// left on its keys, as an exclusion leaves it ([`Self::exclude`]).
    /// Writes nothing.
    pub(crate) async fn is_stopped(&self, y: &ClusterNodeId) -> ControlPlaneResult<bool> {
        Ok(!self.role_granted(y).await? && self.leases_of(y).await?.is_empty())
    }

    /// Whether etcd grants node `y` its write role (`false` for a user that
    /// does not exist). Writes nothing.
    pub(crate) async fn role_granted(&self, y: &ClusterNodeId) -> ControlPlaneResult<bool> {
        let answer = match self
            .call("/v3/auth/user/get", &json!({"name": y.as_str()}))
            .await
        {
            Ok(answer) => answer,
            Err(Failure::Status { message, .. }) if message.contains("not found") => {
                return Ok(false);
            }
            Err(failure) => return Err(failure.for_write()),
        };
        let role = node_role(y);
        Ok(answer["roles"]
            .as_array()
            .is_some_and(|roles| roles.iter().any(|r| r.as_str() == Some(role.as_str()))))
    }

    /// Whether `x` must keep an active key: it is provisioned and etcd
    /// still grants its write role. An excluded or unprovisioned node can
    /// never register a new key and restart, so its last key may still be
    /// retired or revoked.
    async fn keeps_a_key(&self, snap: &Snap, x: &ClusterNodeId) -> ControlPlaneResult<bool> {
        Ok(snap.members.contains(x) && self.role_granted(x).await?)
    }

    /// Revokes `x`'s key `kid` (ADR 0045 decision 3 with ADR 0047 decisions
    /// 6): first an anchor for every graph whose record, in the view where
    /// only the receipts of the holders `confirms` names count, a receipt
    /// under `kid` justifies, then the revoked state. Refused for an
    /// unknown node or key, the only active key of a provisioned node, or
    /// while a holder whose record a receipt under `kid` justifies is
    /// neither confirmed nor in `stopped` (excluded, see [`Self::is_stopped`]).
    /// The revoked state is written only in a transaction that compares the
    /// key record and every node's records unchanged since a read that
    /// needed no new anchor, so a handover taken meanwhile under `kid` is
    /// judged again. Returns the graphs anchored and whether the key was
    /// revoked already.
    pub(crate) async fn revoke_key(
        &self,
        x: &ClusterNodeId,
        kid: &Kid,
        confirms: &[(GraphId, ClusterNodeId)],
        stopped: &BTreeSet<ClusterNodeId>,
    ) -> ControlPlaneResult<Revoked> {
        let anchored = std::sync::Mutex::new(Vec::new());
        let already = self
            .decide(|| async {
                let (snap, plan) = self
                    .store
                    .whole(|plane| revoke_view(plane, kid, x, confirms))
                    .await?;
                let (state, others_active) = key_check(&snap, x, kid)?;
                if state == KeyState::Revoked {
                    return Ok(Some(true));
                }
                if others_active.is_empty() && self.keeps_a_key(&snap, x).await? {
                    return Err(only_active(x, kid, "revoke"));
                }
                let plan = plan?;
                let open: Vec<&(GraphId, ClusterNodeId)> = plan
                    .unconfirmed
                    .iter()
                    .filter(|(_, holder)| !stopped.contains(holder))
                    .collect();
                if !open.is_empty() {
                    return Err(ControlPlaneError::Invalid(format!(
                        "key {} of node {x} justifies graphs whose holder nobody confirmed: {}. \
                         For each, check that holder yourself and pass --confirm \
                         <graph>=<holder>, or stop it with `cluster exclude <holder>` and run \
                         this command again (its graph then needs `cluster assign-adoption`)",
                        kid.0,
                        pairs(open.into_iter().cloned())
                    )));
                }
                if !plan.anchors.is_empty() {
                    for (g, txn) in &plan.anchors {
                        if !self.send(&snap, txn, None).await? {
                            return Ok(None);
                        }
                        anchored.lock().expect("not poisoned").push(g.clone());
                    }
                    // Read again: the revoked state needs a read that
                    // needs no new anchor.
                    return Ok(None);
                }
                Ok(self
                    .key_write(&snap, x, kid, KeyState::Revoked)
                    .await?
                    .then_some(false))
            })
            .await?;
        Ok(Revoked {
            already,
            anchored: anchored.into_inner().expect("not poisoned"),
        })
    }
}

/// The signing keys of one node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NodeKeys {
    /// Whether `admin/members` lists the node.
    pub(crate) provisioned: bool,
    /// Its registered keys and their states, by key id.
    pub(crate) keys: Vec<(Kid, KeyState)>,
}

/// What a retirement finds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RetirePlan {
    /// The key's state before.
    pub(crate) state: KeyState,
    /// The node's other active keys.
    pub(crate) others_active: Vec<Kid>,
}

/// What a revocation finds.
#[derive(Clone, Debug)]
pub(crate) struct RevokePlan {
    /// The key's state before.
    pub(crate) state: KeyState,
    /// The node's other active keys.
    pub(crate) others_active: Vec<Kid>,
    /// The graphs whose current record a receipt under the key justifies,
    /// with their holders.
    pub(crate) held: Vec<(GraphId, ClusterNodeId)>,
    /// Those whose holder the operator confirmed.
    pub(crate) confirmed: Vec<(GraphId, ClusterNodeId)>,
    /// Those whose holder nobody confirmed.
    pub(crate) unconfirmed: Vec<(GraphId, ClusterNodeId)>,
    /// The contested graphs in which a record holds a receipt under the key.
    pub(crate) contested: Vec<GraphId>,
    /// The anchors still to write, with the holder each names.
    pub(crate) anchors: Vec<(GraphId, Txn)>,
    /// The holders [`Self::anchors`] name, by graph.
    pub(crate) to_anchor: Vec<(GraphId, ClusterNodeId)>,
}

/// The outcome of a revocation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Revoked {
    /// Whether the key was revoked already.
    pub(crate) already: bool,
    /// The graphs anchored by this run.
    pub(crate) anchored: Vec<GraphId>,
}

/// `<graph>=<node>` pairs, comma-separated, or `none`.
pub(crate) fn pairs(items: impl IntoIterator<Item = (GraphId, ClusterNodeId)>) -> String {
    let text: Vec<String> = items.into_iter().map(|(g, y)| format!("{g}={y}")).collect();
    if text.is_empty() {
        "none".to_owned()
    } else {
        text.join(",")
    }
}

fn not_set_up() -> ControlPlaneError {
    ControlPlaneError::Invalid(
        "layout 2 is not set up (no admin/members): signing keys are a layout-2 matter".to_owned(),
    )
}

/// The state of the key record `key`, if registered.
fn key_state(snap: &Snap, key: &str) -> Option<KeyState> {
    match snap.entries.get(key).map(|entry| &entry.value) {
        Some(Value::Key(state)) => Some(*state),
        _ => None,
    }
}

/// The keys registered for `x`, by key id.
fn keys_in(snap: &Snap, x: &ClusterNodeId) -> Vec<(Kid, KeyState)> {
    let prefix = format!("admin/keys/{x}/");
    snap.entries
        .iter()
        .filter_map(|(name, entry)| {
            let kid = name.strip_prefix(&prefix)?;
            match entry.value {
                Value::Key(state) => Some((Kid(kid.to_owned()), state)),
                _ => None,
            }
        })
        .collect()
}

/// The state of `x`'s key `kid` and `x`'s other active keys; refused for
/// an unknown node or key.
fn key_check(
    snap: &Snap,
    x: &ClusterNodeId,
    kid: &Kid,
) -> ControlPlaneResult<(KeyState, Vec<Kid>)> {
    if snap.members_rev == 0 {
        return Err(not_set_up());
    }
    let keys = keys_in(snap, x);
    if keys.is_empty() && !snap.members.contains(x) {
        return Err(ControlPlaneError::Invalid(format!(
            "node {x} is not provisioned and has no registered key: check the node name \
             (`cluster list-keys <node>`)"
        )));
    }
    let Some(state) = keys.iter().find(|(k, _)| k == kid).map(|(_, state)| *state) else {
        return Err(ControlPlaneError::Invalid(format!(
            "node {x} has no registered key {}: `cluster list-keys {x}` shows its keys",
            kid.0
        )));
    };
    let others = keys
        .into_iter()
        .filter(|(k, state)| k != kid && *state == KeyState::Active)
        .map(|(k, _)| k)
        .collect();
    Ok((state, others))
}

/// The refusal of a retirement or revocation that would leave a
/// provisioned node without an active key.
fn only_active(x: &ClusterNodeId, kid: &Kid, what: &str) -> ControlPlaneError {
    ControlPlaneError::Invalid(format!(
        "key {} is node {x}'s only active key: register a new key first (`cluster generate-key`, \
         then `cluster provision {x} --public-key`), restart {x} with the new key file, then \
         {what} this one. To stop a node altogether, exclude it (`cluster exclude {x}`): that \
         needs no revocation",
        kid.0
    ))
}

/// The refusal of registering again a key that is retired or revoked.
fn no_comeback(x: &ClusterNodeId, kid: &Kid, state: KeyState) -> ControlPlaneError {
    let state = match state {
        KeyState::Retired => "retired",
        _ => "revoked",
    };
    ControlPlaneError::Invalid(format!(
        "key {} of node {x} is {state}, and a key never becomes active again: generate a new \
         key (`cluster generate-key`) and register that one",
        kid.0
    ))
}

/// [`Operator::retire_key`]'s checks on one read.
fn retire_check(
    snap: &Snap,
    x: &ClusterNodeId,
    kid: &Kid,
    untaken: Vec<GraphId>,
    keeps_a_key: bool,
) -> ControlPlaneResult<RetirePlan> {
    let (state, others_active) = key_check(snap, x, kid)?;
    match state {
        KeyState::Revoked => Err(ControlPlaneError::Invalid(format!(
            "key {} of node {x} is revoked already: nothing to retire",
            kid.0
        ))),
        KeyState::Retired => Ok(RetirePlan {
            state,
            others_active,
        }),
        KeyState::Active => {
            if others_active.is_empty() && keeps_a_key {
                return Err(only_active(x, kid, "retire"));
            }
            if !untaken.is_empty() {
                let graphs: Vec<&str> = untaken.iter().map(GraphId::as_str).collect();
                return Err(ControlPlaneError::Invalid(format!(
                    "key {} signs handovers not yet taken, of graphs {}: a retired key signs \
                     nothing new and its destination could never take them. Wait until each \
                     destination takes its graph (or the operator adopts it elsewhere), then \
                     run this command again",
                    kid.0,
                    graphs.join(",")
                )));
            }
            Ok(RetirePlan {
                state,
                others_active,
            })
        }
    }
}

/// The graphs whose current record hands the graph over under a receipt
/// signed with `kid` (ADR 0047 decision 8). O(graphs × nodes).
fn untaken(plane: &crate::layout2::ops::Plane, kid: &Kid) -> Vec<GraphId> {
    let reader = Reader::untracked(&plane.kv, &plane.ring);
    reader
        .all_graphs()
        .into_iter()
        .filter(|g| {
            matches!(reader.current(g), Current::Holder { record, .. }
                if matches!(&record.phase, Phase::Handed { receipt, .. }
                    if receipt.payload.kid == *kid))
        })
        .collect()
}

/// The revocation of `x`'s key `kid` on one read (ADR 0047 decision 6):
/// the graphs whose current record a receipt under `kid` justifies, which
/// holders `confirms` confirms, and the anchors still to write in the view
/// where only the confirmed receipts under `kid` count. An anchor already
/// written (same record at the same key) is not written again. O(graphs ×
/// nodes). The key's state is filled in by the caller.
fn revoke_view(
    plane: &crate::layout2::ops::Plane,
    kid: &Kid,
    x: &ClusterNodeId,
    confirms: &[(GraphId, ClusterNodeId)],
) -> ControlPlaneResult<RevokePlan> {
    let reader = Reader::untracked(&plane.kv, &plane.ring);
    let mut receipts = Vec::new();
    for (g, holder) in confirms {
        match reader
            .record(holder, g)
            .and_then(|(record, _)| record.receipt.clone())
        {
            Some(receipt) if receipt.payload.kid == *kid && receipt.payload.source == *x => {
                receipts.push(receipt);
            }
            _ => {
                return Err(ControlPlaneError::Invalid(format!(
                    "--confirm {g}={holder}: node {holder} holds no record of graph {g} under a \
                     receipt of key {} (the dry run lists the holders to confirm)",
                    kid.0
                )));
            }
        }
    }
    // A confirmation names the holder the operator checked: judged again
    // on every read, in the view after the revocation, so a graph that
    // changed holder since the operator's check refuses instead of
    // anchoring someone else.
    let after = Reader::new(&plane.kv, &plane.ring).revoking(kid.clone(), Some(receipts.clone()));
    for (g, holder) in confirms {
        let still = matches!(after.current(g), Current::Holder {
                node,
                justification: crate::layout2::reader::Justification::Receipt(receipt),
                ..
            } if node == *holder && receipt.payload.kid == *kid);
        if !still {
            return Err(ControlPlaneError::Invalid(format!(
                "--confirm {g}={holder}: once key {} is revoked, node {holder} would not be the \
                 holder of graph {g} under it (the graph changed since your check, or another \
                 confirmation competes with it); run the dry run again and check the holder it \
                 lists",
                kid.0
            )));
        }
    }
    let graphs = reader.all_graphs();
    let mut held = Vec::new();
    let mut contested = Vec::new();
    for g in &graphs {
        match reader.current(g) {
            Current::Holder {
                node,
                justification: crate::layout2::reader::Justification::Receipt(receipt),
                ..
            } if receipt.payload.kid == *kid => held.push((g.clone(), node, receipt)),
            Current::Contested => {
                let under = reader.justified(g).iter().any(|(y, _)| {
                    reader
                        .record(y, g)
                        .and_then(|(record, _)| record.receipt.as_ref())
                        .is_some_and(|receipt| receipt.payload.kid == *kid)
                });
                if under {
                    contested.push(g.clone());
                }
            }
            _ => {}
        }
    }
    let (confirmed, unconfirmed): (Vec<_>, Vec<_>) = held
        .iter()
        .partition(|(_, _, receipt)| receipts.contains(receipt));
    let anchors: Vec<(GraphId, Txn)> = ops::anchor_writes(plane, &graphs, kid, Some(&receipts))
        .into_iter()
        .filter(|(_, txn)| {
            txn.ops.iter().any(|op| match op {
                Op::Put { key, value, .. } => {
                    plane.kv.get(key).map(|entry| &entry.value) != Some(value)
                }
                Op::Delete { .. } => true,
            })
        })
        .collect();
    let to_anchor = anchors
        .iter()
        .filter_map(|(g, txn)| {
            txn.ops.iter().find_map(|op| match op {
                Op::Put {
                    value: Value::Operator(record),
                    ..
                } => Some((g.clone(), record.node.clone())),
                _ => None,
            })
        })
        .collect();
    let strip = |items: Vec<&(GraphId, ClusterNodeId, Receipt)>| {
        items
            .into_iter()
            .map(|(g, y, _)| (g.clone(), y.clone()))
            .collect()
    };
    Ok(RevokePlan {
        state: KeyState::Active,
        others_active: Vec::new(),
        held: held
            .iter()
            .map(|(g, y, _)| (g.clone(), y.clone()))
            .collect(),
        confirmed: strip(confirmed),
        unconfirmed: strip(unconfirmed),
        contested,
        anchors,
        to_anchor,
    })
}
