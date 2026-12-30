//! Layout 2 of the control plane on etcd: per-node write isolation
//! ([ADR 0037](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0037-per-node-write-isolation.md))
//! with signed handover receipts
//! ([ADR 0045](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0045-signed-handover-receipts.md))
//! and operator records by epoch
//! ([ADR 0047](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0047-operator-records-by-epoch.md)).
//!
//! # The same guards as the model
//!
//! Every transition runs the shared layout-2 code ([`crate::layout2`]),
//! the code the #409 gate model checked, on a snapshot of etcd:
//!
//! 1. It reads, at one etcd revision R, the node list `admin/members`, the
//!    layout record and the signing keys, and builds a partial model store
//!    ([`ModelKv::partial`]) of what it read.
//! 2. It runs the model's [`ops::prepare_with`] on it. Every key, key prefix
//!    and lease the reader rule looks up and the snapshot lacks is recorded
//!    (and answered as absent); so is every graph, tenant or node the rule
//!    asks about outside its scope.
//! 3. If anything was missing, it reads it, still at R, and runs the rule
//!    again; at the fixpoint the rule saw exactly what a whole store at R
//!    holds for everything it looked at.
//! 4. It sends each model transaction as one etcd transaction: the same
//!    compares (modification revisions, 0 for an absent key) plus one on
//!    `admin/members`, the same puts and deletes. A failed compare retries
//!    from step 1, at most 32 times.
//!
//! The guards are therefore the model's code; what this module adds is the
//! store's semantics (the snapshot read at one revision, the compares, the
//! lease and permission checks etcd makes), which the etcd test suite and
//! the model-trace replay check against the model store.
//!
//! # The node list
//!
//! The model's node set is fixed while a transition runs. On etcd the
//! operator may provision a node meanwhile, so every transaction compares
//! `admin/members` too: a creation that checked every node's creation mark
//! fails if a node was added since (otherwise the new node could create the
//! same graph unseen). Transactions are one compare larger than the
//! model's, which [`ops::max_nodes_on_etcd`] accounts for.

pub(crate) mod cli;
pub(crate) mod codec;
pub(crate) mod exclusion;
mod mirror;
pub(crate) mod node;
pub(crate) mod operator;
mod plane;
pub(crate) mod probe;
#[cfg(feature = "test-support")]
pub(crate) mod testing;
#[cfg(test)]
mod tests;
pub(crate) mod upgrade;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::{Value as Json, json};

use crate::error::{Conflict, ControlPlaneError};
use crate::ids::{ClusterNodeId, GraphId, LeaseId, Revision, TenantId};
use crate::layout2::kv::{Entry, Kv as ModelKv, Misses, Op, Partial, Principal, Txn};
use crate::layout2::ops::{self, Adoption, Plane, Prepared, Scope};
use crate::layout2::reader::{LogicalView, OutOfScope, Reader};
use crate::layout2::values::{Keyring, Kid, LAYOUT_KEY, Signer, Value};
use crate::layout2::{self, Logical};
use crate::plane::ControlPlaneResult;
use crate::rules::Plan;

use super::transport::Failure;
use super::{EtcdControlPlane, MAX_ATTEMPTS, base64_encode, header_revision, int, kvs, prefix_end};

/// The name of the signing keys' prefix.
const KEYS_PREFIX: &str = "admin/keys/";

/// How many keys one range call returns at most.
const PAGE: usize = 1000;

/// The message of every request refused after the node detected its
/// exclusion.
pub(crate) const EXCLUDED: &str =
    "this node was excluded from layout 2: its etcd write role was revoked";

/// Who writes a transition (ADR 0037 decision 3), as in the in-memory
/// control plane.
#[derive(Clone, Debug)]
pub(crate) enum Who {
    /// This node.
    Node,
    /// The node of the graph's current record.
    Holder(GraphId),
    /// The destination of the graph's move request.
    MoveDestination(GraphId),
    /// The source of the graph's migration.
    MigrationSource(GraphId),
    /// This node, adopting with the operator record the operator tool wrote
    /// (ADR 0047 decision 2).
    Adopter,
    /// This node, promoted by the operator record that names it.
    Promoted { accept_data_loss: bool },
}

/// Reads of layout 2 at one etcd revision, shared by the nodes' client and
/// the operator tool.
#[derive(Debug)]
pub(crate) struct Store {
    pub(crate) etcd: EtcdControlPlane,
    /// etcd's `--max-txn-ops`, as the probe confirmed it.
    pub(crate) max_txn_ops: usize,
}

/// A node's client of layout 2 of the control plane on etcd: per-node write
/// isolation ([ADR 0037]) with signed handover receipts ([ADR 0045]) and
/// operator records by epoch ([ADR 0047]), experimental.
///
/// Every transition runs the code the #409 model gate checked (see the
/// module documentation of `etcd::layout2` in the source) and is written
/// as this node's etcd user, whose role writes only `n/<node>/`. Make one
/// with [`EtcdLayout2::connect`] when [`EtcdControlPlane::layout_version`]
/// reads 2; it implements [`ControlPlane`](crate::ControlPlane) like
/// [`EtcdControlPlane`] does on layout 1.
///
/// [ADR 0037]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0037-per-node-write-isolation.md
/// [ADR 0045]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0045-signed-handover-receipts.md
/// [ADR 0047]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0047-operator-records-by-epoch.md
#[derive(Debug)]
pub struct EtcdLayout2 {
    pub(crate) store: Arc<Store>,
    /// The node, whose etcd user the connection authenticates as.
    pub(crate) node: ClusterNodeId,
    /// The node's handover-receipt key (ADR 0045 decision 3).
    pub(crate) signer: Option<Signer>,
    /// Set once a write to the node's own prefix was refused for lack of
    /// permission: the operator revoked its role (gate section 9.1, step b).
    pub(crate) excluded: AtomicBool,
    /// Faults the tests inject into the next transaction.
    #[cfg(test)]
    pub(crate) faults: TestFaults,
}

/// A fault the tests inject into the next transaction a client sends.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TestFault {
    /// etcd applies the request; its answer is lost (`OutcomeUnknown`).
    LoseAnswer,
    /// The request is held (`OutcomeUnknown`), to be delivered later with
    /// [`TestFaults::deliver_held`].
    HoldRequest,
}

/// The injected faults of one client.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct TestFaults {
    next: std::sync::Mutex<Vec<TestFault>>,
    held: std::sync::Mutex<Vec<(String, Json)>>,
    /// A pause before the next request: `reached` is notified, then the
    /// request waits for `go`.
    pause: std::sync::Mutex<Option<TestPause>>,
}

/// The two signals of a [`TestFaults::pause_next`].
#[cfg(test)]
type TestPause = (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>);

#[cfg(test)]
impl TestFaults {
    /// Injects `fault` into the next request (after those already armed).
    pub(crate) fn arm(&self, fault: TestFault) {
        self.next.lock().unwrap().insert(0, fault);
    }

    /// Stops the next transaction before it is sent: notifies `reached`, then
    /// waits for `go`. A test changes the store in between, as a concurrent
    /// actor between a read and its transaction.
    pub(crate) fn pause_next(
        &self,
        reached: Arc<tokio::sync::Notify>,
        go: Arc<tokio::sync::Notify>,
    ) {
        *self.pause.lock().unwrap() = Some((reached, go));
    }

    fn take(&self) -> Option<TestFault> {
        self.next.lock().unwrap().pop()
    }

    /// Delivers the held requests, late; returns etcd's answers.
    pub(crate) async fn deliver_held(&self, etcd: &EtcdControlPlane) -> Vec<Result<Json, Failure>> {
        let held = std::mem::take(&mut *self.held.lock().unwrap());
        let mut answers = Vec::new();
        for (path, request) in held {
            answers.push(etcd.call(&path, &request).await);
        }
        answers
    }

    /// Sends `request` under the next armed fault, if any.
    pub(crate) async fn call(
        &self,
        etcd: &EtcdControlPlane,
        path: &str,
        request: &Json,
    ) -> Result<Json, Failure> {
        let pause = if path == "/v3/kv/txn" {
            self.pause.lock().unwrap().take()
        } else {
            None
        };
        if let Some((reached, go)) = pause {
            reached.notify_one();
            go.notified().await;
        }
        match self.take() {
            None => etcd.call(path, request).await,
            Some(TestFault::LoseAnswer) => {
                let _ = etcd.call(path, request).await;
                Err(Failure::Sent("test: the answer was lost".to_owned()))
            }
            Some(TestFault::HoldRequest) => {
                self.held
                    .lock()
                    .unwrap()
                    .push((path.to_owned(), request.clone()));
                Err(Failure::Sent("test: the request is held".to_owned()))
            }
        }
    }
}

/// What a transition read from etcd, all at one revision.
#[derive(Clone, Debug, Default)]
pub(crate) struct Snap {
    pub(crate) revision: u64,
    entries: BTreeMap<String, Entry>,
    keys: BTreeSet<String>,
    prefixes: BTreeSet<String>,
    leases: BTreeSet<LeaseId>,
    /// Live leases with their time to live in milliseconds.
    live: BTreeMap<LeaseId, u64>,
    ring: Keyring,
    /// The public keys of key records, by name.
    public: BTreeMap<String, Vec<u8>>,
    pub(crate) members: BTreeSet<ClusterNodeId>,
    /// The modification revision of `admin/members` (0 when absent).
    pub(crate) members_rev: u64,
    pub(crate) layout_id: u64,
}

impl Snap {
    /// The model store of what was read; its partial state records what
    /// the reader asks for beyond it.
    pub(crate) fn kv(&self, max_txn_ops: usize) -> ModelKv {
        ModelKv::partial(
            self.revision,
            self.entries.clone(),
            self.live.clone(),
            self.members.clone(),
            max_txn_ops,
            Arc::new(Partial::new(
                self.keys.clone(),
                self.prefixes.clone(),
                self.leases.clone(),
            )),
        )
    }

    /// The public key the key record `name` holds, if any.
    pub(crate) fn public_key(&self, name: &str) -> Option<Vec<u8>> {
        self.public.get(name).cloned()
    }

    /// Whether the snapshot holds every key of `misses`' kinds.
    fn covers(&self, misses: &Misses) -> bool {
        misses.keys.iter().all(|key| self.keys.contains(key))
            && misses.prefixes.iter().all(|p| self.prefixes.contains(p))
            && misses
                .leases
                .iter()
                .all(|lease| self.leases.contains(lease))
    }

    /// Records one key read from etcd (name already mapped).
    fn insert(&mut self, name: String, kv: &super::Kv) {
        let (value, public_key) = codec::decode(&name, &kv.value);
        if let (Value::Key(_), Some(public_key)) = (&value, public_key)
            && let Some((node, kid)) = key_record_name(&name)
        {
            self.ring.add_public(&node, &kid, public_key.clone());
            self.public.insert(name.clone(), public_key);
        }
        self.entries.insert(
            name,
            Entry {
                value,
                create_rev: kv.create_revision,
                mod_rev: kv.mod_revision,
                lease: (kv.lease != 0).then(|| LeaseId::new(kv.lease)),
            },
        );
    }
}

/// The node and kid a key record's name `admin/keys/<x>/<kid>` names.
fn key_record_name(name: &str) -> Option<(ClusterNodeId, Kid)> {
    let (node, kid) = name.strip_prefix(KEYS_PREFIX)?.split_once('/')?;
    Some((ClusterNodeId::new(node).ok()?, Kid(kid.to_owned())))
}

/// Whether a failure says the revision read at was compacted meanwhile.
fn compacted(error: &ControlPlaneError) -> bool {
    matches!(error, ControlPlaneError::Unavailable(detail)
        if detail.contains("required revision has been compacted"))
}

impl EtcdLayout2 {
    pub(crate) fn new(store: Store, node: ClusterNodeId, signer: Option<Signer>) -> Self {
        Self {
            store: Arc::new(store),
            node,
            signer,
            excluded: AtomicBool::new(false),
            #[cfg(test)]
            faults: TestFaults::default(),
        }
    }

    /// Whether this node detected its exclusion.
    pub(crate) fn excluded(&self) -> bool {
        self.excluded.load(Ordering::SeqCst)
    }

    /// Fails once the node detected its exclusion.
    fn check_not_excluded(&self) -> ControlPlaneResult<()> {
        if self.excluded() {
            return Err(ControlPlaneError::Unavailable(EXCLUDED.to_owned()));
        }
        Ok(())
    }

    // ----- Transitions --------------------------------------------------------

    /// Runs `rule` against layout 2 and applies its plan as the designated
    /// writer's transactions. See the module documentation.
    pub(crate) async fn transact<T: Send + 'static>(
        &self,
        who: Who,
        graphs: &[GraphId],
        tenants: &[TenantId],
        rule: impl Fn(&LogicalView<'_, '_>) -> ControlPlaneResult<Plan<T>>,
    ) -> ControlPlaneResult<T> {
        self.check_not_excluded()?;
        let me = &self.node;
        let start = Scope {
            graphs: graphs.to_vec(),
            tenants: tenants.to_vec(),
            nodes: Vec::new(),
        };
        for _ in 0..MAX_ATTEMPTS {
            let (snap, prepared) = self
                .store
                .fixpoint(self.signer.as_ref(), start.clone(), |plane, scope| {
                    prepare_as(plane, &who, me, scope, &rule)
                })
                .await?;
            if snap.members_rev == 0 || !snap.members.contains(me) {
                return Err(ControlPlaneError::Invalid(format!(
                    "layout 2: node {me} is not provisioned (admin/members does not list it)"
                )));
            }
            match prepared? {
                Step::Done(value) => return Ok(value),
                Step::Submit(prepared) => {
                    if let Some(value) = self.submit(&snap, prepared).await? {
                        return Ok(value);
                    }
                }
            }
        }
        Err(ControlPlaneError::Unavailable(format!(
            "the values kept changing; giving up after {MAX_ATTEMPTS} attempts"
        )))
    }

    /// Sends a prepared transition's transactions in order; `None` when a
    /// compare failed (retry). Earlier transactions of the transition stay
    /// applied, as in the model.
    async fn submit<T>(&self, snap: &Snap, prepared: Prepared<T>) -> ControlPlaneResult<Option<T>> {
        let mut revision = snap.revision;
        for txn in &prepared.txns {
            if txn.actor != Principal::Node(self.node.clone()) {
                return Err(ControlPlaneError::Invalid(format!(
                    "layout 2: a transaction by {:?} cannot be sent by node {}",
                    txn.actor, self.node
                )));
            }
            let request = self.store.etcd_txn(txn, snap.members_rev, None);
            #[cfg(test)]
            let sent = self
                .faults
                .call(&self.store.etcd, "/v3/kv/txn", &request)
                .await;
            #[cfg(not(test))]
            let sent = self.store.etcd.call("/v3/kv/txn", &request).await;
            let answer = match sent {
                Ok(answer) => answer,
                Err(failure) => return Err(self.write_failure(failure, txn)),
            };
            match super::committed(&answer)? {
                Some(applied) => revision = applied.get(),
                None => return Ok(None),
            }
        }
        Ok(Some((prepared.finish)(Revision::new(revision))))
    }

    /// The error of a transaction etcd did not apply. A refusal for lack of
    /// permission on the node's own prefix is its exclusion (gate section
    /// 9.1, step b): from then on the client refuses every request.
    fn write_failure(&self, failure: Failure, txn: &Txn) -> ControlPlaneError {
        if failure.is_lease_not_found() {
            let lease = txn
                .ops
                .iter()
                .find_map(|op| match op {
                    Op::Put { lease, .. } => *lease,
                    Op::Delete { .. } => None,
                })
                .unwrap_or(LeaseId::new(0));
            return ControlPlaneError::Conflict(Conflict::LeaseNotFound { lease });
        }
        if is_permission_denied(&failure) {
            self.excluded.store(true, Ordering::SeqCst);
            return ControlPlaneError::Unavailable(EXCLUDED.to_owned());
        }
        failure.for_write()
    }
}

impl Store {
    pub(crate) fn prefix(&self) -> &str {
        self.etcd.layout.prefix()
    }

    pub(crate) fn etcd_key(&self, name: &str) -> String {
        codec::etcd_key(self.prefix(), name)
    }

    // ----- Reading at one revision -------------------------------------------

    /// The first read of a transition: the node list, the layout record and
    /// the signing keys, at the current revision.
    pub(crate) async fn base(&self) -> ControlPlaneResult<Snap> {
        self.base_at(0).await
    }

    /// [`Self::base`] at `revision` (0: the current one).
    pub(crate) async fn base_at(&self, revision: u64) -> ControlPlaneResult<Snap> {
        let mut snap = Snap {
            revision,
            ..Snap::default()
        };
        let misses = Misses {
            keys: [codec::MEMBERS_NAME.to_owned(), LAYOUT_KEY.to_owned()].into(),
            prefixes: [KEYS_PREFIX.to_owned()].into(),
            leases: BTreeSet::new(),
        };
        self.fetch(&mut snap, misses).await?;
        if let Some(entry) = snap.entries.get(codec::MEMBERS_NAME) {
            let Value::Opaque(bytes) = &entry.value else {
                unreachable!("the members record decodes to no model value")
            };
            let key = self.etcd_key(codec::MEMBERS_NAME);
            snap.members = codec::decode_members(&key, bytes)?.into_iter().collect();
            snap.members_rev = entry.mod_rev;
        }
        snap.layout_id = match snap.entries.get(LAYOUT_KEY).map(|entry| &entry.value) {
            Some(Value::Layout { version: 2, id }) => *id,
            _ => 0,
        };
        Ok(snap)
    }

    /// Reads what `misses` names into `snap`, at `snap.revision` (at the
    /// current revision, which becomes `snap.revision`, when it is 0).
    async fn fetch(&self, snap: &mut Snap, misses: Misses) -> ControlPlaneResult<()> {
        let keys: Vec<String> = misses
            .keys
            .into_iter()
            .filter(|key| !snap.keys.contains(key))
            .collect();
        let chunk = self.max_txn_ops.max(1);
        for names in keys.chunks(chunk) {
            let mut success = Vec::with_capacity(names.len());
            for name in names {
                let mut range = json!({"key": base64_encode(self.etcd_key(name).as_bytes())});
                if snap.revision > 0 {
                    range["revision"] = json!(snap.revision.to_string());
                }
                success.push(json!({ "request_range": range }));
            }
            let answer = self
                .etcd
                .read_call("/v3/kv/txn", &json!({ "success": success }))
                .await
                .map_err(Failure::for_read)?;
            if snap.revision == 0 {
                snap.revision = header_revision(&answer)?;
            }
            let responses = answer
                .get("responses")
                .and_then(Json::as_array)
                .map_or(&[][..], Vec::as_slice);
            if responses.len() != names.len() {
                return Err(super::gateway_error(
                    "a read answered the wrong number of ranges",
                ));
            }
            for (name, response) in names.iter().zip(responses) {
                let range = response.get("response_range").unwrap_or(&Json::Null);
                if let Some(kv) = kvs(range)?.into_iter().next() {
                    snap.insert(name.clone(), &kv);
                }
                snap.keys.insert(name.clone());
            }
        }
        for prefix in misses.prefixes {
            if snap.prefixes.contains(&prefix) {
                continue;
            }
            self.fetch_prefix(snap, &prefix).await?;
            snap.prefixes.insert(prefix);
        }
        for lease in misses.leases {
            if snap.leases.insert(lease)
                && let Some(ttl_ms) = self.lease_ttl_ms(lease).await?
            {
                snap.live.insert(lease, ttl_ms);
            }
        }
        Ok(())
    }

    /// Reads every key under the name prefix `prefix`, page by page, at
    /// `snap.revision` (or the current one).
    async fn fetch_prefix(&self, snap: &mut Snap, prefix: &str) -> ControlPlaneResult<()> {
        let start = self.etcd_key(prefix);
        // A prefix ending inside a graph identifier is never ranged: the
        // reader ranges over families and namespaces only.
        let end = prefix_end(&start);
        let mut from = start.into_bytes();
        loop {
            let mut body = json!({
                "key": base64_encode(&from),
                "range_end": base64_encode(&end),
                "limit": (PAGE + 1).to_string(),
            });
            if snap.revision > 0 {
                body["revision"] = json!(snap.revision.to_string());
            }
            let (revision, found) = self.etcd.range(body).await?;
            if snap.revision == 0 {
                snap.revision = revision;
            }
            let more = found.len() > PAGE;
            for kv in found.iter().take(PAGE) {
                let key = String::from_utf8_lossy(&kv.key);
                if let Some(name) = codec::name_of(self.prefix(), &key) {
                    snap.insert(name, kv);
                }
            }
            if !more {
                return Ok(());
            }
            from = found[PAGE].key.clone();
        }
    }

    /// A lease's remaining time to live, `None` when it does not exist. It
    /// goes into the snapshot's live leases, which the layout-2 rules read
    /// only to check the lease of a write this node is about to send (etcd
    /// checks it again and refuses the write if the lease is gone). Sent
    /// once, never tried again on another member: see
    /// [`super::EtcdControlPlane::lease_alive`].
    async fn lease_ttl_ms(&self, lease: LeaseId) -> ControlPlaneResult<Option<u64>> {
        let answer = self
            .etcd
            .call(
                "/v3/lease/timetolive",
                &json!({"ID": lease.get().to_string()}),
            )
            .await
            .map_err(Failure::for_read)?;
        Ok(int(answer.get("TTL"))
            .and_then(|ttl| u64::try_from(ttl).ok())
            .map(|ttl| ttl.saturating_mul(1000)))
    }

    /// Runs `look` on snapshots at one revision until it asks for nothing
    /// the snapshot lacks; returns the snapshot and its last result.
    /// `look` returns its result, what it asked about outside `scope`, and
    /// gets the scope widened by it on the next run.
    pub(crate) async fn fixpoint<R>(
        &self,
        signer: Option<&Signer>,
        scope: Scope,
        look: impl Fn(&Plane, &Scope) -> (R, OutOfScope),
    ) -> ControlPlaneResult<(Snap, R)> {
        self.fixpoint_at(0, signer, scope, look).await
    }

    /// [`Self::fixpoint`] at `revision` (0: the current one, read again
    /// from the start if it is compacted meanwhile).
    pub(crate) async fn fixpoint_at<R>(
        &self,
        revision: u64,
        signer: Option<&Signer>,
        mut scope: Scope,
        look: impl Fn(&Plane, &Scope) -> (R, OutOfScope),
    ) -> ControlPlaneResult<(Snap, R)> {
        let at_revision = |error: ControlPlaneError| {
            if revision > 0 && compacted(&error) {
                ControlPlaneError::Compacted {
                    compact_revision: Revision::new(revision),
                }
            } else {
                error
            }
        };
        let mut snap = self.base_at(revision).await.map_err(at_revision)?;
        loop {
            let kv = snap.kv(self.max_txn_ops);
            let partial = Arc::clone(kv.partial_state().expect("a partial store"));
            let plane = Plane::for_snapshot(kv, snap.ring.clone(), signer.cloned(), snap.layout_id);
            let (result, out_of_scope) = look(&plane, &scope);
            let misses = partial.take_misses();
            if misses.is_empty() && out_of_scope.is_empty() {
                return Ok((snap, result));
            }
            if !misses.is_empty() && snap.covers(&misses) {
                return Err(ControlPlaneError::Invalid(
                    "layout 2: a lookup the snapshot holds was reported missing".to_owned(),
                ));
            }
            widen(&mut scope, out_of_scope);
            match self.fetch(&mut snap, misses).await {
                Ok(()) => {}
                // The revision was compacted while reading: start again.
                Err(error) if revision == 0 && compacted(&error) => snap = self.base().await?,
                Err(error) => return Err(at_revision(error)),
            }
        }
    }

    /// The etcd transaction of a model transaction: its compares, one on
    /// `admin/members` at `members_rev`, and its operations. `public_key`
    /// is written with a key record (operator only).
    pub(crate) fn etcd_txn(&self, txn: &Txn, members_rev: u64, public_key: Option<&[u8]>) -> Json {
        let key = |name: &str| base64_encode(self.etcd_key(name).as_bytes());
        let mut compare: Vec<Json> = txn
            .cmps
            .iter()
            .map(|cmp| {
                json!({
                    "key": key(&cmp.key),
                    "target": "MOD",
                    "result": "EQUAL",
                    "mod_revision": cmp.mod_rev.to_string(),
                })
            })
            .collect();
        compare.push(json!({
            "key": key(codec::MEMBERS_NAME),
            "target": "MOD",
            "result": "EQUAL",
            "mod_revision": members_rev.to_string(),
        }));
        let success: Vec<Json> = txn
            .ops
            .iter()
            .map(|op| match op {
                Op::Put {
                    key: name,
                    value,
                    lease,
                } => {
                    let mut put = json!({
                        "key": key(name),
                        "value": base64_encode(&codec::encode(value, public_key)),
                    });
                    if let Some(lease) = lease {
                        put["lease"] = json!(lease.get().to_string());
                    }
                    json!({ "request_put": put })
                }
                Op::Delete { key: name } => json!({"request_delete_range": {"key": key(name)}}),
            })
            .collect();
        json!({"compare": compare, "success": success})
    }

    // ----- Reads --------------------------------------------------------------

    /// Runs `look` on the whole store at one revision (every key under the
    /// prefix, and the liveness of every lease the reader asks about).
    pub(crate) async fn whole<R>(
        &self,
        look: impl Fn(&Plane) -> R,
    ) -> ControlPlaneResult<(Snap, R)> {
        self.whole_at(0, look).await
    }

    /// [`Self::whole`] at `revision` (0: the current one).
    pub(crate) async fn whole_at<R>(
        &self,
        revision: u64,
        look: impl Fn(&Plane) -> R,
    ) -> ControlPlaneResult<(Snap, R)> {
        self.fixpoint_at(revision, None, Scope::default(), |plane, _| {
            // Ranging over both namespaces makes the fixpoint read them.
            let _ = plane.kv.range("n/").count() + plane.kv.range("admin/").count();
            (look(plane), OutOfScope::default())
        })
        .await
    }

    /// The whole logical control plane at one revision: for listings and
    /// watches.
    pub(crate) async fn logical(&self) -> ControlPlaneResult<(u64, Logical)> {
        self.logical_at(0).await
    }

    /// [`Self::logical`] at `revision` (0: the current one).
    pub(crate) async fn logical_at(&self, revision: u64) -> ControlPlaneResult<(u64, Logical)> {
        let (snap, logical) = self.whole_at(revision, layout2::materialize).await?;
        Ok((snap.revision, logical))
    }

    /// What an untracked reader finds for `look`, at one revision.
    pub(crate) async fn read<R>(
        &self,
        scope: Scope,
        look: impl Fn(&Reader<'_>, &Scope) -> (R, OutOfScope),
    ) -> ControlPlaneResult<R> {
        let (_, result) = self
            .fixpoint(None, scope, |plane, scope| {
                let reader = Reader::untracked(&plane.kv, &plane.ring);
                look(&reader, scope)
            })
            .await?;
        Ok(result)
    }
}

/// Whether etcd refused a request for lack of permission.
pub(crate) fn is_permission_denied(failure: &Failure) -> bool {
    matches!(failure, Failure::Status { message, .. } if message.contains("permission denied"))
}

/// Adds what a rule asked about outside the scope to it.
fn widen(scope: &mut Scope, out_of_scope: OutOfScope) {
    for g in out_of_scope.graphs {
        if !scope.graphs.contains(&g) {
            scope.graphs.push(g);
        }
    }
    for t in out_of_scope.tenants {
        if !scope.tenants.contains(&t) {
            scope.tenants.push(t);
        }
    }
    for x in out_of_scope.nodes {
        if !scope.nodes.contains(&x) {
            scope.nodes.push(x);
        }
    }
}

/// A prepared transition, or its result when it writes nothing.
enum Step<T> {
    Done(T),
    Submit(Prepared<T>),
}

/// Resolves the designated writer on `plane` and prepares the transition,
/// as the in-memory control plane does on layout 2.
fn prepare_as<T: Send + 'static>(
    plane: &Plane,
    who: &Who,
    me: &ClusterNodeId,
    scope: &Scope,
    rule: &impl Fn(&LogicalView<'_, '_>) -> ControlPlaneResult<Plan<T>>,
) -> (ControlPlaneResult<Step<T>>, OutOfScope) {
    let (writer, adoption) = {
        let reader = Reader::untracked(&plane.kv, &plane.ring);
        match who {
            Who::Node => (Some(me.clone()), Adoption::No),
            Who::Adopter => (Some(me.clone()), Adoption::CandidateOnly),
            Who::Promoted { accept_data_loss } => (
                Some(me.clone()),
                Adoption::PromotedCandidate {
                    accept_data_loss: *accept_data_loss,
                },
            ),
            Who::Holder(graph) => (
                reader.current(graph).holder().map(|(node, _)| node.clone()),
                Adoption::No,
            ),
            Who::MoveDestination(graph) => (
                reader
                    .move_request(graph)
                    .map(|shown| shown.request.value.destination),
                Adoption::No,
            ),
            Who::MigrationSource(graph) => (
                reader.migration(graph).map(|shown| shown.source),
                Adoption::No,
            ),
        }
    };
    if writer.as_ref() != Some(me) {
        // Nobody else's transition is this node's to write: the rule must
        // find nothing to do (an idempotent repeat), or it is refused.
        let reader = Reader::untracked(&plane.kv, &plane.ring);
        let view = LogicalView::new(&reader, &scope.graphs, &scope.tenants, &scope.nodes);
        let result = rule(&view).and_then(|plan| {
            if plan.writes.is_empty() {
                Ok(Step::Done(plan.finish(Revision::new(plane.kv.revision()))))
            } else {
                Err(match writer {
                    Some(owner) => ControlPlaneError::Conflict(Conflict::NotOwner { owner }),
                    None => ControlPlaneError::Invalid(
                        "layout 2 role gap: a write without a designated writer".to_owned(),
                    ),
                })
            }
        });
        return (result, view.out_of_scope());
    }
    let (prepared, out_of_scope) = ops::prepare_with(plane, me, adoption, scope, rule);
    let step = prepared.map(|prepared| {
        if prepared.txns.is_empty() {
            Step::Done((prepared.finish)(Revision::new(plane.kv.revision())))
        } else {
            Step::Submit(prepared)
        }
    });
    (step, out_of_scope)
}
