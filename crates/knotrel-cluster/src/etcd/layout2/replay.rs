//! Model traces replayed against etcd (#409 W2, the correspondence check of
//! the store's semantics).
//!
//! The gate simulator runs with its store's events recorded
//! ([`recording`]): users created, write roles revoked and granted, leases
//! granted, revoked and ended, keys seeded, and every transaction with the
//! result the model gave it. Each event is then sent to a real etcd as the
//! principal that made it (node `x` as etcd user `x`, whose role writes
//! only `n/x/`; the operator as root), and etcd's outcome is compared with
//! the model's:
//!
//! - a transaction the model applied must be applied by etcd, and one it
//!   refused must be refused, for the same reason (compare failed,
//!   permission denied, too many operations, duplicate key, lease not
//!   found). The model checks a put's lease before the compares and etcd
//!   after them, so "lease not found" and "compare failed" are counted as
//!   the same refusal (nothing applied either way), reported apart;
//! - the final store must be the same: the same keys, values and leases,
//!   and modification revisions that map onto each other.
//!
//! Compares are translated through the revision map: a model compare on
//! key k at modification revision m becomes a compare at the etcd revision
//! of the write that gave k revision m in the model (0 stays 0).

use std::collections::{BTreeMap, HashMap};

use serde_json::{Value as Json, json};

use super::*;
use crate::etcd::layout2::codec;
use crate::layout2::kv::recording::{self, Event};
use crate::layout2::kv::{Kv as ModelKv, Op, Principal, Txn, TxnError};
use crate::layout2::sim::{self, Class};

/// How etcd (or the model) ended one request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Outcome {
    Applied,
    CompareFailed,
    PermissionDenied,
    LeaseNotFound,
    TooManyOps,
    DuplicateKey,
    Other,
}

fn model_outcome<T>(result: &Result<T, TxnError>) -> Outcome {
    match result {
        Ok(_) => Outcome::Applied,
        Err(TxnError::CompareFailed) => Outcome::CompareFailed,
        Err(TxnError::PermissionDenied(_)) => Outcome::PermissionDenied,
        Err(TxnError::LeaseNotFound(_)) => Outcome::LeaseNotFound,
        Err(TxnError::TooManyOps(_)) => Outcome::TooManyOps,
        Err(TxnError::DuplicateKey(_)) => Outcome::DuplicateKey,
    }
}

fn etcd_outcome(answer: &Result<Json, Failure>) -> Outcome {
    match answer {
        // proto3 JSON leaves out `succeeded: false`.
        Ok(answer) => {
            if answer.get("succeeded").and_then(Json::as_bool) == Some(true) {
                Outcome::Applied
            } else {
                Outcome::CompareFailed
            }
        }
        Err(Failure::Status { message, .. }) => {
            if message.contains("permission denied") {
                Outcome::PermissionDenied
            } else if message.contains("requested lease not found") {
                Outcome::LeaseNotFound
            } else if message.contains("too many operations") {
                Outcome::TooManyOps
            } else if message.contains("duplicate key") {
                Outcome::DuplicateKey
            } else {
                Outcome::Other
            }
        }
        Err(_) => Outcome::Other,
    }
}

/// The comparison of one replayed run.
#[derive(Debug, Default)]
pub(super) struct Report {
    pub(super) events: usize,
    pub(super) transactions: usize,
    /// (model, etcd) outcome pairs and their counts.
    pub(super) outcomes: BTreeMap<(Outcome, Outcome), usize>,
    /// Disagreements that are not the lease/compare ordering.
    pub(super) mismatches: Vec<String>,
    /// Differences of the final stores.
    pub(super) state: Vec<String>,
}

impl Report {
    fn record(&mut self, what: &str, model: Outcome, etcd: Outcome) {
        *self.outcomes.entry((model, etcd)).or_default() += 1;
        let same = model == etcd
            || matches!(
                (model, etcd),
                (Outcome::LeaseNotFound, Outcome::CompareFailed)
                    | (Outcome::CompareFailed, Outcome::LeaseNotFound)
            );
        if !same {
            self.mismatches
                .push(format!("{what}: model {model:?}, etcd {etcd:?}"));
        }
    }
}

struct Replayer<'e> {
    env: &'e Env,
    operator: Operator,
    clients: HashMap<ClusterNodeId, EtcdControlPlane>,
    /// The model store, replayed from the events (a check of the log).
    model: ModelKv,
    leases: HashMap<LeaseId, LeaseId>,
    /// (key, model modification revision) -> etcd modification revision.
    revisions: HashMap<(String, u64), u64>,
    report: Report,
}

fn header_revision(answer: &Json) -> u64 {
    super::super::super::header_revision(answer).expect("a header")
}

impl Replayer<'_> {
    fn key(&self, name: &str) -> String {
        base64_encode(codec::etcd_key(EtcdConfig::DEFAULT_PREFIX, name).as_bytes())
    }

    fn client(&self, actor: &Principal) -> &EtcdControlPlane {
        match actor {
            Principal::Node(x) => &self.clients[x],
            Principal::Operator => &self.operator.store.etcd,
        }
    }

    async fn root(&self, path: &str, body: Json) -> Json {
        self.operator
            .store
            .etcd
            .call(path, &body)
            .await
            .unwrap_or_else(|failure| panic!("{path}: {failure:?}"))
    }

    fn etcd_lease(&self, lease: LeaseId) -> LeaseId {
        // A lease the model never granted maps to one etcd never granted.
        self.leases
            .get(&lease)
            .copied()
            .unwrap_or(LeaseId::new(0x7fff_0000_0000_0001))
    }

    fn etcd_txn(&self, txn: &Txn) -> Json {
        let compare: Vec<Json> = txn
            .cmps
            .iter()
            .map(|cmp| {
                let revision = if cmp.mod_rev == 0 {
                    0
                } else {
                    // A revision no write gave the key cannot match.
                    self.revisions
                        .get(&(cmp.key.clone(), cmp.mod_rev))
                        .copied()
                        .unwrap_or(u64::MAX >> 2)
                };
                json!({"key": self.key(&cmp.key), "target": "MOD", "result": "EQUAL",
                       "mod_revision": revision.to_string()})
            })
            .collect();
        let success: Vec<Json> = txn
            .ops
            .iter()
            .map(|op| match op {
                Op::Put { key, value, lease } => {
                    let mut put = json!({
                        "key": self.key(key),
                        "value": base64_encode(&codec::encode(value, None)),
                    });
                    if let Some(lease) = lease {
                        put["lease"] = json!(self.etcd_lease(*lease).get().to_string());
                    }
                    json!({ "request_put": put })
                }
                Op::Delete { key } => json!({"request_delete_range": {"key": self.key(key)}}),
            })
            .collect();
        json!({"compare": compare, "success": success})
    }

    async fn event(&mut self, event: Event) {
        self.report.events += 1;
        match event {
            Event::AddUser(x) => {
                self.model.add_user(x.clone());
                let password = format!("{x}-password");
                self.operator
                    .provision(&x, &password, None)
                    .await
                    .expect("provisions");
                self.clients
                    .insert(x.clone(), self.env.client(x.as_str(), &password));
            }
            Event::WriteRole(x, granted) => {
                self.model.set_write_role(&x, granted);
                if granted {
                    self.operator.readmit(&x).await.expect("grants");
                } else {
                    self.operator
                        .until_applied_for_tests(&x)
                        .await
                        .expect("revokes");
                }
            }
            Event::Grant { lease, ttl_ms } => {
                if std::env::var("KNOTREL_TEST_L2_REPLAY_TRACE").is_ok() {
                    eprintln!("grant {lease:?}");
                }
                let mirrored = self.model.grant(ttl_ms, 0);
                assert_eq!(mirrored, lease, "the log replays to the same leases");
                let answer = self
                    .root("/v3/lease/grant", json!({"TTL": "3600", "ID": "0"}))
                    .await;
                let id = super::super::super::uint(answer.get("ID")).expect("an ID");
                self.leases.insert(lease, LeaseId::new(id));
            }
            Event::Revoke {
                actor,
                lease,
                result,
            } => {
                let mirrored = self.model.revoke(&actor, lease);
                assert_eq!(mirrored, result, "the log replays to the same results");
                let body = json!({"ID": self.etcd_lease(lease).get().to_string()});
                let answer = self.client(&actor).call("/v3/lease/revoke", &body).await;
                let etcd = match &answer {
                    Ok(_) => Outcome::Applied,
                    // Revoking a lease that no longer exists succeeds in the model.
                    Err(failure) if failure.is_lease_not_found() => Outcome::Applied,
                    other => etcd_outcome(other),
                };
                self.report.record(
                    &format!("revoke {lease:?} by {actor:?}"),
                    model_outcome(&result),
                    etcd,
                );
                self.map_revisions_after_delete(&answer);
            }
            Event::EndLease { lease, keys } => {
                let mirrored = self.model.end_lease(lease);
                assert_eq!(mirrored, keys, "the log replays to the same results");
                let body = json!({"ID": self.etcd_lease(lease).get().to_string()});
                let answer = self
                    .operator
                    .store
                    .etcd
                    .call("/v3/lease/revoke", &body)
                    .await;
                if std::env::var("KNOTREL_TEST_L2_REPLAY_TRACE").is_ok() {
                    eprintln!("end {lease:?} -> {:?}: {answer:?}", self.leases.get(&lease));
                }
            }
            Event::Seed { key, value } => {
                self.model.seed(key.clone(), value.clone());
                let body = json!({"key": self.key(&key), "value": base64_encode(&codec::encode(&value, None))});
                let answer = self.root("/v3/kv/put", body).await;
                let model_rev = self.model.mod_rev(&key);
                self.revisions
                    .insert((key, model_rev), header_revision(&answer));
            }
            Event::Apply { txn, result } => {
                self.report.transactions += 1;
                let mirrored = self.model.apply(&txn);
                assert_eq!(mirrored, result, "the log replays to the same results");
                let request = self.etcd_txn(&txn);
                let answer = self.client(&txn.actor).call("/v3/kv/txn", &request).await;
                let etcd = etcd_outcome(&answer);
                if std::env::var("KNOTREL_TEST_L2_REPLAY_TRACE").is_ok() {
                    eprintln!(
                        "txn {:?} model {result:?} etcd {etcd:?}",
                        txn.ops
                            .iter()
                            .map(|op| match op {
                                Op::Put { key, lease, .. } => format!("put {key} {lease:?}"),
                                Op::Delete { key } => format!("del {key}"),
                            })
                            .collect::<Vec<_>>()
                    );
                }
                let what = format!(
                    "txn by {:?} on {:?}",
                    txn.actor,
                    txn.ops.iter().map(Op::key).collect::<Vec<_>>()
                );
                self.report.record(&what, model_outcome(&result), etcd);
                if let (Ok(model_rev), Ok(answer), Outcome::Applied) = (&result, &answer, etcd) {
                    let revision = header_revision(answer);
                    for op in &txn.ops {
                        if let Op::Put { key, .. } = op {
                            self.revisions.insert((key.clone(), *model_rev), revision);
                        }
                    }
                }
            }
        }
    }

    fn map_revisions_after_delete(&mut self, _answer: &Result<Json, Failure>) {
        // Deleted keys need no mapping: a compare on them is at 0.
    }

    /// Compares the final stores.
    async fn compare_state(&mut self) {
        let prefix = EtcdConfig::DEFAULT_PREFIX;
        let (_, found) = self
            .operator
            .store
            .etcd
            .range(json!({"key": base64_encode(prefix.as_bytes()), "range_end": base64_encode(&prefix_end(prefix))}))
            .await
            .expect("reads");
        let mut etcd: BTreeMap<String, super::super::super::Kv> = BTreeMap::new();
        for kv in found {
            let key = String::from_utf8_lossy(&kv.key).into_owned();
            let name = codec::name_of(prefix, &key).expect("a layout-2 name");
            // Not model keys: the tool's node list.
            if name == codec::MEMBERS_NAME {
                continue;
            }
            etcd.insert(name, kv);
        }
        let model: BTreeMap<String, crate::layout2::kv::Entry> = self
            .model
            .range("")
            .map(|(key, entry)| (key.clone(), entry.clone()))
            .collect();
        for (name, entry) in &model {
            let Some(kv) = etcd.remove(name) else {
                self.report.state.push(format!("{name}: in the model only"));
                continue;
            };
            let (value, _) = codec::decode(name, &kv.value);
            if value != entry.value {
                self.report.state.push(format!(
                    "{name}: value {value:?} != model {:?}",
                    entry.value
                ));
            }
            let lease = (kv.lease != 0).then(|| LeaseId::new(kv.lease));
            if lease != entry.lease.map(|lease| self.etcd_lease(lease)) {
                self.report.state.push(format!(
                    "{name}: lease {lease:?} != model {:?}",
                    entry.lease
                ));
            }
            let expected = self.revisions.get(&(name.clone(), entry.mod_rev)).copied();
            if expected != Some(kv.mod_revision) {
                self.report.state.push(format!(
                    "{name}: revision {} != the image {expected:?} of model revision {}",
                    kv.mod_revision, entry.mod_rev
                ));
            }
        }
        for name in etcd.keys() {
            self.report.state.push(format!("{name}: in etcd only"));
        }
    }
}

/// Runs one seed of `class` in the model and replays it against etcd.
pub(super) async fn replay(env: &Env, class: Class, seed: u64) -> Report {
    let (outcome, events) = sim::run_recorded(class, seed);
    assert!(
        outcome.violation.is_none(),
        "{class:?} seed {seed}: {:?}",
        outcome.violation
    );
    replay_events(env, events).await
}

/// Replays recorded model events against etcd.
pub(super) async fn replay_events(env: &Env, events: Vec<Event>) -> Report {
    let operator = reset(env).await;
    let mut replayer = Replayer {
        env,
        operator,
        clients: HashMap::new(),
        model: ModelKv::default(),
        leases: HashMap::new(),
        revisions: HashMap::new(),
        report: Report::default(),
    };
    for event in events {
        replayer.event(event).await;
    }
    replayer.compare_state().await;
    let _ = recording::take();
    replayer.report
}
