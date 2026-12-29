//! Writing a rebuilt catalog to a new etcd (ADR 0053 decision 5, #343):
//! `cluster rebuild-catalog`, and what a node reads of it.
//!
//! The prefix must hold only what `cluster init` and `cluster provision`
//! wrote. The tool first writes its record `admin/rebuild`, unfinished, then
//! every graph as the layout upgrade writes one (a creation mark and a
//! record received at epoch 0), reads the catalog back and compares it, and
//! last marks the record finished. No node starts on an unfinished rebuild.
//! Every write compares the record's modification revision and that its key
//! is absent, so an interrupted run is completed by the same command and
//! two runs never mix.

use std::collections::BTreeMap;

use serde_json::{Value as Json, json};

use crate::auth::EtcdAuth;
use crate::error::ControlPlaneError;
use crate::etcd::transport::Failure;
use crate::etcd::{EtcdConfig, EtcdControlPlane, base64_encode, kvs};
use crate::ids::{ClusterNodeId, EtcdClusterId};
use crate::layout2::values::LAYOUT_KEY;
use crate::model::CatalogEntry;
use crate::plane::{BoxFuture, ControlPlane, ControlPlaneResult};
use crate::rebuild::Plan;

use super::super::{Store, codec};
use super::{Manifest, Read, TenantManifest, Upgrade, graphs_target, refusal};

/// The tool's record, written only by root.
pub(crate) const REBUILD_NAME: &str = "admin/rebuild";

/// The value of `admin/rebuild`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RebuildRecord {
    /// [`Plan::digest`].
    pub(crate) plan: String,
    /// The etcd cluster that was lost.
    pub(crate) old_cluster: EtcdClusterId,
    /// Every node of the old cluster, with its inventory's digest unless it
    /// was left out.
    pub(crate) nodes: BTreeMap<ClusterNodeId, Option<String>>,
    /// The catalog is complete and verified.
    pub(crate) finished: bool,
}

impl RebuildRecord {
    fn of(plan: &Plan) -> Self {
        Self {
            plan: plan.digest(),
            old_cluster: plan.old_cluster,
            nodes: plan.nodes.clone(),
            finished: false,
        }
    }

    fn encode(&self) -> Vec<u8> {
        let nodes: serde_json::Map<String, Json> = self
            .nodes
            .iter()
            .map(|(node, inventory)| (node.as_str().to_owned(), json!(inventory)))
            .collect();
        serde_json::to_vec(&json!({
            "v": 1,
            "kind": "rebuild",
            "plan": self.plan,
            "old_cluster": self.old_cluster.to_string(),
            "nodes": nodes,
            "finished": self.finished,
        }))
        .expect("a JSON value always encodes")
    }

    pub(super) fn decode(key: &str, bytes: &[u8]) -> ControlPlaneResult<Self> {
        let corrupt = |detail: &str| ControlPlaneError::Corrupt {
            key: key.to_owned(),
            detail: detail.to_owned(),
        };
        let doc: Json = serde_json::from_slice(bytes).map_err(|_| corrupt("not JSON"))?;
        if doc.get("v").and_then(Json::as_u64) != Some(1)
            || doc.get("kind").and_then(Json::as_str) != Some("rebuild")
        {
            return Err(corrupt("not a rebuild record of version 1"));
        }
        let text = |field: &str| doc.get(field).and_then(Json::as_str);
        let mut nodes = BTreeMap::new();
        for (node, inventory) in doc
            .get("nodes")
            .and_then(Json::as_object)
            .ok_or_else(|| corrupt("no nodes"))?
        {
            let node = ClusterNodeId::new(node).map_err(|_| corrupt("an invalid node"))?;
            let inventory = match inventory {
                Json::Null => None,
                Json::String(digest) => Some(digest.clone()),
                _ => return Err(corrupt("an invalid inventory digest")),
            };
            nodes.insert(node, inventory);
        }
        Ok(Self {
            plan: text("plan").ok_or_else(|| corrupt("no plan"))?.to_owned(),
            old_cluster: text("old_cluster")
                .and_then(|id| u64::from_str_radix(id, 16).ok())
                .and_then(EtcdClusterId::new)
                .ok_or_else(|| corrupt("no old cluster"))?,
            nodes,
            finished: doc
                .get("finished")
                .and_then(Json::as_bool)
                .ok_or_else(|| corrupt("no finished flag"))?,
        })
    }
}

/// `admin/rebuild` as `etcd` holds it.
pub(crate) async fn read_record(
    etcd: &EtcdControlPlane,
) -> ControlPlaneResult<Option<RebuildRecord>> {
    let key = codec::etcd_key(etcd.layout.prefix(), REBUILD_NAME);
    let answer = etcd
        .read_call(
            "/v3/kv/range",
            &json!({"key": base64_encode(key.as_bytes())}),
        )
        .await
        .map_err(Failure::for_read)?;
    kvs(&answer)?
        .first()
        .map(|kv| RebuildRecord::decode(&key, &kv.value))
        .transpose()
}

/// A catalog rebuild as one node reads it ([`read_catalog_rebuild`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogRebuild {
    /// The etcd cluster that was lost.
    pub old_cluster: EtcdClusterId,
    /// Whether the catalog is complete.
    pub finished: bool,
    /// The digest of the node's inventory the rebuild used; `None` when it
    /// used none of this node.
    pub inventory: Option<String>,
    /// The catalog's entries of the graphs the node owns; empty before the
    /// rebuild is finished.
    pub owned: Vec<CatalogEntry>,
}

/// Reads the etcd cluster ID and the catalog rebuild recorded in the etcd
/// of `config`, if any, for `node` (ADR 0053 decision 6). `auth` needs read
/// access only: a node's own user.
///
/// # Errors
///
/// The transport's error; [`ControlPlaneError::Corrupt`] when the record
/// does not decode.
pub fn read_catalog_rebuild<'a>(
    config: &EtcdConfig,
    auth: &EtcdAuth,
    node: &'a ClusterNodeId,
    max_txn_ops: usize,
) -> BoxFuture<'a, ControlPlaneResult<(EtcdClusterId, Option<CatalogRebuild>)>> {
    let etcd = EtcdControlPlane::connect_with_auth(config.clone(), auth.clone());
    Box::pin(async move {
        let store = Store {
            etcd: etcd?,
            max_txn_ops,
        };
        let cluster = store.etcd.cluster_id().await?;
        let Some(record) = read_record(&store.etcd).await? else {
            return Ok((cluster, None));
        };
        let mut owned = Vec::new();
        if record.finished {
            let (_, logical) = store.logical().await?;
            owned = logical
                .graphs
                .into_values()
                .map(|entry| entry.value)
                .filter(|entry| entry.owner == *node)
                .collect();
        }
        let rebuild = CatalogRebuild {
            old_cluster: record.old_cluster,
            finished: record.finished,
            inventory: record.nodes.get(node).cloned().flatten(),
            owned,
        };
        Ok((cluster, Some(rebuild)))
    })
}

/// What [`Upgrade::rebuild`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Rebuilt {
    /// The keys this run wrote, the record excluded.
    pub(crate) written: usize,
    /// The run found this rebuild finished and changed nothing.
    pub(crate) already: bool,
}

/// The rebuilt catalog as the upgrade's manifest.
fn manifest(plan: &Plan) -> Manifest {
    let mut manifest = Manifest::default();
    for (graph, planned) in &plan.graphs {
        let tenant = planned.entry.tenant.clone();
        manifest
            .tenants
            .entry(tenant)
            .or_insert_with(TenantManifest::default)
            .graphs += 1;
        manifest.graphs.insert(graph.clone(), planned.entry.clone());
    }
    manifest
}

/// The digest of the catalog `plan` writes.
pub(crate) fn catalog_digest(plan: &Plan) -> String {
    manifest(plan).digest()
}

impl Upgrade {
    /// The checks before every write: the etcd is another one than the
    /// lost one, holds layout 2 with every owner of `target`, and nothing
    /// else than `init` and `provision` write, or this same rebuild.
    /// Returns whether the rebuild is finished already.
    fn check_rebuild(
        read: &Read,
        plan: &Plan,
        record: &RebuildRecord,
        target: &BTreeMap<String, Vec<u8>>,
    ) -> ControlPlaneResult<bool> {
        let invalid = |message: String| Err(ControlPlaneError::Invalid(message));
        if read.version()? != 2 {
            return invalid(
                "etcd holds no control-plane layout 2: run `cluster init` and `cluster \
                 provision` for every node first"
                    .to_owned(),
            );
        }
        if let Some((found, _)) = &read.rebuild {
            if found.plan != record.plan {
                return invalid(if found.finished {
                    "the catalog was already rebuilt, from other inventories or decisions"
                        .to_owned()
                } else {
                    "an unfinished rebuild with other inventories or decisions is recorded: \
                     complete it with the ones it was started with, or start again on an empty \
                     etcd"
                        .to_owned()
                });
            }
            if found.finished {
                return Ok(true);
            }
        }
        let mut problems = Vec::new();
        if read.state.is_some() {
            problems.push("a layout upgrade is recorded".to_owned());
        }
        for (what, keys) in [
            ("layout-1 key", read.l1_data.keys().collect::<Vec<_>>()),
            ("layout-1 key", read.in_flight.iter().collect()),
            ("key attached to a lease", read.leased.iter().collect()),
            ("unknown key", read.unknown.iter().collect()),
            ("undecodable value", read.corrupt.iter().collect()),
        ] {
            problems.extend(keys.into_iter().map(|key| format!("{what} {key}")));
        }
        for (name, (value, _)) in &read.l2 {
            let provisioned = name == codec::MEMBERS_NAME || name.starts_with("admin/keys/");
            let ours = read.rebuild.is_some() && target.get(name) == Some(value);
            if !provisioned && !ours {
                problems.push(format!("key {name}"));
            }
        }
        if !problems.is_empty() {
            return Err(refusal(
                "etcd holds more than `cluster init` and `cluster provision` write; stop every \
                 node and rebuild on a new etcd",
                &problems,
            ));
        }
        let members = match read.l2.get(codec::MEMBERS_NAME) {
            Some((value, _)) => codec::decode_members(codec::MEMBERS_NAME, value)?,
            None => Vec::new(),
        };
        let missing: Vec<String> = plan
            .graphs
            .values()
            .map(|planned| &planned.entry.owner)
            .filter(|owner| !members.contains(owner))
            .map(ToString::to_string)
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        if !missing.is_empty() {
            return Err(refusal(
                "nodes that own graphs are not provisioned: run `cluster provision` for each",
                &missing,
            ));
        }
        Ok(false)
    }

    fn rebuild_target(plan: &Plan) -> BTreeMap<String, Vec<u8>> {
        plan.graphs
            .values()
            .next()
            .map_or_else(BTreeMap::new, |any| {
                graphs_target(&manifest(plan), &any.entry.owner)
            })
    }

    async fn check_new_cluster(&self, plan: &Plan) -> ControlPlaneResult<()> {
        let found = self
            .retrying(|| async { self.store.etcd.cluster_id().await.map(Some) })
            .await?;
        if found == plan.old_cluster {
            return Err(ControlPlaneError::Invalid(format!(
                "the endpoints reach etcd cluster {found}, the one the nodes already belong to: \
                 rebuild on a new etcd cluster"
            )));
        }
        Ok(())
    }

    /// Makes the checks of [`Self::rebuild`] and writes nothing; whether
    /// the rebuild is finished already.
    pub(crate) async fn rebuild_plan(&self, plan: &Plan) -> ControlPlaneResult<bool> {
        self.check_new_cluster(plan).await?;
        let read = self.read().await?;
        let target = Self::rebuild_target(plan);
        Self::check_rebuild(&read, plan, &RebuildRecord::of(plan), &target)
    }

    /// Writes the catalog of `plan`, which has no undecided graph; see the
    /// module documentation. Safe to interrupt and run again.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] when a check refuses (nothing was
    /// written, or an earlier run's writes stay); the transport's error when
    /// etcd did not decide.
    pub(crate) async fn rebuild(&self, plan: &Plan) -> ControlPlaneResult<Rebuilt> {
        self.check_new_cluster(plan).await?;
        let record = RebuildRecord::of(plan);
        let target = Self::rebuild_target(plan);
        let written = std::sync::atomic::AtomicUsize::new(0);
        let already = self
            .retrying(|| async {
                let read = self.read().await?;
                if Self::check_rebuild(&read, plan, &record, &target)? {
                    return Ok(Some(true));
                }
                let Some((_, rev)) = &read.rebuild else {
                    // Recorded first; the next turn writes the catalog.
                    self.put_rebuild(&record, 0, read.layout_rev()).await?;
                    return Ok(None);
                };
                let missing: Vec<(&String, &Vec<u8>)> = target
                    .iter()
                    .filter(|(name, _)| !read.l2.contains_key(*name))
                    .collect();
                // Two compares besides one per key: within --max-txn-ops.
                let batch = self.store.max_txn_ops.saturating_sub(2).max(1);
                for chunk in missing.chunks(batch) {
                    let mut compare = vec![
                        self.cmp(LAYOUT_KEY, read.layout_rev()),
                        self.cmp(REBUILD_NAME, *rev),
                    ];
                    let mut success = Vec::with_capacity(chunk.len());
                    for (name, value) in chunk {
                        compare.push(self.cmp(name, 0));
                        #[cfg(test)]
                        let value = &self.corrupted(name, value);
                        success.push(json!({"request_put": {
                            "key": self.b64(name),
                            "value": base64_encode(value),
                        }}));
                    }
                    if !self
                        .txn(&json!({"compare": compare, "success": success}))
                        .await?
                    {
                        return Ok(None);
                    }
                    written.fetch_add(chunk.len(), std::sync::atomic::Ordering::Relaxed);
                }
                Ok(Some(false))
            })
            .await?;
        let written = written.into_inner();
        if already {
            return Ok(Rebuilt { written, already });
        }
        let (_, problems) = self.compare_layout2(&manifest(plan)).await?;
        if !problems.is_empty() {
            return Err(refusal(
                "the catalog read back does not match the plan; no node starts on it: start \
                 again on an empty etcd",
                &problems,
            ));
        }
        let finished = RebuildRecord {
            finished: true,
            ..record.clone()
        };
        self.retrying(|| async {
            let read = self.read().await?;
            if Self::check_rebuild(&read, plan, &record, &target)? {
                return Ok(Some(()));
            }
            let rev = read.rebuild.as_ref().map_or(0, |(_, rev)| *rev);
            let put = self.put_rebuild(&finished, rev, read.layout_rev()).await?;
            Ok(put.then_some(()))
        })
        .await?;
        Ok(Rebuilt { written, already })
    }

    /// Writes the record when `admin/rebuild` still has modification
    /// revision `expected`.
    async fn put_rebuild(
        &self,
        record: &RebuildRecord,
        expected: u64,
        layout_rev: u64,
    ) -> ControlPlaneResult<bool> {
        self.txn(&json!({
            "compare": [
                self.cmp(REBUILD_NAME, expected),
                self.cmp(LAYOUT_KEY, layout_rev),
            ],
            "success": [{"request_put": {
                "key": self.b64(REBUILD_NAME),
                "value": base64_encode(&record.encode()),
            }}],
        }))
        .await
    }
}
