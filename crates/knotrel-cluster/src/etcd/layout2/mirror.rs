//! The incremental routing watch of layout 2 on etcd (#409 W3).
//!
//! W2's watch derived the whole logical control plane again at every etcd
//! revision it received: one read of every key under the prefix, then the
//! model's `materialize`, `O(keys)` in etcd traffic and in work per change.
//! A [`Mirror`] instead keeps every key under the prefix in memory, built
//! from one read at the watch's start revision, and applies each revision's
//! events to it. It then derives the logical state again only for what the
//! changed keys can affect.
//!
//! # What a key can affect
//!
//! The watch reports four kinds of logical change: catalog entries, claims
//! and migrations, all per graph, and node registrations. The model's
//! reader rule (`reader.rs`) derives them from these keys only:
//!
//! - **graph `g`'s entry, claim and migration** read, for each provisioned
//!   node `x`, `n/x/graphs/g`, `n/x/claims/g`, `n/x/created/g` and
//!   `n/x/migrations/g`, the operator records `admin/operator/g/*`, and the
//!   global keys below. A record stored under `n/x/graphs/g` whose value
//!   names another graph `h` is ignored by `g`'s rule, but it makes `h` a
//!   graph the reader lists, so it affects `h` too;
//! - **node `x`'s registration** reads `n/x/node`;
//! - **global keys**, which can affect every graph and node: the node list
//!   `admin/members` (the namespaces a reader enumerates), the layout record
//!   `admin/layout` (which receipts verify) and the signing keys
//!   `admin/keys/*` (which receipts verify).
//!
//! Every other key (tenant counters, reservations, drains, move requests and
//! replies, the liveness key) affects none of the four, so it changes the
//! mirror and nothing else.
//!
//! # The update and its correctness
//!
//! For a revision, the mirror applies every event, collects the graphs and
//! nodes the changed keys name (old and new values both, for records), and,
//! if a global key changed, marks everything affected. It derives the
//! logical state of the affected graphs and nodes from the mirror with the
//! model's reader, as the whole read did, and reports the difference from
//! its previous state for exactly those. The invariant is that the mirror
//! equals the etcd store at the last revision applied, and the logical state
//! it keeps equals `materialize` of that store, restricted to the four
//! kinds. It holds at the start (both come from one read at the start
//! revision) and after each revision: the logical state of a graph or node
//! that no changed key can affect is unchanged, by the list above, and every
//! other one is derived again. The reported changes are therefore those of
//! W2's watch, in the same order (`changes` over the affected subset). The
//! test `the_mirror_matches_whole_reads` checks this against `materialize`
//! on model runs of every gate class.
//!
//! # Cost
//!
//! The start costs one read of the prefix, as before. A revision that
//! changes `k` keys costs `O(k log K)` to apply, plus `O(a·N)` reader lookups
//! for the `a` graphs and nodes they name and `N` provisioned nodes, and no
//! etcd request. A change to a global key (provisioning a node, registering
//! or retiring a signing key: operator actions) costs `O(G·N)`, as one
//! revision of the W2 watch did, still without an etcd request. Memory is
//! the size of the prefix's keys and values, plus the logical state.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::ControlPlaneError;
use crate::ids::{ClusterNodeId, GraphId, LeaseId};
use crate::layout2::kv::{Entry, Kv as ModelKv};
use crate::layout2::reader::Reader;
use crate::layout2::values::{LAYOUT_KEY, Value, graph_of};
use crate::layout2::{Logical, values::Keyring};
use crate::model::Change;
use crate::plane::ControlPlaneResult;

use super::{KEYS_PREFIX, Snap, codec, key_record_name};

/// One key's change at a revision, as etcd's watch reports it, with the key
/// already mapped to its layout-2 name: its new value, or `None` once
/// deleted.
#[derive(Clone, Debug)]
pub(crate) struct KeyChange {
    pub(crate) name: String,
    pub(crate) after: Option<Stored>,
}

/// A key's stored state, as a range or a watch event carries it.
#[derive(Clone, Debug)]
pub(crate) struct Stored {
    pub(crate) value: Vec<u8>,
    pub(crate) create_rev: u64,
    pub(crate) mod_rev: u64,
    pub(crate) lease: u64,
}

/// What one revision's changes affect.
#[derive(Debug, Default)]
struct Affected {
    all: bool,
    graphs: BTreeSet<GraphId>,
    nodes: BTreeSet<ClusterNodeId>,
}

/// The in-memory copy of layout 2 under the prefix, and the logical state
/// derived from it. See the module documentation.
pub(crate) struct Mirror {
    kv: ModelKv,
    ring: Keyring,
    /// The etcd key prefix, for decoding the node list.
    prefix: String,
    /// The node list `admin/members`.
    members: BTreeSet<ClusterNodeId>,
    /// The logical state: graphs, claims, migrations and nodes only.
    logical: Logical,
}

impl std::fmt::Debug for Mirror {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Mirror")
            .field("revision", &self.kv.revision())
            .field("members", &self.members.len())
            .finish_non_exhaustive()
    }
}

/// The node a registration key `n/<x>/node` names.
fn registration_of(name: &str) -> Option<ClusterNodeId> {
    let node = name.strip_prefix("n/")?.strip_suffix("/node")?;
    if node.contains('/') {
        return None;
    }
    ClusterNodeId::new(node).ok()
}

impl Mirror {
    /// A mirror of `snap`, a whole read (every key under the prefix) at one
    /// revision.
    pub(crate) fn new(snap: &Snap, prefix: &str, max_txn_ops: usize) -> Self {
        let kv = ModelKv::mirror(
            snap.revision,
            snap.entries.clone(),
            snap.members.clone(),
            max_txn_ops,
        );
        let mut mirror = Self {
            kv,
            ring: snap.ring.clone(),
            prefix: prefix.to_owned(),
            members: snap.members.clone(),
            logical: Logical::default(),
        };
        mirror.derive(&Affected {
            all: true,
            ..Affected::default()
        });
        mirror
    }

    /// The revision the mirror reflects.
    pub(crate) fn revision(&self) -> u64 {
        self.kv.revision()
    }

    /// The provisioned nodes, as `admin/members` lists them.
    pub(crate) fn members(&self) -> &BTreeSet<ClusterNodeId> {
        &self.members
    }

    /// The logical state: graphs, claims, migrations and nodes.
    #[cfg(test)]
    pub(crate) fn logical(&self) -> &Logical {
        &self.logical
    }

    /// Applies the changes of one etcd revision and returns the logical
    /// changes they make, in the order of [`super::plane::changes`].
    ///
    /// # Errors
    ///
    /// An invalid node list (`admin/members` that does not decode); the
    /// mirror is then unusable and the watch must start again.
    pub(crate) fn apply(
        &mut self,
        revision: u64,
        changes: Vec<KeyChange>,
    ) -> ControlPlaneResult<Vec<Change>> {
        let mut affected = Affected::default();
        for change in changes {
            self.apply_one(change, &mut affected)?;
        }
        self.kv.mirror_at(revision, self.members.clone());
        let old = self.restrict(&affected);
        self.derive(&affected);
        let new = self.restrict(&affected);
        Ok(super::plane::changes(&old, &new))
    }

    fn apply_one(&mut self, change: KeyChange, affected: &mut Affected) -> ControlPlaneResult<()> {
        let name = change.name;
        let entry = match change.after {
            None => None,
            Some(stored) => {
                let (value, public_key) = codec::decode(&name, &stored.value);
                if let (Value::Key(_), Some(public_key)) = (&value, public_key)
                    && let Some((node, kid)) = key_record_name(&name)
                {
                    self.ring.add_public(&node, &kid, public_key);
                }
                Some(Entry {
                    value,
                    create_rev: stored.create_rev,
                    mod_rev: stored.mod_rev,
                    lease: (stored.lease != 0).then(|| LeaseId::new(stored.lease)),
                })
            }
        };
        // A record names its graph in its value too (module documentation).
        let record_graph = |entry: &Option<Entry>| match entry {
            Some(Entry {
                value: Value::Record(record),
                ..
            }) => Some(record.graph.clone()),
            _ => None,
        };
        if let Some(graph) = record_graph(&entry) {
            affected.graphs.insert(graph);
        }
        if name == codec::MEMBERS_NAME {
            self.members = match &entry {
                Some(Entry {
                    value: Value::Opaque(bytes),
                    ..
                }) => {
                    let key = codec::etcd_key(&self.prefix, &name);
                    codec::decode_members(&key, bytes)?.into_iter().collect()
                }
                _ => BTreeSet::new(),
            };
            affected.all = true;
        } else if name == LAYOUT_KEY || name.starts_with(KEYS_PREFIX) {
            affected.all = true;
        } else if let Some(graph) = graph_of(&name).and_then(|g| GraphId::new(g).ok()) {
            affected.graphs.insert(graph);
        } else if let Some(node) = registration_of(&name) {
            affected.nodes.insert(node);
        }
        let previous = self.kv.mirror_set(&name, entry);
        if let Some(graph) = record_graph(&previous) {
            affected.graphs.insert(graph);
        }
        Ok(())
    }

    /// The logical state of what `affected` names (everything when
    /// `affected.all`).
    fn restrict(&self, affected: &Affected) -> Logical {
        if affected.all {
            return Logical {
                graphs: self.logical.graphs.clone(),
                claims: self.logical.claims.clone(),
                migrations: self.logical.migrations.clone(),
                nodes: self.logical.nodes.clone(),
                ..Logical::default()
            };
        }
        let pick = |map: &BTreeMap<GraphId, _>| -> BTreeMap<GraphId, _> {
            affected
                .graphs
                .iter()
                .filter_map(|g| map.get(g).map(|value| (g.clone(), Clone::clone(value))))
                .collect()
        };
        Logical {
            graphs: pick(&self.logical.graphs),
            claims: affected
                .graphs
                .iter()
                .filter_map(|g| self.logical.claims.get(g).map(|c| (g.clone(), c.clone())))
                .collect(),
            migrations: affected
                .graphs
                .iter()
                .filter_map(|g| {
                    self.logical
                        .migrations
                        .get(g)
                        .map(|m| (g.clone(), m.clone()))
                })
                .collect(),
            nodes: affected
                .nodes
                .iter()
                .filter_map(|x| self.logical.nodes.get(x).map(|n| (x.clone(), n.clone())))
                .collect(),
            ..Logical::default()
        }
    }

    /// Derives again, from the mirror, the logical state of what
    /// `affected` names, with the model's reader.
    fn derive(&mut self, affected: &Affected) {
        let reader = Reader::untracked(&self.kv, &self.ring);
        let (graphs, nodes): (Vec<GraphId>, Vec<ClusterNodeId>) = if affected.all {
            self.logical.graphs.clear();
            self.logical.claims.clear();
            self.logical.migrations.clear();
            self.logical.nodes.clear();
            (reader.all_graphs(), self.members.iter().cloned().collect())
        } else {
            (
                affected.graphs.iter().cloned().collect(),
                affected.nodes.iter().cloned().collect(),
            )
        };
        for g in graphs {
            set(&mut self.logical.graphs, &g, reader.entry(&g));
            set(&mut self.logical.claims, &g, reader.claim(&g));
            set(
                &mut self.logical.migrations,
                &g,
                reader
                    .migration(&g)
                    .map(|shown| (shown.record, shown.token)),
            );
        }
        for x in nodes {
            set(&mut self.logical.nodes, &x, reader.node(&x));
        }
    }
}

/// Sets or removes `key` in `map`.
fn set<K: Ord + Clone, V>(map: &mut BTreeMap<K, V>, key: &K, value: Option<V>) {
    match value {
        Some(value) => {
            map.insert(key.clone(), value);
        }
        None => {
            map.remove(key);
        }
    }
}

/// An error for a watch event the mirror cannot use.
pub(crate) fn invalid_event(detail: &str) -> ControlPlaneError {
    super::super::gateway_error(&format!("invalid watch event: {detail}"))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::layout2::kv::recording::Event;
    use crate::layout2::ops::Plane;
    use crate::layout2::sim::{self, Class};

    /// Every key of a whole model store.
    fn entries(kv: &ModelKv) -> BTreeMap<String, Entry> {
        kv.range("")
            .map(|(key, entry)| (key.clone(), entry.clone()))
            .collect()
    }

    fn stored(entry: &Entry) -> Stored {
        Stored {
            value: codec::encode(&entry.value, None),
            create_rev: entry.create_rev,
            mod_rev: entry.mod_rev,
            lease: entry.lease.map_or(0, LeaseId::get),
        }
    }

    /// The four kinds the watch reports, from a whole store.
    fn whole(kv: &ModelKv, ring: &Keyring) -> Logical {
        let plane = Plane::for_snapshot(kv.clone(), ring.clone(), None, 0);
        let all = crate::layout2::materialize(&plane);
        Logical {
            graphs: all.graphs,
            claims: all.claims,
            migrations: all.migrations,
            nodes: all.nodes,
            ..Logical::default()
        }
    }

    fn same(a: &Logical, b: &Logical) -> bool {
        a.graphs == b.graphs
            && a.claims == b.claims
            && a.nodes == b.nodes
            && a.migrations.len() == b.migrations.len()
            && a.migrations
                .iter()
                .zip(&b.migrations)
                .all(|((g, (r, t)), (h, (s, u)))| g == h && r == s && t == u)
    }

    /// Replays one recorded model run into a whole store, event by event,
    /// and feeds each event's key changes to a mirror; after each, the
    /// mirror's logical state must equal `materialize` of the store, and
    /// the changes it reports must equal the whole-read diff of W2's
    /// watch. Returns the number of revisions applied.
    fn check(class: Class, seed: u64) -> (usize, usize) {
        let (_, events) = sim::run_recorded(class, seed);
        // The model's symbolic keys are derived from (node, generation):
        // regenerating them gives a keyring that verifies the run's
        // receipts, as the run's own did.
        let mut ring = Keyring::default();
        for event in &events {
            if let Event::AddUser(x) = event {
                for generation in 1..=16 {
                    ring.generate(x, generation);
                }
            }
        }
        let mut kv = ModelKv::default();
        let snap = Snap {
            ring: ring.clone(),
            ..Snap::default()
        };
        let mut mirror = Mirror::new(&snap, "/knotrel/", 128);
        let mut before = entries(&kv);
        let mut users = kv.users().clone();
        let mut previous = whole(&kv, &ring);
        let mut applied = 0;
        let mut by_receipt = 0;
        for event in events {
            match event {
                Event::AddUser(x) => kv.add_user(x),
                Event::WriteRole(..) => continue,
                Event::Grant { ttl_ms, .. } => {
                    kv.grant(ttl_ms, 0);
                }
                Event::Revoke { actor, lease, .. } => {
                    let _ = kv.revoke(&actor, lease);
                }
                Event::EndLease { lease, .. } => {
                    kv.end_lease(lease);
                }
                Event::Seed { key, value } => kv.seed(key, value),
                Event::Apply { txn, .. } => {
                    let _ = kv.apply(&txn);
                }
            }
            let after = entries(&kv);
            let mut changes: Vec<KeyChange> = Vec::new();
            for (key, entry) in &after {
                if before.get(key) != Some(entry) {
                    changes.push(KeyChange {
                        name: key.clone(),
                        after: Some(stored(entry)),
                    });
                }
            }
            for key in before.keys().filter(|key| !after.contains_key(*key)) {
                changes.push(KeyChange {
                    name: key.clone(),
                    after: None,
                });
            }
            if *kv.users() != users {
                // On etcd the node list is the key `admin/members`.
                users = kv.users().clone();
                let list: Vec<ClusterNodeId> = users.iter().cloned().collect();
                changes.push(KeyChange {
                    name: codec::MEMBERS_NAME.to_owned(),
                    after: Some(Stored {
                        value: codec::encode_members(&list),
                        create_rev: 1,
                        mod_rev: kv.revision().max(1),
                        lease: 0,
                    }),
                });
            }
            before = after;
            if changes.is_empty() {
                continue;
            }
            let reported = mirror
                .apply(kv.revision(), changes)
                .expect("the mirror applies the changes");
            let now = whole(&kv, &ring);
            assert!(
                same(mirror.logical(), &now),
                "{class:?} seed {seed}: the mirror differs from a whole read at revision {}",
                kv.revision()
            );
            assert_eq!(
                reported,
                crate::etcd::layout2::plane::changes(&previous, &now),
                "{class:?} seed {seed}: the reported changes differ at revision {}",
                kv.revision()
            );
            let reader = Reader::untracked(&kv, &ring);
            by_receipt += now
                .graphs
                .keys()
                .filter(|g| {
                    matches!(
                        reader.current(g),
                        crate::layout2::reader::Current::Holder {
                            justification: crate::layout2::reader::Justification::Receipt(_),
                            ..
                        }
                    )
                })
                .count();
            previous = now;
            applied += 1;
        }
        (applied, by_receipt)
    }

    #[test]
    fn the_mirror_matches_whole_reads() {
        let classes = [
            Class::Handovers,
            Class::AttackerHistory,
            Class::NodeFaults,
            Class::Adoption,
            Class::Lifecycle,
            Class::KeyLifecycle,
            Class::KeyCompromise,
            Class::LivenessPromotion,
        ];
        let seeds = std::env::var("KNOTREL_TEST_MIRROR_SEEDS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(4u64);
        let (mut revisions, mut by_receipt) = (0, 0);
        for class in classes {
            for seed in 0..seeds {
                let (applied, receipts) = check(class, seed);
                revisions += applied;
                by_receipt += receipts;
            }
        }
        // The runs must exercise handovers: graphs whose current record a
        // signed receipt justifies, which depend on the signing keys.
        assert!(revisions > 100, "the runs applied {revisions} revisions");
        assert!(by_receipt > 0, "no graph was held through a receipt");
    }

    #[test]
    fn registration_keys_name_their_node() {
        assert_eq!(
            registration_of("n/a/node"),
            Some(ClusterNodeId::new("a").unwrap())
        );
        assert_eq!(registration_of("n/a/graphs/node"), None);
        assert_eq!(registration_of("admin/node"), None);
    }
}
