//! Layout 2 of the control plane on the in-memory store: per-node write
//! isolation ([ADR 0037](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0037-per-node-write-isolation.md))
//! with signed handover receipts
//! ([ADR 0045](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0045-signed-handover-receipts.md)).
//!
//! This is the model of the #409 gate (W1), not the etcd implementation
//! (W2 to W4), and not a production layout:
//!
//! - [`kv`] is an etcd-like store with per-prefix write permissions,
//!   leases, revisions and transactions with compares;
//! - [`values`] holds the keys, values and symbolic signatures;
//! - [`reader`] is the reader rule of ADR 0045 decision 2 and the logical
//!   view the shared rules of `rules.rs` read;
//! - [`ops`] builds each transition as one transaction by its designated
//!   writer;
//! - [`materialize`] derives the whole logical control plane, which
//!   `MemoryControlPlane` serves to callers and watchers when it runs on
//!   layout 2.
//!
//! The gate simulator, with the compromised node, the faults and the
//! property checks, is in `sim.rs` (tests only). The evidence is in
//! `docs/design/layout2-model-gate.md`.

pub(crate) mod kv;
pub(crate) mod ops;
pub(crate) mod reader;
pub(crate) mod values;

#[cfg(test)]
pub(crate) mod sim;

use std::collections::{BTreeMap, HashMap};

use crate::ids::{ClusterNodeId, GraphId, TenantId};
use crate::model::{
    CatalogEntry, Claim, Drain, MigrationRecord, MoveRequest, NodeRegistration, Reservation,
    Versioned,
};
use crate::rules::TenantState;
use crate::token::TransferToken;

use ops::Plane;
use reader::Reader;
use values::Value;

/// The logical control plane derived from layout 2.
#[derive(Debug, Default)]
pub(crate) struct Logical {
    pub(crate) graphs: BTreeMap<GraphId, Versioned<CatalogEntry>>,
    pub(crate) claims: BTreeMap<GraphId, Versioned<Claim>>,
    pub(crate) migrations: BTreeMap<GraphId, (Versioned<MigrationRecord>, TransferToken)>,
    pub(crate) nodes: BTreeMap<ClusterNodeId, Versioned<NodeRegistration>>,
    pub(crate) drains: BTreeMap<ClusterNodeId, Versioned<Drain>>,
    pub(crate) moves: BTreeMap<GraphId, Versioned<MoveRequest>>,
    pub(crate) tenants: HashMap<TenantId, TenantState>,
    pub(crate) reservations: BTreeMap<ClusterNodeId, Vec<Reservation>>,
}

/// The tenant a tenant key names.
fn tenant_of_key(key: &str) -> Option<TenantId> {
    let name = key.rsplit_once("/tenants/")?.1;
    if name == "default" {
        Some(TenantId::local_default())
    } else {
        TenantId::named(name.strip_prefix("t:")?).ok()
    }
}

/// Derives the logical control plane from `plane`, as a reader that reads
/// everything at the current revision sees it. `O(G·N)` reads for G graphs
/// and N node namespaces, plus the tenant and reservation scans.
pub(crate) fn materialize(plane: &Plane) -> Logical {
    let reader = Reader::untracked(&plane.kv, &plane.ring);
    let mut logical = Logical::default();
    for g in reader.all_graphs() {
        if let Some(entry) = reader.entry(&g) {
            logical.graphs.insert(g.clone(), entry);
        }
        if let Some(claim) = reader.claim(&g) {
            logical.claims.insert(g.clone(), claim);
        }
        if let Some(shown) = reader.migration(&g) {
            logical
                .migrations
                .insert(g.clone(), (shown.record, shown.token));
        }
        if let Some(shown) = reader.move_request(&g) {
            logical.moves.insert(g.clone(), shown.request);
        }
    }
    let mut tenants = std::collections::BTreeSet::new();
    for x in plane.kv.users() {
        if let Some(registration) = reader.node(x) {
            logical.nodes.insert(x.clone(), registration);
        }
        if let Some(drain) = reader.drain(x) {
            logical.drains.insert(x.clone(), drain);
        }
        let held = reader.reservations(x);
        if !held.is_empty() {
            logical.reservations.insert(x.clone(), held);
        }
        tenants.extend(
            plane
                .kv
                .range(&format!("n/{x}/tenants/"))
                .filter(|(_, entry)| matches!(entry.value, Value::Tenant(_)))
                .filter_map(|(key, _)| tenant_of_key(key)),
        );
    }
    logical.tenants = tenants
        .into_iter()
        .filter_map(|t| reader.tenant(&t).map(|state| (t, state)))
        .collect();
    logical
}
