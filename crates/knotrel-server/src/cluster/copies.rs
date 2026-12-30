//! The copies a node keeps without serving them, and the operator's
//! adoption of a lost owner's graphs (cluster mode, experimental, new in
//! 1.5; [ADR 0031]).
//!
//! A node keeps a graph's files without serving them in two cases:
//!
//! - **quarantined**: the cluster catalog gave the graph to another node,
//!   names an epoch this copy does not know, or no longer has the graph
//!   ([ADR 0026] decision 5). The copy is never loaded or adopted again;
//! - **foreign**: the copy was recorded by another node, because this node
//!   was started on that node's data directory. Only the operator may adopt
//!   it ([ADR 0031] decision 2).
//!
//! Unlike the other administration routes, these answer for the node that
//! receives them: its data directory holds the copies. `GET
//! /v1/cluster/copies` lists them, and `DELETE /v1/cluster/copies/{graph_id}`
//! removes one's files. `POST /v1/cluster/copies/{graph_id}/release` makes a
//! new graph from a quarantined one ([`release`], new in 1.9). `POST /v1/cluster/graphs/{graph_id}/adopt`, sent to
//! the node holding a foreign copy, makes it the graph's owner, once the
//! copy passes the checks of [ADR 0031] decision 2: recorded by the
//! catalog's owner, that owner not registered, and recorded at the catalog
//! epoch or the next one.
//!
//! [ADR 0026]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md
//! [ADR 0031]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0031-owner-loss-and-catalog-cleanup.md

pub(super) mod release;

use std::sync::Arc;

use axum::Extension;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use knotrel_cluster::{
    CatalogEntry, ClaimRequest, ClusterNodeId, Conflict, ControlPlaneError, Epoch,
    GraphState as CatalogState, Versioned,
};
use knotrel_storage::catalog::{CatalogGraph, GraphLifecycle, OwnershipStamp};
use serde::Serialize;

use super::ClusterNode;
use crate::api::{ErrorCode, error_response};
use crate::graphs::Graphs;
use crate::replication::aside::{self, Aside};
use crate::service::Service;

/// Why a node keeps a copy without serving it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CopyState {
    /// The catalog gave the graph elsewhere, or no longer has it.
    Quarantined,
    /// Recorded by another node: only the operator may adopt it.
    Foreign,
}

/// A copy this node keeps without serving it.
#[derive(Clone, Debug)]
pub(crate) struct KeptCopy {
    pub(crate) graph: CatalogGraph,
    pub(crate) state: CopyState,
}

impl ClusterNode {
    /// The copies this node keeps without serving them, in graph identifier
    /// order. Reads the local catalog: `O(graphs on this node)`.
    pub(crate) fn copies(&self) -> Vec<KeptCopy> {
        let catalog = self.inner.persistence.catalog().snapshot();
        catalog
            .graphs()
            .filter_map(|graph| {
                let state = self.copy_state(graph)?;
                Some(KeptCopy {
                    graph: graph.clone(),
                    state,
                })
            })
            .collect()
    }

    /// The state of the local copy `graph` if this node keeps it without
    /// serving it.
    pub(super) fn copy_state(&self, graph: &CatalogGraph) -> Option<CopyState> {
        let foreign = graph.lifecycle == GraphLifecycle::Active
            && graph
                .ownership
                .as_ref()
                .is_some_and(|stamp| stamp.node != self.inner.node.as_str());
        let quarantined = graph.lifecycle == GraphLifecycle::Quarantined;
        (quarantined.then_some(CopyState::Quarantined)).or(foreign.then_some(CopyState::Foreign))
    }

    /// The local catalog's graph `id`, in any state.
    pub(crate) fn local_graph(&self, id: &str) -> Option<CatalogGraph> {
        let catalog = self.inner.persistence.catalog().snapshot();
        catalog.graphs().find(|graph| graph.graph_id == id).cloned()
    }

    /// Adopts `graph` of `tenant`, whose owner `previous` is lost and whose
    /// catalog entry is `entry`: records the next epoch here, then claims it
    /// in the same transaction that makes this node the owner ([ADR 0031]
    /// decision 2), and activates a creation `previous` never confirmed.
    /// The checks on the adopted copy are the caller's.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Unavailable`] without a valid lease or if the
    /// epoch could not be recorded; otherwise the control plane's error.
    ///
    /// [ADR 0031]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0031-owner-loss-and-catalog-cleanup.md
    pub(crate) async fn adopt_lost(
        &self,
        tenant: &knotrel_runtime::TenantId,
        previous: ClusterNodeId,
        entry: &Versioned<CatalogEntry>,
    ) -> Result<Epoch, ControlPlaneError> {
        let graph = &entry.value.graph;
        let lease = self.valid_lease()?;
        let expected = entry.value.epoch;
        let next = expected
            .next()
            .ok_or(ControlPlaneError::Conflict(Conflict::EpochExhausted))?;
        let key: Arc<str> = graph.as_str().into();
        // A graph with replicas answers nothing until this node leads it.
        let replicated = entry.value.replica_set.is_some();
        if replicated {
            let handle = knotrel_runtime::GraphId::parse(graph.as_str())
                .ok()
                .and_then(|id| self.inner.runtime.get(tenant, &id).ok());
            let handle = handle.ok_or_else(|| {
                ControlPlaneError::Unavailable("the replicated graph is not on this node".into())
            })?;
            self.leading().withhold(graph, &handle);
        }
        self.record(tenant, &key, next).await?;
        let request = ClaimRequest {
            graph: graph.clone(),
            node: self.inner.node.clone(),
            lease,
            expected_epoch: expected,
        };
        let event = super::audit::Event::new(super::audit::Kind::Adoption, self)
            .graph(graph)
            .epoch(next);
        let claimed = match self.inner.link.plane.adopt(request, previous).await {
            Ok(claimed) => claimed,
            Err(error) => {
                event.failed(&error);
                return Err(error);
            }
        };
        event
            .revision(claimed.revision)
            .applied("adopted a copy of a lost owner's graph");
        let epoch = claimed.value.epoch;
        self.hold(key, lease, epoch);
        if replicated {
            self.leading().claimed_knowing(graph, epoch, None);
        }
        if entry.value.state == CatalogState::Loading
            && let Err(error) = self.activate(graph.clone(), epoch).await
        {
            tracing::warn!(%graph, %error, "the adopted graph's catalog entry was not activated");
        }
        Ok(epoch)
    }

    /// Removes the files of the local copy `id`, which is not loaded:
    /// marks it deleting in the local catalog, then deletes it. Blocking.
    pub(crate) fn purge_unloaded(
        &self,
        id: &knotrel_runtime::GraphId,
    ) -> Result<(), knotrel_runtime::CatalogWriteError> {
        let catalog = self.inner.persistence.catalog();
        let mut transaction = catalog.transaction();
        transaction.publish_deleting(id)?;
        transaction.finish_deletion(id)
    }
}

/// The wire form of a copy.
#[derive(Debug, Serialize)]
struct CopyView {
    id: String,
    /// The tenant's name; `None` for the local default tenant.
    tenant: Option<String>,
    state: CopyState,
    /// The node that recorded the copy's newest claim, if any.
    recorded_by: Option<String>,
    /// That claim's epoch, as a decimal string.
    epoch: Option<String>,
}

impl From<&KeptCopy> for CopyView {
    fn from(copy: &KeptCopy) -> Self {
        let stamp = copy.graph.ownership.as_ref();
        Self {
            id: copy.graph.graph_id.clone(),
            tenant: copy.graph.tenant_id.clone(),
            state: copy.state,
            recorded_by: stamp.map(|stamp| stamp.node.clone()),
            epoch: stamp.map(|stamp| stamp.epoch.to_string()),
        }
    }
}

/// `GET /v1/cluster/copies`.
#[derive(Debug, Serialize)]
struct CopyList {
    /// The node that answered: the copies are its own.
    node: String,
    copies: Vec<CopyView>,
    /// What the node keeps of replicas that it no longer uses.
    set_aside: Vec<Aside>,
}

/// `GET /v1/cluster/copies`: the copies this node keeps without serving
/// them.
pub(super) async fn list(Extension(cluster): Extension<ClusterNode>) -> Response {
    let root = cluster.data_dir().catalog().layout().root().to_owned();
    let orphans = cluster.leading().orphans.lock().clone();
    let set_aside = tokio::task::spawn_blocking(move || aside::list(&root, &orphans));
    super::admin::fresh(CopyList {
        set_aside: set_aside.await.unwrap_or_default(),
        node: cluster.node_id().as_str().to_owned(),
        copies: cluster.copies().iter().map(CopyView::from).collect(),
    })
}

/// 404 `graph_not_found` for a copy this node does not keep.
fn no_copy() -> Response {
    error_response(
        StatusCode::NOT_FOUND,
        ErrorCode::GraphNotFound,
        "this node keeps no quarantined or foreign copy of the graph".into(),
    )
}

/// The runtime tenant of the local graph `graph`.
fn tenant_of(graph: &CatalogGraph) -> knotrel_runtime::TenantId {
    let tenant = graph.tenant_id.as_deref();
    let tenant = tenant.map_or(
        Ok(knotrel_runtime::TenantId::local_default()),
        knotrel_runtime::TenantId::new,
    );
    tenant.expect("catalogued tenant names are valid")
}

/// `DELETE /v1/cluster/copies/{graph_id}`: removes the files of a
/// quarantined or foreign copy on this node. This cannot be undone.
pub(super) async fn purge(
    State(service): State<Service>,
    Extension(cluster): Extension<ClusterNode>,
    Extension(graphs): Extension<Arc<Graphs>>,
    Path(id): Path<String>,
) -> Response {
    let Some(id) = crate::graphs::graph_id(&id) else {
        return no_copy();
    };
    let Some(local) = cluster.local_graph(id.as_str()) else {
        return no_copy();
    };
    if cluster.copy_state(&local).is_none() {
        return no_copy();
    }
    let tenant = tenant_of(&local);
    tracing::warn!(
        graph_id = id.as_str(),
        "an operator removes a copy kept without serving it"
    );
    // A copy quarantined since this node started is still registered.
    if let Ok(handle) = service.runtime().get(&tenant, &id) {
        return crate::graphs::delete_copy(&service, &graphs, tenant, handle).await;
    }
    let purged = crate::graphs::joined(
        tokio::task::spawn_blocking(move || cluster.purge_unloaded(&id)).await,
    );
    match purged {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => {
            tracing::error!(%error, "a copy's files could not be removed");
            crate::graphs::unavailable(
                "the copy is deleted, but its files could not be removed; the node removes them \
                 when it starts again",
            )
        }
    }
}

/// 409 `adoption_refused`, saying why.
fn refused(message: &str) -> Response {
    error_response(
        StatusCode::CONFLICT,
        ErrorCode::AdoptionRefused,
        message.to_owned(),
    )
}

/// Whether the local `stamp` may be adopted against the catalog entry
/// `entry`: recorded by the catalog's owner at the catalog epoch or the
/// next one, or recorded by this node for the next epoch (an adoption
/// whose outcome was not learned, tried again). `Err` says why not.
fn check(
    this: &ClusterNodeId,
    stamp: &OwnershipStamp,
    entry: &CatalogEntry,
) -> Result<(), &'static str> {
    if entry.state == CatalogState::Deleting {
        return Err("the graph is being deleted");
    }
    if entry.owner == *this {
        return Err("this node owns the graph already");
    }
    let current = entry.epoch.get();
    let retried = stamp.node == this.as_str() && current.checked_add(1) == Some(stamp.epoch);
    if stamp.node != entry.owner.as_str() && !retried {
        return Err("the copy was not recorded by the graph's owner");
    }
    if stamp.epoch != current && current.checked_add(1) != Some(stamp.epoch) {
        return Err("the copy is older than the graph's newest claim");
    }
    Ok(())
}

/// The wire form of an adopted graph.
#[derive(Debug, Serialize)]
struct Adopted {
    id: String,
    owner: String,
    /// The claimed epoch, as a decimal string.
    epoch: String,
}

/// `POST /v1/cluster/graphs/{graph_id}/adopt`, sent to the node holding a
/// foreign copy of the graph: makes this node the owner of a graph whose
/// owner is lost, from that owner's copy.
pub(super) async fn adopt(
    Extension(cluster): Extension<ClusterNode>,
    Path(id): Path<String>,
) -> Response {
    let Some(id) = crate::graphs::graph_id(&id) else {
        return crate::graphs::not_found();
    };
    // Quarantined copies are never adopted.
    let local = cluster.local_graph(id.as_str());
    let active = local.filter(|graph| graph.lifecycle == GraphLifecycle::Active);
    let Some((local, stamp)) = active.and_then(|graph| Some((graph.clone(), graph.ownership?)))
    else {
        return refused(
            "this node keeps no adoptable copy of the graph; send this to the node started on the \
             lost owner's data directory",
        );
    };
    let tenant = tenant_of(&local);
    let graph = super::cluster_graph(&id);
    let plane = cluster.plane();
    let read = async {
        let Some(entry) = plane.graph(graph.clone()).await? else {
            return Ok(None);
        };
        let registered = plane.node(entry.value.owner.clone()).await?.is_some();
        Ok::<_, ControlPlaneError>(Some((entry, registered)))
    };
    let (entry, registered) = match read.await {
        Ok(Some(read)) => read,
        Ok(None) => return crate::graphs::not_found(),
        Err(error) => return super::admin::unavailable(&error),
    };
    if let Err(reason) = check(cluster.node_id(), &stamp, &entry.value) {
        return refused(reason);
    }
    if registered {
        return refused("the owner is registered; only a lost owner's graph is adopted");
    }
    let previous = entry.value.owner.clone();
    match cluster.adopt_lost(&tenant, previous, &entry).await {
        Ok(epoch) => {
            tracing::warn!(
                graph_id = id.as_str(),
                epoch = epoch.get(),
                "an operator adopted a lost owner's graph"
            );
            super::admin::fresh(Adopted {
                id: id.as_str().to_owned(),
                owner: cluster.node_id().as_str().to_owned(),
                epoch: epoch.get().to_string(),
            })
        }
        Err(error) => adoption_failure(&cluster, &error),
    }
}

/// The answer to a failed adoption.
fn adoption_failure(cluster: &ClusterNode, error: &ControlPlaneError) -> Response {
    let refusal = match error {
        // On layout 2 only the operator tool writes the adoption record
        // (ADR 0047 decision 2); the adopter's transaction compares it and
        // writes nothing when the record does not name this node.
        ControlPlaneError::Conflict(Conflict::NotOwner { .. }) if cluster.layout2() => {
            return error_response(
                StatusCode::CONFLICT,
                ErrorCode::AdoptionNotAssigned,
                format!(
                    "the operator has not assigned this adoption to node {}: assign it with the \
                     operator tool (control-plane layout 2, ADR 0047), then send this again; \
                     nothing was changed",
                    cluster.node_id()
                ),
            );
        }
        ControlPlaneError::Conflict(conflict) => match conflict {
            Conflict::GraphNotFound => return crate::graphs::not_found(),
            Conflict::ClaimHeld { .. } => "a node holds a claim on the graph",
            Conflict::MigrationInCutover => "a move of the graph is in cutover",
            _ => "the cluster changed meanwhile; read it again and retry",
        },
        error if !error.may_have_applied() => return super::admin::unavailable(error),
        error => {
            tracing::warn!(%error, "an adoption's outcome is unknown");
            return crate::graphs::unavailable(
                "the outcome is unknown; read the graph to learn whether this node owns it, or retry",
            );
        }
    };
    refused(refusal)
}

#[cfg(test)]
#[path = "copies_tests.rs"]
mod tests;
