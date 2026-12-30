//! [`ControlPlane`] on layout 2 in etcd: the transitions of the in-memory
//! control plane on layout 2 (`MemoryControlPlane::transact_per_node`),
//! each by its designated writer, here this node.
//!
//! Point reads go through the fixpoint (only what the reader rule looks
//! at); listings and node lists read the whole layout at one revision and
//! derive the logical state with the model's `materialize`. A watch reads
//! the whole layout once, at its start revision, and then keeps an
//! in-memory mirror up to date from one etcd watch, deriving each revision's
//! changes incrementally ([`super::mirror`]).

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use http_body_util::BodyExt;
use hyper::body::Incoming;
use serde_json::Value as Json;

use crate::auth::AuthProbe;
use crate::error::{Conflict, ControlPlaneError};
use crate::ids::{
    ClusterNodeId, Epoch, EtcdClusterId, GraphId, LeaseId, LeaseTtl, Revision, TenantId,
};
use crate::layout2::Logical;
use crate::layout2::ops::Scope;
use crate::layout2::reader::LogicalView;
use crate::layout2::values::node_key;
use crate::memory::diff;
use crate::model::{
    CatalogEntry, Change, Claim, ClaimRequest, CreateOutcome, CutoverPosition, Drain, GraphPage,
    LeaseGrant, MigrationRecord, MoveRequest, NewGraph, NewMigration, NewMoveRequest,
    NodeRegistration, PromotionRequest, ReplicaSetChange, Reservation, TransferRequest, Versioned,
    WatchEvent, WatchScope,
};
use crate::plane::{BoxFuture, ControlPlane, ControlPlaneResult, CreatedRegistration, Watcher};
use crate::rules;

use super::super::transport::{Failure, status_failure};
use super::super::watch::{self, EtcdWatcher, WatchRange};
use super::super::{gateway_error, int, kv, uint};
use super::codec;
use super::mirror::{KeyChange, Mirror, Stored, invalid_event};
use super::{EtcdLayout2, Store, Who};

impl EtcdLayout2 {
    /// A point read of the logical state: `look` gets the logical view of
    /// `graphs` (widened to whatever it asks about).
    pub(crate) async fn view<R>(
        &self,
        graphs: Vec<GraphId>,
        look: impl Fn(&LogicalView<'_, '_>) -> R,
    ) -> ControlPlaneResult<R> {
        let scope = Scope {
            graphs,
            ..Scope::default()
        };
        self.store
            .read(scope, |reader, scope| {
                let view = LogicalView::new(reader, &scope.graphs, &scope.tenants, &scope.nodes);
                let result = look(&view);
                (result, view.out_of_scope())
            })
            .await
    }

    /// The claim this node holds on `graph` after a claim transition: on
    /// layout 2 its epoch may exceed the rule's (ADR 0045 decision 5).
    async fn claimed(
        &self,
        graph: GraphId,
        node: &ClusterNodeId,
    ) -> ControlPlaneResult<Versioned<Claim>> {
        let me = node.clone();
        let claim = self
            .view(vec![graph.clone()], move |view| {
                rules::View::claim(view, &graph).cloned()
            })
            .await?;
        claim
            .filter(|claim| claim.value.owner == me)
            .ok_or(ControlPlaneError::Conflict(Conflict::ClaimNotHeld))
    }

    fn page(
        logical: &Logical,
        tenant: Option<&TenantId>,
        after: Option<&GraphId>,
        limit: usize,
    ) -> GraphPage {
        let limit = limit.clamp(1, 1000);
        let mut entries: Vec<Versioned<CatalogEntry>> = logical
            .graphs
            .iter()
            .filter(|(graph, _)| after.is_none_or(|after| *graph > after))
            .filter(|(_, entry)| tenant.is_none_or(|tenant| entry.value.tenant == *tenant))
            .take(limit + 1)
            .map(|(_, entry)| entry.clone())
            .collect();
        let next_after = if entries.len() > limit {
            entries.truncate(limit);
            entries.last().map(|entry| entry.value.graph.clone())
        } else {
            None
        };
        GraphPage {
            entries,
            next_after,
        }
    }

    /// Refuses a transition requested for another node: on etcd this
    /// client writes only as its own node.
    fn as_me(&self, node: &ClusterNodeId) -> ControlPlaneResult<()> {
        if *node == self.node {
            Ok(())
        } else {
            Err(ControlPlaneError::Invalid(format!(
                "layout 2: node {} cannot write as node {node}",
                self.node
            )))
        }
    }
}

impl ControlPlane for EtcdLayout2 {
    fn current_revision(&self) -> BoxFuture<'_, ControlPlaneResult<Revision>> {
        self.store.etcd.current_revision()
    }

    fn cluster_id(&self) -> BoxFuture<'_, ControlPlaneResult<EtcdClusterId>> {
        self.store.etcd.cluster_id()
    }

    fn probe_auth(&self) -> BoxFuture<'_, ControlPlaneResult<AuthProbe>> {
        self.store.etcd.probe_auth()
    }

    fn grant_lease(&self, ttl: LeaseTtl) -> BoxFuture<'_, ControlPlaneResult<LeaseGrant>> {
        Box::pin(async move {
            if self.excluded() {
                return Err(ControlPlaneError::Unavailable(super::EXCLUDED.to_owned()));
            }
            self.store.etcd.grant_lease(ttl).await
        })
    }

    fn keep_alive(&self, lease: LeaseId) -> BoxFuture<'_, ControlPlaneResult<LeaseTtl>> {
        Box::pin(async move {
            // An excluded node renews nothing (gate section 9.1, step b).
            if self.excluded() {
                return Err(ControlPlaneError::Unavailable(super::EXCLUDED.to_owned()));
            }
            self.store.etcd.keep_alive(lease).await
        })
    }

    fn revoke_lease(&self, lease: LeaseId) -> BoxFuture<'_, ControlPlaneResult<()>> {
        self.store.etcd.revoke_lease(lease)
    }

    fn register_node(
        &self,
        registration: NodeRegistration,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<NodeRegistration>>> {
        Box::pin(async move {
            self.as_me(&registration.node)?;
            self.transact(Who::Node, &[], &[], |view| {
                rules::register_node(view, registration.clone())
            })
            .await
        })
    }

    fn node(
        &self,
        node: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<NodeRegistration>>>> {
        Box::pin(async move {
            self.view(Vec::new(), move |view| {
                rules::View::node(view, &node).cloned()
            })
            .await
        })
    }

    fn nodes(&self) -> BoxFuture<'_, ControlPlaneResult<Vec<Versioned<NodeRegistration>>>> {
        Box::pin(async move {
            let (_, logical) = self.store.logical().await?;
            Ok(logical.nodes.into_values().collect())
        })
    }

    fn nodes_with_creation(&self) -> BoxFuture<'_, ControlPlaneResult<Vec<CreatedRegistration>>> {
        Box::pin(async move {
            let (_, nodes) = self
                .store
                .whole(|plane| {
                    let logical = crate::layout2::materialize(plane);
                    logical
                        .nodes
                        .into_values()
                        .map(|registration| {
                            let created = plane
                                .kv
                                .get(&node_key(&registration.value.node))
                                .map(|entry| Revision::new(entry.create_rev));
                            (registration, created)
                        })
                        .collect::<Vec<_>>()
                })
                .await?;
            Ok(nodes)
        })
    }

    fn create_graph(&self, request: NewGraph) -> BoxFuture<'_, ControlPlaneResult<CreateOutcome>> {
        Box::pin(async move {
            self.as_me(&request.owner)?;
            let graphs = [request.graph.clone()];
            let tenants = [request.tenant.clone()];
            self.transact(Who::Node, &graphs, &tenants, |view| {
                rules::create_graph(view, request.clone())
            })
            .await
        })
    }

    fn activate_graph(
        &self,
        graph: GraphId,
        owner: ClusterNodeId,
        epoch: Epoch,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>> {
        Box::pin(async move {
            self.as_me(&owner)?;
            let graphs = [graph.clone()];
            self.transact(Who::Node, &graphs, &[], |view| {
                rules::activate_graph(view, &graph, &owner, epoch)
            })
            .await
        })
    }

    fn update_record(
        &self,
        graph: GraphId,
        expected: Revision,
        record: String,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>> {
        Box::pin(async move {
            let graphs = [graph.clone()];
            self.transact(Who::Holder(graph.clone()), &graphs, &[], |view| {
                rules::update_record(view, &graph, expected, record.clone())
            })
            .await
        })
    }

    fn mark_deleting(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>> {
        Box::pin(async move {
            let graphs = [graph.clone()];
            self.transact(Who::Holder(graph.clone()), &graphs, &[], |view| {
                rules::mark_deleting(view, &graph, expected)
            })
            .await
        })
    }

    fn remove_graph(
        &self,
        graph: GraphId,
        expected: Revision,
        by: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        Box::pin(async move {
            let graphs = [graph.clone()];
            self.transact(Who::Holder(graph.clone()), &graphs, &[], |view| {
                rules::remove_graph(view, &graph, expected, &by)
            })
            .await
        })
    }

    fn graph(
        &self,
        graph: GraphId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<CatalogEntry>>>> {
        Box::pin(async move {
            self.view(vec![graph.clone()], move |view| {
                rules::View::entry(view, &graph).cloned()
            })
            .await
        })
    }

    fn list_graphs(
        &self,
        tenant: TenantId,
        after: Option<GraphId>,
        limit: usize,
    ) -> BoxFuture<'_, ControlPlaneResult<GraphPage>> {
        Box::pin(async move {
            let (_, logical) = self.store.logical().await?;
            Ok(Self::page(&logical, Some(&tenant), after.as_ref(), limit))
        })
    }

    fn all_graphs(
        &self,
        after: Option<GraphId>,
        limit: usize,
    ) -> BoxFuture<'_, ControlPlaneResult<GraphPage>> {
        Box::pin(async move {
            let (_, logical) = self.store.logical().await?;
            Ok(Self::page(&logical, None, after.as_ref(), limit))
        })
    }

    fn reservations(
        &self,
        node: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Vec<Reservation>>> {
        Box::pin(async move {
            self.view(Vec::new(), move |view| {
                rules::View::reservations(view, &node).to_vec()
            })
            .await
        })
    }

    fn mark_drain(&self, drain: Drain) -> BoxFuture<'_, ControlPlaneResult<Versioned<Drain>>> {
        Box::pin(async move {
            self.as_me(&drain.node)?;
            self.transact(Who::Node, &[], &[], |view| {
                rules::mark_drain(view, drain.clone())
            })
            .await
        })
    }

    fn drain(
        &self,
        node: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<Drain>>>> {
        Box::pin(async move {
            self.view(Vec::new(), move |view| {
                rules::View::drain(view, &node).cloned()
            })
            .await
        })
    }

    fn drains(&self) -> BoxFuture<'_, ControlPlaneResult<Vec<Versioned<Drain>>>> {
        Box::pin(async move {
            let (_, logical) = self.store.logical().await?;
            Ok(logical.drains.into_values().collect())
        })
    }

    fn clear_drain(&self, node: ClusterNodeId) -> BoxFuture<'_, ControlPlaneResult<()>> {
        Box::pin(async move {
            self.as_me(&node)?;
            self.transact(Who::Node, &[], &[], |view| rules::clear_drain(view, &node))
                .await
        })
    }

    fn request_move(
        &self,
        request: NewMoveRequest,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MoveRequest>>> {
        Box::pin(async move {
            let graphs = [request.graph.clone()];
            self.transact(Who::Holder(request.graph.clone()), &graphs, &[], |view| {
                rules::request_move(view, request.clone())
            })
            .await
        })
    }

    fn move_request(
        &self,
        graph: GraphId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<MoveRequest>>>> {
        Box::pin(async move {
            self.view(vec![graph.clone()], move |view| {
                rules::View::move_request(view, &graph).cloned()
            })
            .await
        })
    }

    fn move_requests(
        &self,
        destination: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Vec<Versioned<MoveRequest>>>> {
        Box::pin(async move {
            let (_, logical) = self.store.logical().await?;
            Ok(logical
                .moves
                .into_values()
                .filter(|request| request.value.destination == destination)
                .collect())
        })
    }

    fn fail_move(
        &self,
        graph: GraphId,
        expected: Revision,
        reason: String,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MoveRequest>>> {
        Box::pin(async move {
            let graphs = [graph.clone()];
            self.transact(Who::MoveDestination(graph.clone()), &graphs, &[], |view| {
                rules::fail_move(view, &graph, expected, reason.clone())
            })
            .await
        })
    }

    fn remove_move(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        Box::pin(async move {
            let graphs = [graph.clone()];
            self.transact(Who::MoveDestination(graph.clone()), &graphs, &[], |view| {
                rules::remove_move(view, &graph, expected)
            })
            .await
        })
    }

    fn claim(&self, request: ClaimRequest) -> BoxFuture<'_, ControlPlaneResult<Versioned<Claim>>> {
        Box::pin(async move {
            self.as_me(&request.node)?;
            let graphs = [request.graph.clone()];
            self.transact(Who::Node, &graphs, &[], |view| {
                rules::claim(view, request.clone(), None)
            })
            .await?;
            self.claimed(request.graph, &request.node).await
        })
    }

    fn adopt(
        &self,
        request: ClaimRequest,
        previous_owner: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<Claim>>> {
        Box::pin(async move {
            self.as_me(&request.node)?;
            let graphs = [request.graph.clone()];
            self.transact(Who::Adopter, &graphs, &[], |view| {
                rules::claim(view, request.clone(), Some(&previous_owner))
            })
            .await?;
            self.claimed(request.graph, &request.node).await
        })
    }

    fn set_replicas(
        &self,
        change: ReplicaSetChange,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>> {
        Box::pin(async move {
            self.as_me(&change.leader)?;
            let graphs = [change.graph.clone()];
            self.transact(Who::Node, &graphs, &[], |view| {
                rules::set_replicas(view, change.clone())
            })
            .await
        })
    }

    fn promote(
        &self,
        request: PromotionRequest,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<Claim>>> {
        Box::pin(async move {
            self.as_me(&request.claim.node)?;
            let graphs = [request.claim.graph.clone()];
            let who = Who::Promoted {
                accept_data_loss: request.accept_data_loss,
            };
            self.transact(who, &graphs, &[], |view| {
                rules::promote(view, request.clone())
            })
            .await?;
            self.claimed(request.claim.graph.clone(), &request.claim.node)
                .await
        })
    }

    fn release(
        &self,
        graph: GraphId,
        owner: ClusterNodeId,
        epoch: Epoch,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        Box::pin(async move {
            self.as_me(&owner)?;
            let graphs = [graph.clone()];
            self.transact(Who::Node, &graphs, &[], |view| {
                rules::release(view, &graph, &owner, epoch)
            })
            .await
        })
    }

    fn claim_of(
        &self,
        graph: GraphId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<Claim>>>> {
        Box::pin(async move {
            self.view(vec![graph.clone()], move |view| {
                rules::View::claim(view, &graph).cloned()
            })
            .await
        })
    }

    fn begin_migration(
        &self,
        request: NewMigration,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        Box::pin(async move {
            self.as_me(&request.source)?;
            let graphs = [request.graph.clone()];
            self.transact(Who::Node, &graphs, &[], |view| {
                rules::begin_migration(view, request.clone())
            })
            .await
        })
    }

    fn enter_cutover(
        &self,
        graph: GraphId,
        expected: Revision,
        position: CutoverPosition,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        Box::pin(async move {
            let graphs = [graph.clone()];
            self.transact(Who::MigrationSource(graph.clone()), &graphs, &[], |view| {
                rules::enter_cutover(view, &graph, expected, position)
            })
            .await
        })
    }

    fn commit_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        Box::pin(async move {
            let graphs = [graph.clone()];
            self.transact(Who::MigrationSource(graph.clone()), &graphs, &[], |view| {
                rules::commit_migration(view, &graph, expected)
            })
            .await
        })
    }

    fn abort_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        Box::pin(async move {
            let graphs = [graph.clone()];
            self.transact(Who::MigrationSource(graph.clone()), &graphs, &[], |view| {
                rules::abort_migration(view, &graph, expected)
            })
            .await
        })
    }

    fn clear_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        Box::pin(async move {
            let graphs = [graph.clone()];
            self.transact(Who::MigrationSource(graph.clone()), &graphs, &[], |view| {
                rules::clear_migration(view, &graph, expected)
            })
            .await
        })
    }

    fn migration(
        &self,
        graph: GraphId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<MigrationRecord>>>> {
        Box::pin(async move {
            self.view(vec![graph.clone()], move |view| {
                rules::View::migration(view, &graph).cloned()
            })
            .await
        })
    }

    fn verify_transfer(
        &self,
        request: TransferRequest,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        Box::pin(async move {
            let graphs = vec![request.graph.clone()];
            self.view(graphs, move |view| rules::verify_transfer(view, &request))
                .await?
        })
    }

    fn sign_transfer_step(
        &self,
        statement: crate::TransferStepStatement,
    ) -> BoxFuture<'_, ControlPlaneResult<crate::TransferStepSignature>> {
        Box::pin(async move {
            if statement.destination != self.node {
                return Err(ControlPlaneError::Invalid(format!(
                    "layout 2: node {} cannot sign a step as node {}",
                    self.node, statement.destination
                )));
            }
            let Some(signer) = self.signer.as_ref() else {
                return Err(ControlPlaneError::Invalid(
                    "layout 2: this node has no signing key".to_owned(),
                ));
            };
            let snap = self.store.base().await?;
            if snap.layout_id == 0 {
                return Err(ControlPlaneError::Unavailable(
                    "layout 2: the layout record cannot be read".to_owned(),
                ));
            }
            let bytes = statement.canonical(snap.layout_id, &signer.kid.0);
            let signature = signer.sign_bytes(&bytes).ok_or_else(|| {
                ControlPlaneError::Invalid("layout 2: the signing key is not Ed25519".to_owned())
            })?;
            Ok(crate::TransferStepSignature {
                kid: signer.kid.0.clone(),
                signature,
            })
        })
    }

    fn verify_transfer_step(
        &self,
        statement: crate::TransferStepStatement,
        signature: crate::TransferStepSignature,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        use crate::layout2::values::{KeyState, Kid, Value, kid_of, signing_key_key};
        Box::pin(async move {
            if statement.source != self.node {
                return Err(ControlPlaneError::Invalid(format!(
                    "layout 2: node {} cannot check a step written by node {}",
                    self.node, statement.source
                )));
            }
            // Read now, never from a cache: a key revoked or retired a
            // moment ago is refused at once. A store that cannot be read is
            // an error, and the step is refused.
            let snap = self.store.base().await?;
            if snap.layout_id == 0 {
                return Err(ControlPlaneError::Unavailable(
                    "layout 2: the layout record cannot be read".to_owned(),
                ));
            }
            let kid = Kid(signature.kid.clone());
            let name = signing_key_key(&statement.destination, &kid);
            let active = matches!(
                snap.entries.get(&name).map(|entry| &entry.value),
                Some(Value::Key(KeyState::Active))
            );
            let refused = || ControlPlaneError::Conflict(Conflict::TransferRefused);
            if !active {
                return Err(refused());
            }
            let Some(public) = snap.public_key(&name) else {
                return Err(refused());
            };
            if kid_of(&public) != kid {
                return Err(refused());
            }
            let bytes = statement.canonical(snap.layout_id, &kid.0);
            ring::signature::UnparsedPublicKey::new(&ring::signature::ED25519, &public)
                .verify(&bytes, &signature.signature)
                .map_err(|_| refused())
        })
    }

    fn watch(
        &self,
        scope: WatchScope,
        after: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Box<dyn Watcher>>> {
        Box::pin(async move {
            let store = Arc::clone(&self.store);
            let (snap, ()) = store.whole_at(after.get(), |_| ()).await?;
            let prefix = store.prefix().to_owned();
            let mirror = Mirror::new(&snap, &prefix, store.max_txn_ops);
            let range = WatchRange {
                prefix: prefix.clone(),
                start: snap.revision + 1,
            };
            let (stream, endpoint) = watch::open(
                &store.etcd.transport,
                &store.etcd.auth,
                &range,
                range.start,
                None,
            )
            .await
            .map_err(Failure::for_read)?;
            let watcher: Box<dyn Watcher> = Box::new(LogicalWatcher {
                prefix,
                scope,
                body: stream,
                endpoint,
                buffer: Vec::new(),
                revisions: VecDeque::new(),
                pending: VecDeque::new(),
                mirror,
                idle: EtcdWatcher::idle(store.etcd.transport.timeout()),
                store,
                range,
            });
            Ok(watcher)
        })
    }
}

/// A watch of the logical changes of layout 2: one etcd watch on the
/// prefix feeds a [`Mirror`], which derives the logical changes of each
/// revision incrementally (see [`super::mirror`]).
///
/// Like [`EtcdWatcher`], it opens the etcd watch again, after the last
/// revision received, when nothing arrives for three request timeouts:
/// the member it was on may have stopped answering. As there, the reopened
/// watch can end in [`ControlPlaneError::Compacted`] if that revision was
/// compacted meanwhile, and each member that lost its peers and accepts
/// the watch silently costs another three request timeouts.
struct LogicalWatcher {
    prefix: String,
    scope: WatchScope,
    body: Incoming,
    buffer: Vec<u8>,
    /// Revisions received and not yet applied, with their key changes, in
    /// revision order.
    revisions: VecDeque<(u64, Vec<KeyChange>)>,
    pending: VecDeque<WatchEvent>,
    mirror: Mirror,
    /// The index of the stream's endpoint.
    endpoint: usize,
    /// The store the watch is opened again on.
    store: Arc<Store>,
    range: WatchRange,
    /// How long the stream may stay silent before it is opened again.
    idle: Duration,
}

impl std::fmt::Debug for LogicalWatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LogicalWatcher")
            .field("scope", &self.scope)
            .finish_non_exhaustive()
    }
}

/// The logical changes from `old` to `new`, in the order the in-memory
/// control plane emits them.
pub(crate) fn changes(old: &Logical, new: &Logical) -> Vec<Change> {
    let mut changes = Vec::new();
    diff(
        &old.graphs,
        &new.graphs,
        &mut changes,
        Change::Graph,
        Change::GraphRemoved,
    );
    diff(
        &old.claims,
        &new.claims,
        &mut changes,
        Change::Claim,
        Change::ClaimRemoved,
    );
    let records = |logical: &Logical| -> BTreeMap<GraphId, Versioned<MigrationRecord>> {
        logical
            .migrations
            .iter()
            .map(|(graph, (record, _))| (graph.clone(), record.clone()))
            .collect()
    };
    diff(
        &records(old),
        &records(new),
        &mut changes,
        Change::Migration,
        Change::MigrationRemoved,
    );
    diff(
        &old.nodes,
        &new.nodes,
        &mut changes,
        Change::Node,
        Change::NodeRemoved,
    );
    changes
}

impl LogicalWatcher {
    /// Parses received messages into revisions, or the error one reports.
    fn absorb(&mut self) -> ControlPlaneResult<()> {
        loop {
            let mut messages =
                serde_json::Deserializer::from_slice(&self.buffer).into_iter::<Json>();
            let message = match messages.next() {
                Some(Ok(message)) => message,
                Some(Err(error)) if !error.is_eof() => {
                    return Err(gateway_error(&format!("invalid watch message: {error}")));
                }
                _ => return Ok(()),
            };
            let used = messages.byte_offset();
            self.buffer.drain(..used);
            if message.get("error").is_some_and(Json::is_object) {
                return Err(status_failure(&message, 200).for_read());
            }
            let result = message.get("result").unwrap_or(&message);
            if result.get("canceled").and_then(Json::as_bool) == Some(true) {
                let compacted = uint(result.get("compact_revision"))?;
                if compacted > 0 {
                    return Err(ControlPlaneError::Compacted {
                        compact_revision: Revision::new(compacted),
                    });
                }
                return Err(ControlPlaneError::Unavailable(
                    "etcd canceled the watch".to_owned(),
                ));
            }
            for event in result
                .get("events")
                .and_then(Json::as_array)
                .map_or(&[][..], Vec::as_slice)
            {
                // proto3 JSON leaves out the default type, PUT (0).
                let kind = event.get("type");
                let deleted = kind.and_then(Json::as_str) == Some("DELETE") || int(kind) == Some(1);
                let pair = kv(event.get("kv").unwrap_or(&Json::Null))?;
                let key = String::from_utf8_lossy(&pair.key);
                // A key under the prefix that is no layout-2 name (a
                // layout-1 key left read-only by the upgrade) is ignored.
                let Some(name) = codec::name_of(&self.prefix, &key) else {
                    continue;
                };
                let after = (!deleted).then(|| Stored {
                    value: pair.value.clone(),
                    create_rev: pair.create_revision,
                    mod_rev: pair.mod_revision,
                    lease: pair.lease,
                });
                if pair.mod_revision <= self.mirror.revision() {
                    return Err(invalid_event("a revision the watch already applied"));
                }
                let change = KeyChange { name, after };
                match self.revisions.back_mut() {
                    Some((revision, changes)) if *revision == pair.mod_revision => {
                        changes.push(change);
                    }
                    _ => self.revisions.push_back((pair.mod_revision, vec![change])),
                }
            }
        }
    }

    /// Opens the etcd watch again after the newest revision received,
    /// applied or queued. Bytes of an incomplete message are dropped: a
    /// revision's events arrive in one message, so they come again.
    async fn reopen(&mut self) -> ControlPlaneResult<()> {
        let newest = self
            .revisions
            .back()
            .map_or(self.mirror.revision(), |(revision, _)| *revision);
        let etcd = &self.store.etcd;
        (self.body, self.endpoint) = watch::open(
            &etcd.transport,
            &etcd.auth,
            &self.range,
            newest + 1,
            Some(self.endpoint),
        )
        .await
        .map_err(Failure::for_read)?;
        self.buffer.clear();
        Ok(())
    }

    async fn next_event(&mut self) -> ControlPlaneResult<WatchEvent> {
        loop {
            if let Some(event) = self.pending.pop_front() {
                return Ok(event);
            }
            if let Some((revision, changes)) = self.revisions.pop_front() {
                for change in self.mirror.apply(revision, changes)? {
                    if self.scope.matches(&change) {
                        self.pending.push_back(WatchEvent {
                            revision: Revision::new(revision),
                            change,
                        });
                    }
                }
                continue;
            }
            let Ok(frame) = tokio::time::timeout(self.idle, self.body.frame()).await else {
                self.reopen().await?;
                continue;
            };
            match frame {
                None => {
                    return Err(ControlPlaneError::Unavailable(
                        "etcd closed the watch".to_owned(),
                    ));
                }
                Some(Err(error)) => return Err(Failure::Sent(error.to_string()).for_read()),
                Some(Ok(frame)) => {
                    self.buffer
                        .extend_from_slice(frame.data_ref().map_or(&[][..], |data| data));
                    self.absorb()?;
                }
            }
        }
    }
}

impl Watcher for LogicalWatcher {
    fn next(&mut self) -> BoxFuture<'_, ControlPlaneResult<WatchEvent>> {
        Box::pin(self.next_event())
    }
}
