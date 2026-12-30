//! The destination's view of the control plane during a move on
//! control-plane layout 2 ([ADR 0037] decision 3), where each node writes
//! only its own keys and a migration record is written by its source.
//!
//! On layout 1 the destination coordinates a move and writes the record
//! itself ([`knotrel_cluster::DestinationMove`]). On layout 2 the record
//! lives under the source's prefix, so [`ViaSource`] wraps the node's plane
//! for one move and sends the four steps the source writes to the source's
//! internal listener ([`super::listener`]):
//!
//! - `begin`: the source opens the record with the transfer token the
//!   destination generated, only for a pending move request it recorded
//!   that names this destination;
//! - `commit` and `abort`: the source writes the step if the request
//!   presents the open migration's token;
//! - `clear`: the source removes the record once the move ended.
//!
//! Every other call, reads and the destination's own claim included, goes
//! to the node's plane unchanged. The answer of a step is that of the
//! source's own plane, so a [`DestinationMove`](knotrel_cluster::DestinationMove)
//! drives a layout-2 move exactly as a layout-1 one: an answer that never
//! arrived is an unknown outcome, which it settles by reading the record.
//!
//! The token travels in a header of the internal request and is written to
//! the move's intent file before `begin` is sent, so a restarted
//! destination can still ask the source to abort the move. It is never
//! logged.
//!
//! [ADR 0037]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0037-per-node-write-isolation.md

use std::sync::Arc;

use knotrel_cluster::{
    AuthProbe, BoxFuture, CatalogEntry, Claim, ClaimRequest, ClusterNodeId, Conflict, ControlPlane,
    ControlPlaneError, ControlPlaneResult, CreateOutcome, CreatedRegistration, CutoverPosition,
    Drain, Epoch, EtcdClusterId, GraphId, GraphPage, LeaseGrant, LeaseId, LeaseTtl,
    MigrationRecord, MigrationState, MoveRequest, NewGraph, NewMigration, NewMoveRequest,
    NodeRegistration, PromotionRequest, ReplicaSetChange, Reservation, Revision, TenantId,
    TransferRequest, TransferStep, TransferStepStatement, TransferToken, Versioned, WatchScope,
    Watcher,
};
use parking_lot::Mutex;

use super::peer::HttpPeer;
use crate::internal::InternalClient;

/// The error code of a refusal that carries a [`Conflict`].
pub(crate) const CONFLICT_CODE: &str = "migration_conflict";

/// The error code of a step whose outcome the source's control plane left
/// unknown.
pub(crate) const UNKNOWN_CODE: &str = "migration_outcome_unknown";

/// Writes the transfer token of a move durably before the source sees it.
pub(crate) type PersistToken = Box<dyn Fn(&str) -> std::io::Result<()> + Send + Sync>;

/// The node's control plane for one move to this node on layout 2, which
/// sends the steps the source writes to the source (see the module
/// documentation).
pub(crate) struct ViaSource {
    plane: Arc<dyn ControlPlane>,
    client: InternalClient,
    /// The source and its registered internal URL; `None` if the source is
    /// not registered, so it cannot be reached.
    source: Option<(ClusterNodeId, String)>,
    destination: ClusterNodeId,
    /// The migration's epoch e: the source's catalog epoch when the move
    /// begins.
    epoch: Epoch,
    /// The transfer token, hexadecimal: given, or taken from `begin`.
    token: Mutex<Option<String>>,
    persist: PersistToken,
}

impl std::fmt::Debug for ViaSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never the token.
        f.debug_struct("ViaSource")
            .field("source", &self.source)
            .field("destination", &self.destination)
            .field("epoch", &self.epoch)
            .finish_non_exhaustive()
    }
}

impl ViaSource {
    /// The view of `plane` for the move at epoch `epoch` from `source`
    /// (with its registered internal URL, or `None` if it is not
    /// registered) to `destination`, this node, reached through `client`.
    /// `token` is the move's transfer token if it is known already (a
    /// restarted destination's intent file); `persist` writes the token
    /// `begin` carries before it is sent.
    pub(crate) fn new(
        plane: Arc<dyn ControlPlane>,
        client: &InternalClient,
        source: Option<(ClusterNodeId, String)>,
        destination: ClusterNodeId,
        epoch: Epoch,
        token: Option<String>,
        persist: PersistToken,
    ) -> Self {
        Self {
            plane,
            client: client.clone(),
            source,
            destination,
            epoch,
            token: Mutex::new(token),
            persist,
        }
    }

    /// Sends step `step` of the move of `graph` to the source, expecting
    /// the record at `revision`, and returns the revision the source
    /// answered (`None` for an answer without one).
    ///
    /// The request carries this node's signature of the step (ADR 0052),
    /// made by the node's plane with its signing key; a step
    /// that cannot be signed is not sent.
    /// For `begin`, `revision` is the revision of the pending move request
    /// it answers: it is signed, not sent, and the source signs the request
    /// it reads.
    async fn send(
        &self,
        graph: &GraphId,
        step: TransferStep,
        revision: Option<Revision>,
    ) -> ControlPlaneResult<Option<Revision>> {
        let Some((source, url)) = &self.source else {
            return Err(ControlPlaneError::Unavailable(
                "the move's source is not registered".to_owned(),
            ));
        };
        let Some(token) = self.token.lock().clone() else {
            return Err(ControlPlaneError::Unavailable(
                "the move's transfer token is not known here".to_owned(),
            ));
        };
        let statement = TransferStepStatement::new(
            step,
            graph.clone(),
            self.epoch,
            source.clone(),
            self.destination.clone(),
            &TransferToken::from_hex(&token)?,
            revision,
        );
        let signature = self.plane.sign_transfer_step(statement).await?;
        let sent = revision.filter(|_| step != TransferStep::Begin);
        let request = TransferRequest {
            graph: graph.clone(),
            epoch: self.epoch,
            destination: self.destination.clone(),
            token,
        };
        let peer = HttpPeer::new(&self.client, source, url, request)
            .map_err(|error| ControlPlaneError::Unavailable(error.to_string()))?;
        // The request may have been delivered: the caller settles the
        // outcome by reading the record.
        let (status, body) = peer
            .coordinate(step, sent, &signature)
            .await
            .map_err(ControlPlaneError::OutcomeUnknown)?;
        answer(status, &body)
    }

    /// The revision of the pending move request of `graph` from the source
    /// to this node, which a `begin` answers and signs (ADR 0052), read from
    /// the node's plane.
    ///
    /// # Errors
    ///
    /// [`Conflict::MoveRequestNotFound`] without one; the plane's error.
    async fn requested(&self, graph: &GraphId) -> ControlPlaneResult<Revision> {
        let source = self.source.as_ref().map(|(source, _)| source);
        match self.plane.move_request(graph.clone()).await? {
            Some(requested)
                if requested.value.state == knotrel_cluster::MoveRequestState::Pending
                    && Some(&requested.value.source) == source
                    && requested.value.destination == self.destination =>
            {
                Ok(requested.revision)
            }
            _ => Err(ControlPlaneError::Conflict(Conflict::MoveRequestNotFound)),
        }
    }

    /// The record after a step the source answered at `revision`, read from
    /// the node's plane.
    async fn record_at(
        &self,
        graph: GraphId,
        revision: Option<Revision>,
    ) -> ControlPlaneResult<Versioned<MigrationRecord>> {
        let unknown = |detail: &str| {
            ControlPlaneError::OutcomeUnknown(format!(
                "the source wrote the step, but {detail} (revision {revision:?})"
            ))
        };
        match self.plane.migration(graph).await {
            Ok(Some(record)) if revision.is_none_or(|revision| revision == record.revision) => {
                Ok(record)
            }
            Ok(_) => Err(unknown("the record read here is another one")),
            Err(_) => Err(unknown("the record cannot be read here")),
        }
    }

    /// The aborted record of this move, for an abort whose record the
    /// source has already cleared.
    fn aborted(&self, graph: GraphId, revision: Revision) -> Versioned<MigrationRecord> {
        let source = self
            .source
            .as_ref()
            .map_or_else(|| self.destination.clone(), |(source, _)| source.clone());
        Versioned {
            value: MigrationRecord {
                graph,
                source,
                destination: self.destination.clone(),
                epoch: self.epoch,
                state: MigrationState::Aborted,
            },
            revision,
        }
    }
}

/// Decodes the source's answer to a step: the revision of a success, or
/// the error it reports.
pub(super) fn answer(
    status: hyper::StatusCode,
    body: &[u8],
) -> ControlPlaneResult<Option<Revision>> {
    let value = serde_json::from_slice::<serde_json::Value>(body).unwrap_or_default();
    if status.is_success() {
        return Ok(value["revision"]
            .as_str()
            .and_then(|revision| revision.parse().ok())
            .map(Revision::new));
    }
    let error = &value["error"];
    let text = |name: &str| error[name].as_str().unwrap_or_default().to_owned();
    let code = text("code");
    Err(match code.as_str() {
        CONFLICT_CODE => {
            ControlPlaneError::Conflict(conflict_from(&text("conflict"), error["detail"].as_str()))
        }
        // The token, epoch or destination do not match an open migration,
        // or the source refuses to coordinate it.
        "transfer_refused" => ControlPlaneError::Conflict(Conflict::TransferRefused),
        UNKNOWN_CODE => ControlPlaneError::OutcomeUnknown(text("message")),
        _ => ControlPlaneError::Unavailable(format!(
            "the source answered status {status}, error code {code:?}"
        )),
    })
}

/// The name and detail of `conflict` in a refusal of the source.
pub(crate) fn conflict_name(conflict: &Conflict) -> (&'static str, Option<String>) {
    match conflict {
        Conflict::GraphNotFound => ("graph_not_found", None),
        Conflict::NotOwner { owner } => ("not_owner", Some(owner.to_string())),
        Conflict::EpochMismatch { current } => ("epoch_mismatch", Some(current.get().to_string())),
        Conflict::ClaimNotHeld => ("claim_not_held", None),
        Conflict::MigrationInCutover => ("migration_in_cutover", None),
        Conflict::MigrationOpen => ("migration_open", None),
        Conflict::MigrationNotFound => ("migration_not_found", None),
        Conflict::MigrationCommitted => ("migration_committed", None),
        Conflict::MigrationAborted => ("migration_aborted", None),
        Conflict::MoveRequested { destination } => {
            ("move_requested", Some(destination.to_string()))
        }
        Conflict::MoveRequestNotFound => ("move_request_not_found", None),
        Conflict::NodeDraining => ("node_draining", None),
        Conflict::GraphReplicated => ("graph_replicated", None),
        Conflict::NotInSync => ("not_in_sync", None),
        Conflict::EpochExhausted => ("epoch_exhausted", None),
        // Re-read and decide again.
        Conflict::RevisionMismatch { .. } | Conflict::MigrationState { .. } => {
            ("revision_mismatch", None)
        }
        _ => ("transfer_refused", None),
    }
}

/// The conflict named `name` with `detail` ([`conflict_name`]); an unknown
/// name is a refusal, which changed nothing either.
fn conflict_from(name: &str, detail: Option<&str>) -> Conflict {
    let node = || detail.and_then(|detail| ClusterNodeId::new(detail).ok());
    match name {
        "graph_not_found" => Conflict::GraphNotFound,
        "not_owner" => node().map_or(Conflict::TransferRefused, |owner| Conflict::NotOwner {
            owner,
        }),
        "epoch_mismatch" => detail.and_then(|detail| detail.parse().ok()).map_or(
            Conflict::TransferRefused,
            |current| Conflict::EpochMismatch {
                current: Epoch::new(current),
            },
        ),
        "claim_not_held" => Conflict::ClaimNotHeld,
        "migration_in_cutover" => Conflict::MigrationInCutover,
        "migration_open" => Conflict::MigrationOpen,
        "migration_not_found" => Conflict::MigrationNotFound,
        "migration_committed" => Conflict::MigrationCommitted,
        "migration_aborted" => Conflict::MigrationAborted,
        "move_requested" => node().map_or(Conflict::TransferRefused, |destination| {
            Conflict::MoveRequested { destination }
        }),
        "move_request_not_found" => Conflict::MoveRequestNotFound,
        "node_draining" => Conflict::NodeDraining,
        "graph_replicated" => Conflict::GraphReplicated,
        "not_in_sync" => Conflict::NotInSync,
        "epoch_exhausted" => Conflict::EpochExhausted,
        "revision_mismatch" => Conflict::RevisionMismatch { current: None },
        _ => Conflict::TransferRefused,
    }
}

/// Delegates the listed methods to the node's plane.
macro_rules! delegate {
    ($( fn $name:ident(&self $(, $arg:ident : $ty:ty)*) -> $ret:ty; )*) => {
        $(
            fn $name(&self $(, $arg: $ty)*) -> BoxFuture<'_, ControlPlaneResult<$ret>> {
                self.plane.$name($($arg),*)
            }
        )*
    };
}

impl ControlPlane for ViaSource {
    delegate! {
        fn current_revision(&self) -> Revision;
        fn cluster_id(&self) -> EtcdClusterId;
        fn probe_auth(&self) -> AuthProbe;
        fn grant_lease(&self, ttl: LeaseTtl) -> LeaseGrant;
        fn keep_alive(&self, lease: LeaseId) -> LeaseTtl;
        fn revoke_lease(&self, lease: LeaseId) -> ();
        fn register_node(&self, registration: NodeRegistration) -> Versioned<NodeRegistration>;
        fn node(&self, node: ClusterNodeId) -> Option<Versioned<NodeRegistration>>;
        fn nodes(&self) -> Vec<Versioned<NodeRegistration>>;
        fn nodes_with_creation(&self) -> Vec<CreatedRegistration>;
        fn create_graph(&self, request: NewGraph) -> CreateOutcome;
        fn activate_graph(&self, graph: GraphId, owner: ClusterNodeId, epoch: Epoch) -> Versioned<CatalogEntry>;
        fn update_record(&self, graph: GraphId, expected: Revision, record: String) -> Versioned<CatalogEntry>;
        fn mark_deleting(&self, graph: GraphId, expected: Revision) -> Versioned<CatalogEntry>;
        fn remove_graph(&self, graph: GraphId, expected: Revision, by: ClusterNodeId) -> ();
        fn graph(&self, graph: GraphId) -> Option<Versioned<CatalogEntry>>;
        fn list_graphs(&self, tenant: TenantId, after: Option<GraphId>, limit: usize) -> GraphPage;
        fn all_graphs(&self, after: Option<GraphId>, limit: usize) -> GraphPage;
        fn reservations(&self, node: ClusterNodeId) -> Vec<Reservation>;
        fn mark_drain(&self, drain: Drain) -> Versioned<Drain>;
        fn drain(&self, node: ClusterNodeId) -> Option<Versioned<Drain>>;
        fn drains(&self) -> Vec<Versioned<Drain>>;
        fn clear_drain(&self, node: ClusterNodeId) -> ();
        fn request_move(&self, request: NewMoveRequest) -> Versioned<MoveRequest>;
        fn move_request(&self, graph: GraphId) -> Option<Versioned<MoveRequest>>;
        fn move_requests(&self, destination: ClusterNodeId) -> Vec<Versioned<MoveRequest>>;
        fn fail_move(&self, graph: GraphId, expected: Revision, reason: String) -> Versioned<MoveRequest>;
        fn remove_move(&self, graph: GraphId, expected: Revision) -> ();
        fn claim(&self, request: ClaimRequest) -> Versioned<Claim>;
        fn adopt(&self, request: ClaimRequest, previous_owner: ClusterNodeId) -> Versioned<Claim>;
        fn set_replicas(&self, change: ReplicaSetChange) -> Versioned<CatalogEntry>;
        fn promote(&self, request: PromotionRequest) -> Versioned<Claim>;
        fn release(&self, graph: GraphId, owner: ClusterNodeId, epoch: Epoch) -> ();
        fn claim_of(&self, graph: GraphId) -> Option<Versioned<Claim>>;
        fn enter_cutover(&self, graph: GraphId, expected: Revision, position: CutoverPosition) -> Versioned<MigrationRecord>;
        fn migration(&self, graph: GraphId) -> Option<Versioned<MigrationRecord>>;
        fn verify_transfer(&self, request: TransferRequest) -> Versioned<MigrationRecord>;
        fn sign_transfer_step(&self, statement: knotrel_cluster::TransferStepStatement) -> knotrel_cluster::TransferStepSignature;
        fn verify_transfer_step(&self, statement: knotrel_cluster::TransferStepStatement, signature: knotrel_cluster::TransferStepSignature) -> ();
        fn watch(&self, scope: WatchScope, after: Revision) -> Box<dyn Watcher>;
    }

    fn begin_migration(
        &self,
        request: NewMigration,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        Box::pin(async move {
            if request.destination != self.destination {
                return Err(ControlPlaneError::Invalid(
                    "a move to this node begins only with this node as destination".to_owned(),
                ));
            }
            let token = request.token.expose_hex();
            // Before the source can open the record: a restarted node needs
            // the token to have the source abort it.
            (self.persist)(&token).map_err(|error| {
                ControlPlaneError::Unavailable(format!("the move cannot be recorded here: {error}"))
            })?;
            *self.token.lock() = Some(token);
            let requested = self.requested(&request.graph).await?;
            let revision = self
                .send(&request.graph, TransferStep::Begin, Some(requested))
                .await?;
            self.record_at(request.graph, revision).await
        })
    }

    fn commit_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        Box::pin(async move {
            let revision = self
                .send(&graph, TransferStep::Commit, Some(expected))
                .await?;
            self.record_at(graph, revision).await
        })
    }

    fn abort_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        Box::pin(async move {
            // The source clears the aborted record at once, so the record
            // read afterwards may be gone: the answer is the abort.
            let revision = self
                .send(&graph, TransferStep::Abort, Some(expected))
                .await?;
            Ok(self.aborted(graph, revision.unwrap_or(expected)))
        })
    }

    fn clear_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        Box::pin(async move {
            self.send(&graph, TransferStep::Clear, Some(expected))
                .await?;
            Ok(())
        })
    }
}

#[cfg(test)]
#[path = "via_source_tests.rs"]
mod tests;
