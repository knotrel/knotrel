//! A control plane that follows a script: it fails a chosen operation with a
//! chosen error, or runs a step just before it (to interleave another
//! party's transaction), and otherwise delegates to a [`MemoryClient`].
//!
//! [`Fault`](knotrel_cluster::Fault) covers the two transient outcomes on the
//! wire; a script also gives the errors the in-memory store never returns on
//! its own (`Corrupt`, `Invalid`, a conflict at a chosen moment).

use std::collections::VecDeque;
use std::fmt;
use std::sync::Mutex;

use knotrel_cluster::{
    BoxFuture, CatalogEntry, Claim, ClaimRequest, ClusterNodeId, ControlPlane, ControlPlaneError,
    ControlPlaneResult, CreateOutcome, CutoverPosition, Drain, Epoch, EtcdClusterId, GraphId,
    GraphPage, LeaseGrant, LeaseId, LeaseTtl, MemoryClient, MigrationRecord, MoveRequest, NewGraph,
    NewMigration, NewMoveRequest, NodeRegistration, PromotionRequest, ReplicaSetChange,
    Reservation, Revision, TenantId, TransferRequest, Versioned, WatchScope, Watcher,
};

/// One scripted step, for the next call of an operation.
pub enum Step {
    /// Fail the call with this error, without delegating.
    Fail(ControlPlaneError),
    /// Run this, then delegate the call.
    Before(Box<dyn FnOnce() + Send>),
}

/// A [`MemoryClient`] that follows a script.
pub struct Scripted {
    inner: MemoryClient,
    script: Mutex<VecDeque<(&'static str, Step)>>,
}

impl fmt::Debug for Scripted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scripted").finish_non_exhaustive()
    }
}

impl Scripted {
    /// A scripted connection over `inner` (which keeps its own link).
    pub fn new(inner: MemoryClient) -> Self {
        Self {
            inner,
            script: Mutex::new(VecDeque::new()),
        }
    }

    /// Fails the next call of `operation` (a [`ControlPlane`] method name).
    pub fn fail(&self, operation: &'static str, error: ControlPlaneError) -> &Self {
        self.push(operation, Step::Fail(error))
    }

    /// Runs `step` just before the next call of `operation` is delegated.
    pub fn before(&self, operation: &'static str, step: impl FnOnce() + Send + 'static) -> &Self {
        self.push(operation, Step::Before(Box::new(step)))
    }

    /// The number of steps not used yet.
    pub fn pending(&self) -> usize {
        self.script.lock().unwrap().len()
    }

    fn push(&self, operation: &'static str, step: Step) -> &Self {
        self.script.lock().unwrap().push_back((operation, step));
        self
    }

    /// Takes the first step for `operation`: `Err` to fail the call.
    fn take(&self, operation: &'static str) -> Result<(), ControlPlaneError> {
        let step = {
            let mut script = self.script.lock().unwrap();
            let index = script.iter().position(|(name, _)| *name == operation);
            index
                .and_then(|index| script.remove(index))
                .map(|(_, step)| step)
        };
        match step {
            Some(Step::Fail(error)) => Err(error),
            Some(Step::Before(run)) => {
                run();
                Ok(())
            }
            None => Ok(()),
        }
    }
}

/// Implements each listed method by taking its step, then delegating.
macro_rules! scripted {
    ($($name:ident($($arg:ident: $ty:ty),*) -> $out:ty;)*) => {
        $(
            fn $name(&self, $($arg: $ty),*) -> BoxFuture<'_, ControlPlaneResult<$out>> {
                match self.take(stringify!($name)) {
                    Err(error) => Box::pin(async move { Err(error) }),
                    Ok(()) => self.inner.$name($($arg),*),
                }
            }
        )*
    };
}

impl ControlPlane for Scripted {
    scripted! {
        current_revision() -> Revision;
        cluster_id() -> EtcdClusterId;
        grant_lease(ttl: LeaseTtl) -> LeaseGrant;
        keep_alive(lease: LeaseId) -> LeaseTtl;
        revoke_lease(lease: LeaseId) -> ();
        register_node(registration: NodeRegistration) -> Versioned<NodeRegistration>;
        node(node: ClusterNodeId) -> Option<Versioned<NodeRegistration>>;
        nodes() -> Vec<Versioned<NodeRegistration>>;
        create_graph(request: NewGraph) -> CreateOutcome;
        activate_graph(graph: GraphId, owner: ClusterNodeId, epoch: Epoch) -> Versioned<CatalogEntry>;
        update_record(graph: GraphId, expected: Revision, record: String) -> Versioned<CatalogEntry>;
        set_replicas(change: ReplicaSetChange) -> Versioned<CatalogEntry>;
        promote(request: PromotionRequest) -> Versioned<Claim>;
        mark_deleting(graph: GraphId, expected: Revision) -> Versioned<CatalogEntry>;
        remove_graph(graph: GraphId, expected: Revision, by: ClusterNodeId) -> ();
        graph(graph: GraphId) -> Option<Versioned<CatalogEntry>>;
        list_graphs(tenant: TenantId, after: Option<GraphId>, limit: usize) -> GraphPage;
        all_graphs(after: Option<GraphId>, limit: usize) -> GraphPage;
        reservations(node: ClusterNodeId) -> Vec<Reservation>;
        mark_drain(drain: Drain) -> Versioned<Drain>;
        drain(node: ClusterNodeId) -> Option<Versioned<Drain>>;
        drains() -> Vec<Versioned<Drain>>;
        clear_drain(node: ClusterNodeId) -> ();
        request_move(request: NewMoveRequest) -> Versioned<MoveRequest>;
        move_request(graph: GraphId) -> Option<Versioned<MoveRequest>>;
        move_requests(destination: ClusterNodeId) -> Vec<Versioned<MoveRequest>>;
        fail_move(graph: GraphId, expected: Revision, reason: String) -> Versioned<MoveRequest>;
        remove_move(graph: GraphId, expected: Revision) -> ();
        claim(request: ClaimRequest) -> Versioned<Claim>;
        adopt(request: ClaimRequest, previous_owner: ClusterNodeId) -> Versioned<Claim>;
        release(graph: GraphId, owner: ClusterNodeId, epoch: Epoch) -> ();
        claim_of(graph: GraphId) -> Option<Versioned<Claim>>;
        begin_migration(request: NewMigration) -> Versioned<MigrationRecord>;
        enter_cutover(graph: GraphId, expected: Revision, position: CutoverPosition) -> Versioned<MigrationRecord>;
        commit_migration(graph: GraphId, expected: Revision) -> Versioned<MigrationRecord>;
        abort_migration(graph: GraphId, expected: Revision) -> Versioned<MigrationRecord>;
        clear_migration(graph: GraphId, expected: Revision) -> ();
        migration(graph: GraphId) -> Option<Versioned<MigrationRecord>>;
        verify_transfer(request: TransferRequest) -> Versioned<MigrationRecord>;
        watch(scope: WatchScope, after: Revision) -> Box<dyn Watcher>;
    }
}
