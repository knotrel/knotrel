//! A control plane for tests that fails chosen methods: the in-memory
//! client's faults apply to the next calls whatever they are, while a test
//! of one step often needs one call of one method to fail.

use knotrel_cluster::{
    self as kc, CatalogEntry, ClaimRequest, ClusterNodeId, ControlPlane, ControlPlaneError,
    CutoverPosition, Epoch, LeaseId, LeaseTtl, MemoryClient, NewMigration, NodeRegistration,
    TenantId,
};
use parking_lot::Mutex;

/// A control plane that answers scripted errors, per method, and
/// passes every other call on to the in-memory client.
#[derive(Debug)]
pub(crate) struct ScriptedPlane {
    inner: MemoryClient,
    script: Mutex<Vec<(&'static str, ControlPlaneError)>>,
}

impl ScriptedPlane {
    /// A plane that passes every call on to `inner` until scripted.
    pub(crate) fn new(inner: MemoryClient) -> Self {
        Self {
            inner,
            script: Mutex::new(Vec::new()),
        }
    }

    /// Fails the next `times` calls of `method` with `error`.
    pub(crate) fn fail(&self, method: &'static str, error: ControlPlaneError, times: usize) {
        let mut script = self.script.lock();
        script.extend(std::iter::repeat_n((method, error), times));
    }

    fn scripted(&self, method: &str) -> Option<ControlPlaneError> {
        let mut script = self.script.lock();
        let at = script.iter().position(|(name, _)| *name == method)?;
        Some(script.remove(at).1)
    }
}

macro_rules! scripted {
    ($($name:ident($($arg:ident: $ty:ty),*) -> $out:ty;)*) => {
        impl ControlPlane for ScriptedPlane {
            $(fn $name(&self, $($arg: $ty),*) -> kc::BoxFuture<'_, kc::ControlPlaneResult<$out>> {
                match self.scripted(stringify!($name)) {
                    Some(error) => Box::pin(std::future::ready(Err(error))),
                    None => self.inner.$name($($arg),*),
                }
            })*
        }
    };
}

scripted! {
    current_revision() -> kc::Revision;
    cluster_id() -> kc::EtcdClusterId;
    probe_auth() -> kc::AuthProbe;
    grant_lease(ttl: LeaseTtl) -> kc::LeaseGrant;
    keep_alive(lease: LeaseId) -> LeaseTtl;
    revoke_lease(lease: LeaseId) -> ();
    register_node(registration: NodeRegistration) -> kc::Versioned<NodeRegistration>;
    node(node: ClusterNodeId) -> Option<kc::Versioned<NodeRegistration>>;
    nodes() -> Vec<kc::Versioned<NodeRegistration>>;
    create_graph(request: kc::NewGraph) -> kc::CreateOutcome;
    activate_graph(graph: kc::GraphId, owner: ClusterNodeId, epoch: Epoch)
        -> kc::Versioned<CatalogEntry>;
    update_record(graph: kc::GraphId, expected: kc::Revision, record: String)
        -> kc::Versioned<CatalogEntry>;
    mark_deleting(graph: kc::GraphId, expected: kc::Revision) -> kc::Versioned<CatalogEntry>;
    remove_graph(graph: kc::GraphId, expected: kc::Revision, by: ClusterNodeId) -> ();
    graph(graph: kc::GraphId) -> Option<kc::Versioned<CatalogEntry>>;
    list_graphs(tenant: TenantId, after: Option<kc::GraphId>, limit: usize) -> kc::GraphPage;
    all_graphs(after: Option<kc::GraphId>, limit: usize) -> kc::GraphPage;
    reservations(node: ClusterNodeId) -> Vec<kc::Reservation>;
    mark_drain(drain: kc::Drain) -> kc::Versioned<kc::Drain>;
    drain(node: ClusterNodeId) -> Option<kc::Versioned<kc::Drain>>;
    drains() -> Vec<kc::Versioned<kc::Drain>>;
    clear_drain(node: ClusterNodeId) -> ();
    request_move(request: kc::NewMoveRequest) -> kc::Versioned<kc::MoveRequest>;
    move_request(graph: kc::GraphId) -> Option<kc::Versioned<kc::MoveRequest>>;
    move_requests(destination: ClusterNodeId) -> Vec<kc::Versioned<kc::MoveRequest>>;
    fail_move(graph: kc::GraphId, expected: kc::Revision, reason: String)
        -> kc::Versioned<kc::MoveRequest>;
    remove_move(graph: kc::GraphId, expected: kc::Revision) -> ();
    claim(request: ClaimRequest) -> kc::Versioned<kc::Claim>;
    adopt(request: ClaimRequest, previous_owner: ClusterNodeId) -> kc::Versioned<kc::Claim>;
    release(graph: kc::GraphId, owner: ClusterNodeId, epoch: Epoch) -> ();
    claim_of(graph: kc::GraphId) -> Option<kc::Versioned<kc::Claim>>;
    begin_migration(request: NewMigration) -> kc::Versioned<kc::MigrationRecord>;
    enter_cutover(graph: kc::GraphId, expected: kc::Revision, position: CutoverPosition)
        -> kc::Versioned<kc::MigrationRecord>;
    commit_migration(graph: kc::GraphId, expected: kc::Revision)
        -> kc::Versioned<kc::MigrationRecord>;
    abort_migration(graph: kc::GraphId, expected: kc::Revision)
        -> kc::Versioned<kc::MigrationRecord>;
    clear_migration(graph: kc::GraphId, expected: kc::Revision) -> ();
    migration(graph: kc::GraphId) -> Option<kc::Versioned<kc::MigrationRecord>>;
    verify_transfer(request: kc::TransferRequest) -> kc::Versioned<kc::MigrationRecord>;
    watch(scope: kc::WatchScope, after: kc::Revision) -> Box<dyn kc::Watcher>;
}
