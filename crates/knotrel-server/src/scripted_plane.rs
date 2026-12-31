//! A control plane for tests that fails chosen methods: the in-memory
//! client's faults apply to the next calls whatever they are, while a test
//! of one step often needs one call of one method to fail.

use knotrel_cluster::{
    self as kc, CatalogEntry, ClaimRequest, ClusterNodeId, ControlPlane, ControlPlaneError,
    CutoverPosition, Epoch, LeaseId, LeaseTtl, MemoryClient, NewMigration, NodeRegistration,
    TenantId,
};
use parking_lot::Mutex;

/// A step a test runs before a method passes a call on.
type Step = Box<dyn FnOnce() + Send>;

/// A control plane that answers scripted errors, per method, and
/// passes every other call on to the in-memory client.
pub(crate) struct ScriptedPlane {
    inner: MemoryClient,
    script: Mutex<Vec<(&'static str, ControlPlaneError)>>,
    /// Answers of the next authentication probes: `Some` answers with it,
    /// `None` never answers.
    probes: Mutex<std::collections::VecDeque<Option<kc::AuthProbe>>>,
    /// Steps run once, before the next call of their method.
    steps: Mutex<Vec<(&'static str, Step)>>,
    /// The move request `move_request` answers instead of the in-memory
    /// client's, once set ([`Self::answer_move_request`]).
    move_request: Mutex<Option<kc::Versioned<kc::MoveRequest>>>,
}

impl std::fmt::Debug for ScriptedPlane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScriptedPlane")
            .field("inner", &self.inner)
            .field("script", &self.script)
            .field("probes", &self.probes)
            .finish_non_exhaustive()
    }
}

impl ScriptedPlane {
    /// A plane that passes every call on to `inner` until scripted.
    pub(crate) fn new(inner: MemoryClient) -> Self {
        Self {
            inner,
            script: Mutex::new(Vec::new()),
            probes: Mutex::new(std::collections::VecDeque::new()),
            steps: Mutex::new(Vec::new()),
            move_request: Mutex::new(None),
        }
    }

    /// The connection that calls are passed on to, to inject a fault.
    pub(crate) fn client(&self) -> MemoryClient {
        self.inner.clone()
    }

    /// Answers the next authentication probe with `outcome`, or never
    /// with `None`.
    pub(crate) fn probe(&self, outcome: Option<kc::AuthProbe>) {
        self.probes.lock().push_back(outcome);
    }

    /// Answers every later `move_request` call with `request`.
    pub(crate) fn answer_move_request(&self, request: kc::Versioned<kc::MoveRequest>) {
        *self.move_request.lock() = Some(request);
    }

    /// Runs `step` once, before the next call of `method` passes on.
    pub(crate) fn before(&self, method: &'static str, step: impl FnOnce() + Send + 'static) {
        self.steps.lock().push((method, Box::new(step)));
    }

    fn step(&self, method: &str) {
        let step = {
            let mut steps = self.steps.lock();
            let at = steps.iter().position(|(name, _)| *name == method);
            at.map(|at| steps.remove(at).1)
        };
        if let Some(step) = step {
            step();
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

/// The output of `future`, which must not wait for anything: a step of
/// [`ScriptedPlane::before`] uses the in-memory client, whose futures are ready.
pub(crate) fn at_once<T>(future: impl Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    match future.as_mut().poll(&mut context) {
        std::task::Poll::Ready(output) => output,
        std::task::Poll::Pending => panic!("the future waits"),
    }
}

macro_rules! scripted {
    ($($name:ident($($arg:ident: $ty:ty),*) -> $out:ty;)*) => {
        impl ControlPlane for ScriptedPlane {
            fn probe_auth(&self) -> kc::BoxFuture<'_, kc::ControlPlaneResult<kc::AuthProbe>> {
                match self.probes.lock().pop_front() {
                    Some(Some(outcome)) => Box::pin(std::future::ready(Ok(outcome))),
                    Some(None) => Box::pin(std::future::pending()),
                    None => match self.scripted("probe_auth") {
                        Some(error) => Box::pin(std::future::ready(Err(error))),
                        None => self.inner.probe_auth(),
                    },
                }
            }

            fn move_request(
                &self,
                graph: kc::GraphId,
            ) -> kc::BoxFuture<'_, kc::ControlPlaneResult<Option<kc::Versioned<kc::MoveRequest>>>> {
                self.step("move_request");
                if let Some(error) = self.scripted("move_request") {
                    return Box::pin(std::future::ready(Err(error)));
                }
                match self.move_request.lock().clone() {
                    Some(request) => Box::pin(std::future::ready(Ok(Some(request)))),
                    None => self.inner.move_request(graph),
                }
            }

            /// A placeholder signature (key `00`, 64 zero bytes): the
            /// in-memory client signs no step, and tests of the sending
            /// destination need one.
            fn sign_transfer_step(
                &self,
                _statement: kc::TransferStepStatement,
            ) -> kc::BoxFuture<'_, kc::ControlPlaneResult<kc::TransferStepSignature>> {
                match self.scripted("sign_transfer_step") {
                    Some(error) => Box::pin(std::future::ready(Err(error))),
                    None => Box::pin(std::future::ready(Ok(kc::TransferStepSignature {
                        kid: "00".to_owned(),
                        signature: vec![0; 64],
                    }))),
                }
            }

            $(fn $name(&self, $($arg: $ty),*) -> kc::BoxFuture<'_, kc::ControlPlaneResult<$out>> {
                self.step(stringify!($name));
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
    move_requests(destination: ClusterNodeId) -> Vec<kc::Versioned<kc::MoveRequest>>;
    fail_move(graph: kc::GraphId, expected: kc::Revision, reason: String)
        -> kc::Versioned<kc::MoveRequest>;
    remove_move(graph: kc::GraphId, expected: kc::Revision) -> ();
    claim(request: ClaimRequest) -> kc::Versioned<kc::Claim>;
    adopt(request: ClaimRequest, previous_owner: ClusterNodeId) -> kc::Versioned<kc::Claim>;
    set_replicas(change: kc::ReplicaSetChange) -> kc::Versioned<kc::CatalogEntry>;
    promote(request: kc::PromotionRequest) -> kc::Versioned<kc::Claim>;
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
