//! The control-plane layout of a node on etcd (#409 W3; [ADR 0037]
//! decision 9): one binary serves layout 1 and layout 2.
//!
//! [`LayoutPlane`] is the [`ControlPlane`] of a node built from etcd
//! settings. Before its first layout-dependent request it reads the layout
//! record `admin/layout` and then delegates every request to
//! [`EtcdControlPlane`] (layout 1, no record) or to [`EtcdLayout2`]
//! (layout 2). Any other version is refused. The selection is made once per
//! process: the layout upgrade is offline, with every node stopped.
//! [`crate::ServerConfig::verify_etcd_cluster`] selects at startup, so a
//! node that must not run on layout 2 fails before it serves.
//!
//! # Starting on layout 2
//!
//! A node runs layout 2 only when all of these hold, and refuses to start
//! otherwise:
//!
//! - `KNOTREL_CLUSTER_ETCD_AUTH=password`: without authentication layout 2
//!   isolates nothing (ADR 0037 decision 9);
//! - `KNOTREL_CLUSTER_SIGNING_KEY_FILE` holds its Ed25519 key, registered by
//!   the operator as `active` ([ADR 0045] decision 3);
//! - every etcd member accepts transactions of
//!   `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` operations (the probe of
//!   [`knotrel_cluster::probe_max_txn_ops`]);
//! - the node list `admin/members` lists it, and has no more nodes than
//!   that limit allows ([`knotrel_cluster::max_nodes_for_max_txn_ops`], 41
//!   at 128). From 80 % of the limit the node logs a warning, at startup
//!   and whenever the count crosses it, and exports the margin as
//!   `knotrel_cluster_layout2_node_margin` (gate document section 10).
//!
//! # Exclusion
//!
//! The operator excludes a node by revoking its write role, then its lease,
//! then waiting [`knotrel_cluster::EXCLUSION_WAIT`] (gate section 9.1). The
//! node stops serving at the first of: a write refused for its role (any
//! request, detected by [`EtcdLayout2`]), the write-role check of its
//! maintenance step ([`LayoutPlane::check`], every renewal interval), or its
//! lease seen ended (the lease-loss path of [`super::ClusterNode::renew`]).
//! [`LayoutPlane`] calls the handler set with [`LayoutPlane::on_exclusion`]
//! once, as soon as it sees the client excluded; the node then forgets its
//! lease and claims at once, as on a fenced authentication
//! ([`super::ClusterNode`]), and never joins again in this process.
//!
//! [ADR 0037]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0037-per-node-write-isolation.md
//! [ADR 0045]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0045-signed-handover-receipts.md

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use knotrel_cluster::{
    AuthProbe, BoxFuture, CatalogEntry, Claim, ClaimRequest, ClusterNodeId, ControlPlane,
    ControlPlaneError, ControlPlaneResult, CreateOutcome, CreatedRegistration, CutoverPosition,
    Drain, Epoch, EtcdAuth, EtcdClusterId, EtcdConfig, EtcdControlPlane, EtcdLayout2, EtcdObserver,
    GraphId, GraphPage, LeaseGrant, LeaseId, LeaseTtl, MigrationRecord, MoveRequest, NewGraph,
    NewMigration, NewMoveRequest, NodeRegistration, NodeSigningKey, PromotionRequest,
    ReplicaSetChange, Reservation, Revision, SigningKeyState, TenantId, TransferRequest, Versioned,
    WatchScope, Watcher,
};
use parking_lot::Mutex;

/// Why this node must not run on the layout etcd holds. Its message starts
/// with the setting at fault (`KNOTREL_...: `) when one setting of this node
/// is the cause, and with no setting name otherwise: the operator's action
/// or another component (etcd's own settings) is the fix. Startup shows it
/// as it is ([`crate::ServerConfig::verify_etcd_cluster`]).
#[derive(Debug, Clone, PartialEq, Eq)]
enum Refusal {
    /// etcd holds a layout this server does not know.
    UnknownLayout(u64),
    /// Layout 2 runs only with etcd authentication `password`.
    AuthMode(crate::EtcdAuthMode),
    /// Layout 2 needs a signing key, and none is configured.
    NoSigningKey,
    /// A rebuild of the catalog was started and not finished (ADR 0053).
    RebuildUnfinished,
    /// The operator has not provisioned this node.
    NotProvisioned(ClusterNodeId),
    /// More nodes than `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` allows; etcd's
    /// own `--max-txn-ops` must be raised first, so no one setting of this
    /// node is at fault.
    TooManyNodes {
        members: usize,
        limit: usize,
        max_txn_ops: usize,
    },
    /// The configured signing key is not active: unregistered (`None`),
    /// retired or revoked.
    SigningKey {
        node: ClusterNodeId,
        kid: String,
        state: Option<SigningKeyState>,
    },
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownLayout(version) => write!(
                f,
                "etcd holds control-plane layout {version}, which this server does not support \
                 (it supports layouts 1 and 2): run the server version that wrote it"
            ),
            Self::RebuildUnfinished => f.write_str(
                "etcd holds an unfinished rebuild of the catalog: run the same \
                 `knotrel-server cluster rebuild-catalog` command again to complete it",
            ),
            Self::AuthMode(mode) => write!(
                f,
                "KNOTREL_CLUSTER_ETCD_AUTH: etcd holds control-plane layout 2, which runs only \
                 with KNOTREL_CLUSTER_ETCD_AUTH=password (this node has {}): without etcd \
                 authentication it isolates nothing",
                mode.as_str()
            ),
            Self::NoSigningKey => f.write_str(
                "KNOTREL_CLUSTER_SIGNING_KEY_FILE: etcd holds control-plane layout 2, which \
                 needs this node's signing key: set KNOTREL_CLUSTER_SIGNING_KEY_FILE",
            ),
            Self::NotProvisioned(node) => write!(
                f,
                "node {node} is not provisioned in control-plane layout 2 (admin/members does \
                 not list it): provision it with the operator tool"
            ),
            Self::TooManyNodes {
                members,
                limit,
                max_txn_ops,
            } => write!(
                f,
                "control-plane layout 2 has {members} nodes, more than the {limit} that \
                 KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS={max_txn_ops} allows: raise etcd's \
                 --max-txn-ops on every member, then KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS"
            ),
            Self::SigningKey { node, kid, state } => {
                let register = format!(
                    "`knotrel-server cluster provision {node} --password-file <file> \
                     --public-key <hex>`"
                );
                let (state, fix) = match state {
                    None => (
                        "not registered",
                        format!("the operator registers its public key with {register}"),
                    ),
                    Some(state) => (
                        match state {
                            SigningKeyState::Retired => "retired",
                            SigningKeyState::Revoked => "revoked",
                            // Never refused; named for completeness.
                            _ => "active",
                        },
                        format!(
                            "a key never becomes active again: generate a new key \
                             (`knotrel-server cluster generate-key <path>`), register it \
                             ({register}) and start the node with \
                             KNOTREL_CLUSTER_SIGNING_KEY_FILE naming the new file"
                        ),
                    ),
                };
                write!(
                    f,
                    "KNOTREL_CLUSTER_SIGNING_KEY_FILE: this node's signing key {kid} \
                     (KNOTREL_CLUSTER_SIGNING_KEY_FILE) is {state}: {fix}"
                )
            }
        }
    }
}

impl From<Refusal> for ControlPlaneError {
    fn from(refusal: Refusal) -> Self {
        Self::Invalid(refusal.to_string())
    }
}

/// The layout this node runs, once selected.
enum Selected {
    /// Layout 1: shared keys, the layout of 1.5 to 1.7.
    One,
    /// Layout 2: per-node write isolation.
    Two(Arc<EtcdLayout2>),
}

/// What the metrics and the node read about the layout, lock-free.
#[derive(Debug, Default)]
pub(crate) struct LayoutState {
    /// 0 until selected, then 1 or 2.
    version: AtomicU64,
    /// The provisioned node count, last read (layout 2).
    members: AtomicUsize,
    /// The node limit of `--max-txn-ops` (layout 2).
    limit: AtomicUsize,
    /// Whether the exclusion handler was called (layout 2).
    excluded: AtomicBool,
    /// Whether the node count was at or past 80 % of the limit at the last
    /// read, so the warning is logged when it crosses.
    near: AtomicBool,
}

impl LayoutState {
    /// The selected layout version, 0 before the selection.
    pub(crate) fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    /// The node limit and the margin left under it, on layout 2.
    pub(crate) fn margin(&self) -> Option<(usize, usize)> {
        (self.version() == 2).then(|| {
            let limit = self.limit.load(Ordering::Acquire);
            let members = self.members.load(Ordering::Acquire);
            (limit, limit.saturating_sub(members))
        })
    }

    /// Records the node count read; warns when it crosses 80 % of the
    /// limit or exceeds it.
    fn members_read(&self, node: &ClusterNodeId, members: usize) {
        let limit = self.limit.load(Ordering::Acquire);
        self.members.store(members, Ordering::Release);
        let near = members * 5 >= limit * 4;
        if near && !self.near.swap(true, Ordering::AcqRel) {
            tracing::warn!(
                node = %node, members, limit,
                "layout 2 has reached 80 % of the node limit etcd's --max-txn-ops allows; \
                 raise --max-txn-ops on every etcd member, then KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS, \
                 before provisioning more nodes"
            );
        } else if !near {
            self.near.store(false, Ordering::Release);
        }
    }
}

/// A handler called once when the node is found excluded.
type ExclusionHandler = Box<dyn Fn() + Send + Sync>;

/// The control plane of a node on etcd, on the layout etcd's data has. See
/// the module documentation.
pub(crate) struct LayoutPlane {
    layout1: EtcdControlPlane,
    config: EtcdConfig,
    auth: EtcdAuth,
    mode: crate::EtcdAuthMode,
    node: ClusterNodeId,
    max_txn_ops: usize,
    key: Option<NodeSigningKey>,
    observer: Arc<dyn EtcdObserver>,
    selected: tokio::sync::OnceCell<Selected>,
    state: Arc<LayoutState>,
    on_exclusion: Mutex<Option<ExclusionHandler>>,
    /// Faults the tests inject into the write-role checks and renewals.
    #[cfg(test)]
    pub(crate) faults: TestFaults,
}

/// Faults the tests inject into a [`LayoutPlane`], on top of a real etcd:
/// write-role checks that a member holds, and renewals that get no answer.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct TestFaults {
    /// While set, every write-role check waits this long and then proves
    /// nothing, as one a member holds for the whole request timeout.
    pub(crate) probe_hangs: Mutex<Option<std::time::Duration>>,
    /// How many write-role checks started on layout 2.
    pub(crate) probes: AtomicUsize,
    /// The next this many renewals send nothing and fail after the
    /// keep-alive limit (a third of the request timeout), as one a silent
    /// member leaves unanswered.
    pub(crate) unanswered_renewals: AtomicUsize,
    /// When each renewal started, the unanswered ones included.
    pub(crate) renewals: Mutex<Vec<std::time::Instant>>,
}

#[cfg(test)]
impl TestFaults {
    /// Records a renewal; the failure it gets instead of being sent, if
    /// one is armed, after `limit`.
    async fn renewal(&self, limit: std::time::Duration) -> Option<ControlPlaneError> {
        self.renewals.lock().push(std::time::Instant::now());
        let armed = self
            .unanswered_renewals
            .try_update(Ordering::AcqRel, Ordering::Acquire, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        if !armed {
            return None;
        }
        tokio::time::sleep(limit).await;
        Some(ControlPlaneError::Unavailable(format!(
            "no answer from etcd within {} ms (injected)",
            limit.as_millis()
        )))
    }
}

impl std::fmt::Debug for LayoutPlane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LayoutPlane")
            .field("node", &self.node)
            .field("version", &self.state.version())
            .field("max_txn_ops", &self.max_txn_ops)
            .finish_non_exhaustive()
    }
}

/// The settings a [`LayoutPlane`] is built from.
pub(crate) struct LayoutSettings {
    pub(crate) config: EtcdConfig,
    pub(crate) auth: EtcdAuth,
    pub(crate) mode: crate::EtcdAuthMode,
    pub(crate) node: ClusterNodeId,
    pub(crate) max_txn_ops: usize,
    pub(crate) key: Option<NodeSigningKey>,
    pub(crate) observer: Arc<dyn EtcdObserver>,
}

impl LayoutPlane {
    /// The plane of `settings`; it opens no connection.
    ///
    /// # Errors
    ///
    /// The control plane's error when the TLS files cannot be loaded.
    pub(crate) fn new(settings: LayoutSettings) -> Result<Self, ControlPlaneError> {
        let layout1 =
            EtcdControlPlane::connect_with_auth(settings.config.clone(), settings.auth.clone())?
                .with_observer(Arc::clone(&settings.observer));
        Ok(Self {
            layout1,
            config: settings.config,
            auth: settings.auth,
            mode: settings.mode,
            node: settings.node,
            max_txn_ops: settings.max_txn_ops,
            key: settings.key,
            observer: settings.observer,
            selected: tokio::sync::OnceCell::new(),
            state: Arc::default(),
            on_exclusion: Mutex::new(None),
            #[cfg(test)]
            faults: TestFaults::default(),
        })
    }

    /// What the metrics read about the layout.
    pub(crate) fn state(&self) -> &Arc<LayoutState> {
        &self.state
    }

    /// Sets the handler called once when the node is found excluded.
    pub(crate) fn on_exclusion(&self, handler: ExclusionHandler) {
        *self.on_exclusion.lock() = Some(handler);
    }

    /// Selects the layout, at most once (a failed selection is tried
    /// again at the next request).
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] when this node must not run on the
    /// layout etcd's data has (module documentation); the transport's
    /// error when etcd cannot be read.
    pub(crate) async fn select(&self) -> ControlPlaneResult<u64> {
        let selected = self.selected().await?;
        Ok(match selected {
            Selected::One => 1,
            Selected::Two(_) => 2,
        })
    }

    async fn selected(&self) -> ControlPlaneResult<&Selected> {
        self.selected.get_or_try_init(|| self.detect()).await
    }

    async fn detect(&self) -> ControlPlaneResult<Selected> {
        let version = self.layout1.layout_version().await?;
        let selected = match version {
            1 => Selected::One,
            2 => Selected::Two(Arc::new(self.layout2().await?)),
            other => return Err(Refusal::UnknownLayout(other).into()),
        };
        self.state.version.store(version, Ordering::Release);
        tracing::info!(node = %self.node, layout = version, "control-plane layout selected");
        Ok(selected)
    }

    /// The checks of a layout-2 start, and its client.
    async fn layout2(&self) -> ControlPlaneResult<EtcdLayout2> {
        if self.mode != crate::EtcdAuthMode::Password {
            return Err(Refusal::AuthMode(self.mode).into());
        }
        let Some(key) = self.key.clone() else {
            return Err(Refusal::NoSigningKey.into());
        };
        let kid = key.kid().to_owned();
        for member in
            knotrel_cluster::probe_max_txn_ops(&self.config, &self.auth, self.max_txn_ops).await?
        {
            if member.exact {
                tracing::info!(endpoint = %member.endpoint, max_txn_ops = self.max_txn_ops, "etcd member's --max-txn-ops confirmed");
            } else {
                tracing::info!(endpoint = %member.endpoint, max_txn_ops = self.max_txn_ops, "etcd member accepts more than KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS");
            }
        }
        let etcd = EtcdControlPlane::connect_with_auth(self.config.clone(), self.auth.clone())?
            .with_observer(Arc::clone(&self.observer));
        if etcd.catalog_rebuild_unfinished().await? {
            return Err(Refusal::RebuildUnfinished.into());
        }
        let plane = EtcdLayout2::connect(etcd, key, self.max_txn_ops);
        let admission = plane.admission().await?;
        if !admission.provisioned {
            return Err(Refusal::NotProvisioned(self.node.clone()).into());
        }
        if admission.members > admission.limit {
            return Err(Refusal::TooManyNodes {
                members: admission.members,
                limit: admission.limit,
                max_txn_ops: self.max_txn_ops,
            }
            .into());
        }
        if admission.key != Some(SigningKeyState::Active) {
            return Err(Refusal::SigningKey {
                node: self.node.clone(),
                kid,
                state: admission.key,
            }
            .into());
        }
        self.state.limit.store(admission.limit, Ordering::Release);
        self.state.members_read(&self.node, admission.members);
        tracing::info!(
            node = %self.node, members = admission.members, limit = admission.limit,
            max_txn_ops = self.max_txn_ops, kid = %kid,
            "this node is admitted to control-plane layout 2"
        );
        Ok(plane)
    }

    /// The write-role check on layout 2 ([`super::ClusterNode::check_write_role`]):
    /// whether etcd still grants this node its write role, and the node
    /// count. `None` on layout 1, before the selection, or when etcd did not
    /// answer.
    pub(crate) async fn check(&self) -> Option<knotrel_cluster::WriteRoleCheck> {
        let Some(Selected::Two(plane)) = self.selected.get() else {
            return None;
        };
        #[cfg(test)]
        {
            self.faults.probes.fetch_add(1, Ordering::AcqRel);
            let hang = *self.faults.probe_hangs.lock();
            if let Some(hang) = hang {
                tokio::time::sleep(hang).await;
                return None;
            }
        }
        let check = plane.check_write_role().await.ok()?;
        if let Some(members) = check.members {
            self.state.members_read(&self.node, members);
        }
        self.observe(plane);
        Some(check)
    }

    /// Calls the exclusion handler once the layout-2 client is excluded.
    fn observe(&self, plane: &EtcdLayout2) {
        if plane.is_excluded()
            && !self.state.excluded.swap(true, Ordering::AcqRel)
            && let Some(handler) = self.on_exclusion.lock().as_ref()
        {
            handler();
        }
    }
}

/// Delegates trait methods to the selected layout's plane.
macro_rules! delegate {
    ($( fn $name:ident(&self $(, $arg:ident : $ty:ty)*) -> $ret:ty; )*) => {
        $(
            fn $name(&self $(, $arg: $ty)*) -> BoxFuture<'_, ControlPlaneResult<$ret>> {
                Box::pin(async move {
                    match self.selected().await? {
                        Selected::One => self.layout1.$name($($arg),*).await,
                        Selected::Two(plane) => {
                            let result = plane.$name($($arg),*).await;
                            self.observe(plane);
                            result
                        }
                    }
                })
            }
        )*
    };
}

impl ControlPlane for LayoutPlane {
    // The same on both layouts, and needed before the selection (the
    // authentication and etcd-cluster checks of the start).
    fn current_revision(&self) -> BoxFuture<'_, ControlPlaneResult<Revision>> {
        self.layout1.current_revision()
    }

    fn cluster_id(&self) -> BoxFuture<'_, ControlPlaneResult<EtcdClusterId>> {
        self.layout1.cluster_id()
    }

    fn probe_auth(&self) -> BoxFuture<'_, ControlPlaneResult<AuthProbe>> {
        self.layout1.probe_auth()
    }

    fn keep_alive(&self, lease: LeaseId) -> BoxFuture<'_, ControlPlaneResult<LeaseTtl>> {
        Box::pin(async move {
            #[cfg(test)]
            if let Some(lost) = self.faults.renewal(self.config.request_timeout / 3).await {
                return Err(lost);
            }
            match self.selected().await? {
                Selected::One => self.layout1.keep_alive(lease).await,
                Selected::Two(plane) => {
                    let result = plane.keep_alive(lease).await;
                    self.observe(plane);
                    result
                }
            }
        })
    }

    delegate! {
        fn grant_lease(&self, ttl: LeaseTtl) -> LeaseGrant;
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
        fn begin_migration(&self, request: NewMigration) -> Versioned<MigrationRecord>;
        fn enter_cutover(&self, graph: GraphId, expected: Revision, position: CutoverPosition) -> Versioned<MigrationRecord>;
        fn commit_migration(&self, graph: GraphId, expected: Revision) -> Versioned<MigrationRecord>;
        fn abort_migration(&self, graph: GraphId, expected: Revision) -> Versioned<MigrationRecord>;
        fn clear_migration(&self, graph: GraphId, expected: Revision) -> ();
        fn migration(&self, graph: GraphId) -> Option<Versioned<MigrationRecord>>;
        fn verify_transfer(&self, request: TransferRequest) -> Versioned<MigrationRecord>;
        fn sign_transfer_step(&self, statement: knotrel_cluster::TransferStepStatement) -> knotrel_cluster::TransferStepSignature;
        fn verify_transfer_step(&self, statement: knotrel_cluster::TransferStepStatement, signature: knotrel_cluster::TransferStepSignature) -> ();
        fn watch(&self, scope: WatchScope, after: Revision) -> Box<dyn Watcher>;
    }
}

#[cfg(test)]
mod tests {
    /// Each refusal names the setting at fault, or none, and never the
    /// endpoints, which are not the cause.
    #[test]
    fn each_refusal_names_the_setting_at_fault_or_none() {
        let node = ClusterNodeId::new("n2").unwrap();
        let kid = "0802".to_owned();
        let cases = [
            (Refusal::UnknownLayout(3), None),
            (
                Refusal::AuthMode(crate::EtcdAuthMode::None),
                Some("KNOTREL_CLUSTER_ETCD_AUTH"),
            ),
            (
                Refusal::NoSigningKey,
                Some("KNOTREL_CLUSTER_SIGNING_KEY_FILE"),
            ),
            (Refusal::NotProvisioned(node.clone()), None),
            (
                Refusal::TooManyNodes {
                    members: 21,
                    limit: 20,
                    max_txn_ops: 64,
                },
                None,
            ),
            (
                Refusal::SigningKey {
                    node: node.clone(),
                    kid: kid.clone(),
                    state: None,
                },
                Some("KNOTREL_CLUSTER_SIGNING_KEY_FILE"),
            ),
            (
                Refusal::SigningKey {
                    node: node.clone(),
                    kid: kid.clone(),
                    state: Some(SigningKeyState::Retired),
                },
                Some("KNOTREL_CLUSTER_SIGNING_KEY_FILE"),
            ),
            (
                Refusal::SigningKey {
                    node,
                    kid,
                    state: Some(SigningKeyState::Revoked),
                },
                Some("KNOTREL_CLUSTER_SIGNING_KEY_FILE"),
            ),
        ];
        for (refusal, setting) in cases {
            let message = refusal.to_string();
            assert!(
                !message.contains("KNOTREL_CLUSTER_ETCD_ENDPOINTS"),
                "{message}"
            );
            match setting {
                Some(setting) => {
                    assert!(message.starts_with(&format!("{setting}: ")), "{message}");
                }
                None => assert!(!message.starts_with("KNOTREL_"), "{message}"),
            }
            assert_eq!(
                ControlPlaneError::from(refusal),
                ControlPlaneError::Invalid(message)
            );
        }
        let key = Refusal::SigningKey {
            node: ClusterNodeId::new("n2").unwrap(),
            kid: "0802".into(),
            state: None,
        }
        .to_string();
        assert!(
            key.contains("0802 (KNOTREL_CLUSTER_SIGNING_KEY_FILE) is not registered"),
            "{key}"
        );
        assert!(key.contains("cluster provision n2"), "{key}");
    }

    use super::*;

    const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/internal-tls");

    fn node() -> ClusterNodeId {
        ClusterNodeId::new("n1").unwrap()
    }

    /// A plane on an etcd endpoint that refuses connections.
    fn unreachable(mode: crate::EtcdAuthMode, key: Option<NodeSigningKey>) -> LayoutPlane {
        let file = |name: &str| format!("{FIXTURES}/{name}.pem");
        let mut config = EtcdConfig::new(
            vec!["https://127.0.0.1:1".to_owned()],
            file("ca"),
            file("n1"),
            file("n1-key"),
        );
        config.request_timeout = std::time::Duration::from_millis(500);
        LayoutPlane::new(LayoutSettings {
            config,
            auth: EtcdAuth::none(),
            mode,
            node: node(),
            max_txn_ops: 128,
            key,
            observer: Arc::new(crate::cluster::telemetry::ClusterTelemetry::new()),
        })
        .expect("the fixture files load")
    }

    #[test]
    fn the_node_count_warns_once_when_it_crosses_80_percent() {
        let state = LayoutState::default();
        assert_eq!(state.margin(), None);
        state.limit.store(41, Ordering::Release);
        state.version.store(2, Ordering::Release);
        state.members_read(&node(), 10);
        assert_eq!(state.margin(), Some((41, 31)));
        assert!(!state.near.load(Ordering::Acquire));
        state.members_read(&node(), 33);
        assert!(state.near.load(Ordering::Acquire));
        state.members_read(&node(), 41);
        assert_eq!(state.margin(), Some((41, 0)));
        state.members_read(&node(), 20);
        assert!(!state.near.load(Ordering::Acquire));
        // More than the limit (a lowered setting) leaves no margin.
        state.members_read(&node(), 50);
        assert_eq!(state.margin(), Some((41, 0)));
        state.version.store(1, Ordering::Release);
        assert_eq!(state.margin(), None);
    }

    #[tokio::test]
    async fn nothing_is_selected_while_etcd_cannot_be_read() {
        let plane = unreachable(crate::EtcdAuthMode::Password, None);
        let called = Arc::new(AtomicBool::new(false));
        let seen = Arc::clone(&called);
        plane.on_exclusion(Box::new(move || seen.store(true, Ordering::Release)));
        let selected = plane.select().await;
        assert!(
            !matches!(selected, Err(ControlPlaneError::Invalid(_)) | Ok(_)),
            "{selected:?}"
        );
        assert_eq!(plane.state().version(), 0);
        // Every delegated request needs the selection, and fails with it.
        assert!(plane.nodes().await.is_err());
        assert!(plane.graph(GraphId::new("g").unwrap()).await.is_err());
        // The checks of the maintenance step run only on layout 2.
        assert!(plane.check().await.is_none());
        assert!(!called.load(Ordering::Acquire));
        assert!(format!("{plane:?}").contains("version: 0"));
    }

    #[tokio::test]
    async fn requests_needed_before_the_selection_go_to_layout_one() {
        let plane = unreachable(crate::EtcdAuthMode::None, None);
        // Not answered, but sent without selecting.
        assert!(plane.current_revision().await.is_err());
        assert!(plane.cluster_id().await.is_err());
        let _ = plane.probe_auth().await;
        assert_eq!(plane.state().version(), 0);
    }
}
