//! Nodes on a real etcd, for the fault-injection tests that run against
//! one (see `tests/etcd_faults.rs` for the settings they read).

use std::time::{SystemTime, UNIX_EPOCH};

use knotrel_cluster::{
    ClaimRequest, ClusterNodeId, ControlPlane, Epoch, EtcdConfig, EtcdControlPlane, GraphId,
    LeaseId, LeaseTtl, NewGraph, NodeRegistration, ReservationRequest, Room, TenantId,
};

fn setting(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// The etcd settings, or `None` when none is configured (the test then
/// returns at once). With `KNOTREL_TEST_ETCD_REQUIRED` set, a missing
/// setting fails the test instead.
fn settings() -> Option<EtcdConfig> {
    let settings = [
        "KNOTREL_TEST_ETCD_ENDPOINTS",
        "KNOTREL_TEST_ETCD_CA",
        "KNOTREL_TEST_ETCD_CERT",
        "KNOTREL_TEST_ETCD_KEY",
    ]
    .map(setting);
    let configured = settings.iter().all(Option::is_some);
    let required = setting("KNOTREL_TEST_ETCD_REQUIRED").is_some();
    assert!(
        configured || !required,
        "KNOTREL_TEST_ETCD_REQUIRED is set but the etcd settings are missing"
    );
    let [endpoints, ca, cert, key] = settings;
    Some(EtcdConfig::new(
        endpoints?.split(',').map(str::to_owned).collect(),
        ca?,
        cert?,
        key?,
    ))
}

/// The connections of one test, all under a key prefix of its own.
pub struct Etcd {
    config: EtcdConfig,
}

impl Etcd {
    /// The test's etcd, or `None` when none is configured.
    pub fn new(test: &str) -> Option<Self> {
        let mut config = settings()?;
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        config.prefix = format!("/knotrel-test/{test}-{nanos}/");
        Some(Self { config })
    }

    /// A new connection (a node's own link to the control plane).
    pub fn connect(&self) -> EtcdControlPlane {
        EtcdControlPlane::connect(self.config.clone()).expect("valid etcd settings")
    }

    /// The configured endpoints, first one first.
    pub fn endpoints(&self) -> &[String] {
        &self.config.endpoints
    }

    /// A new connection to `endpoints` with request timeout `timeout`,
    /// under this test's prefix: for example through a proxy that loses
    /// answers.
    pub fn connect_to(
        &self,
        endpoints: Vec<String>,
        timeout: std::time::Duration,
    ) -> EtcdControlPlane {
        let mut config = self.config.clone();
        config.endpoints = endpoints;
        config.request_timeout = timeout;
        EtcdControlPlane::connect(config).expect("valid etcd settings")
    }

    /// A connection to an endpoint where nothing listens: every request
    /// fails without reaching etcd, as across a partition.
    pub fn unreachable(&self) -> EtcdControlPlane {
        let mut config = self.config.clone();
        config.endpoints = vec!["https://127.0.0.1:9".into()];
        config.request_timeout = std::time::Duration::from_millis(500);
        EtcdControlPlane::connect(config).expect("valid etcd settings")
    }
}

/// A node on etcd: its connection, identifier and lease.
pub struct EtcdNode {
    pub cp: EtcdControlPlane,
    pub id: ClusterNodeId,
    pub lease: LeaseId,
}

impl EtcdNode {
    /// Node `name`, registered under a new lease of `ttl` seconds.
    pub async fn join(etcd: &Etcd, name: &str, ttl: u64) -> Self {
        let cp = etcd.connect();
        let id = ClusterNodeId::new(name).unwrap();
        let lease = register(&cp, &id, ttl).await;
        Self { cp, id, lease }
    }

    /// Registers again under a new lease, as after a restart.
    pub async fn rejoin(&mut self, ttl: u64) {
        self.lease = register(&self.cp, &self.id, ttl).await;
    }

    /// The claim request of this node at `expected`.
    pub fn claim_request(&self, graph: &GraphId, expected: u64) -> ClaimRequest {
        ClaimRequest {
            graph: graph.clone(),
            node: self.id.clone(),
            lease: self.lease,
            expected_epoch: Epoch::new(expected),
        }
    }

    /// Creates `graph`, claims it at epoch 1 and activates it.
    pub async fn create(&self, graph: &GraphId) {
        let registration = self.cp.node(self.id.clone()).await.unwrap().unwrap();
        self.cp
            .create_graph(NewGraph {
                graph: graph.clone(),
                tenant: TenantId::named("acme").unwrap(),
                record: "{}".into(),
                owner: self.id.clone(),
                creation: None,
                tenant_max_graphs: None,
                reservation: ReservationRequest {
                    bytes: 1,
                    registration: registration.revision,
                    room: Room::UNBOUNDED,
                },
                replica_set: None,
                now_ms: 0,
            })
            .await
            .unwrap();
        let claim = self.cp.claim(self.claim_request(graph, 0)).await.unwrap();
        assert_eq!(claim.value.epoch, Epoch::new(1));
        self.cp
            .activate_graph(graph.clone(), self.id.clone(), Epoch::new(1))
            .await
            .unwrap();
    }
}

async fn register(cp: &EtcdControlPlane, id: &ClusterNodeId, ttl: u64) -> LeaseId {
    let lease = cp
        .grant_lease(LeaseTtl::from_secs(ttl).unwrap())
        .await
        .unwrap()
        .lease;
    cp.register_node(NodeRegistration {
        node: id.clone(),
        lease,
        client_url: format!("https://{id}.example"),
        internal_url: format!("http://{id}.internal"),
        advertised: String::new(),
    })
    .await
    .unwrap();
    lease
}
