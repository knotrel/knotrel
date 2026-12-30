//! Startup-only configuration loading and validation.

use crate::auth::{AuditLevel, Authentication, GatewayIdentity, PeerRange, RateLimit};
use crate::listener_tls::ListenerTls;
use knotrel_cluster::{ClusterNodeId, MAX_URL_BYTES};
use knotrel_core::{EngineConfig, GraphLimits};
use knotrel_runtime::TenantQuotas;
use std::{
    collections::BTreeMap, error::Error, ffi::OsString, fmt, net::SocketAddr, time::Duration,
};

/// Operating mode of the Knotrel server.
///
/// `KNOTREL_MODE=durable` (experimental, new in 1.4) is not a variant: it
/// maps to [`ServerMode::Standalone`] with
/// [`ServerConfig::durable_default_graph`] set, since this enum is frozen
/// exhaustive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ServerMode {
    /// Standalone in-memory mode without external feeder synchronization.
    #[default]
    Standalone,
    /// Integration mode where an authoritative external feeder coordinates synchronization.
    SourceManaged,
}

impl ServerMode {
    /// Returns the stable external label for this operating mode.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Standalone => "standalone",
            Self::SourceManaged => "source_managed",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Setting {
    Address,
    Engine,
    MaxPendingJobs,
    MaxNodes,
    MaxEdges,
    AllowNonLoopback,
    MaxConnections,
    HeaderReadTimeoutMs,
    RequestTimeoutMs,
    ShutdownTimeoutMs,
    ImportStallTimeoutMs,
    Mode,
    MaxImportBodyBytes,
    DedupWindowSize,
    MetricsEnabled,
    TopologyLifecycle,
    Inspection,
    FeederReservedJobs,
    MaxConcurrentQueries,
    Auth,
    AuthTrustedPeers,
    TenantMaxGraphs,
    TenantMaxPendingJobs,
    TenantMaxExecutingJobs,
    SnapshotDir,
    DataDir,
    MaxGraphs,
    WalCheckpointBytes,
    RateLimit,
    RateLimitBurst,
    Audit,
    MemoryBudget,
    TenantMemoryBudget,
    GraphMemoryBudget,
    MaxConcurrentLoads,
    MaxQueuedLoads,
    ResidencyCooldownMs,
    MemoryHighWatermark,
    MemoryLowWatermark,
    BackupDir,
    BackupStallTimeoutMs,
    StorageFormatUpgrade,
    Cluster,
    ClusterNodeId,
    ClusterAdvertiseUrl,
    ClusterInternalListen,
    ClusterInternalAdvertiseUrl,
    ClusterEtcdEndpoints,
    ClusterEtcdCaFile,
    ClusterEtcdCertFile,
    ClusterEtcdKeyFile,
    ClusterEtcdAuth,
    ClusterEtcdPasswordFile,
    ClusterEtcdMaxTxnOps,
    ClusterSigningKeyFile,
    ClusterCutoverTimeoutMs,
    ClusterTenantMaxGraphs,
    ClusterAntiAffinity,
    ClusterReplicaLagTimeoutMs,
    ClusterReplicaMaxLagRecords,
    ClusterReplicaMaxLagBytes,
    ClusterReplicaMaxLagMs,
    ClusterReplicaMaxRetainedBytes,
    ClusterZone,
    ClusterReplicaZones,
    ClusterMaxReplicas,
    ClusterInternalTls,
    ClusterInternalCaFile,
    ClusterInternalCertFile,
    ClusterInternalKeyFile,
    Tls,
    TlsCertFile,
    TlsKeyFile,
    TlsClientCaFile,
    AuthCertificateMapFile,
}

impl Setting {
    const ALL: [Self; 75] = [
        Self::Address,
        Self::Engine,
        Self::MaxPendingJobs,
        Self::MaxNodes,
        Self::MaxEdges,
        Self::AllowNonLoopback,
        Self::MaxConnections,
        Self::HeaderReadTimeoutMs,
        Self::RequestTimeoutMs,
        Self::ShutdownTimeoutMs,
        Self::ImportStallTimeoutMs,
        Self::Mode,
        Self::MaxImportBodyBytes,
        Self::DedupWindowSize,
        Self::MetricsEnabled,
        Self::TopologyLifecycle,
        Self::Inspection,
        Self::FeederReservedJobs,
        Self::MaxConcurrentQueries,
        Self::Auth,
        Self::AuthTrustedPeers,
        Self::TenantMaxGraphs,
        Self::TenantMaxPendingJobs,
        Self::TenantMaxExecutingJobs,
        Self::SnapshotDir,
        Self::DataDir,
        Self::MaxGraphs,
        Self::WalCheckpointBytes,
        Self::RateLimit,
        Self::RateLimitBurst,
        Self::Audit,
        Self::MemoryBudget,
        Self::TenantMemoryBudget,
        Self::GraphMemoryBudget,
        Self::MaxConcurrentLoads,
        Self::MaxQueuedLoads,
        Self::ResidencyCooldownMs,
        Self::MemoryHighWatermark,
        Self::MemoryLowWatermark,
        Self::BackupDir,
        Self::BackupStallTimeoutMs,
        Self::StorageFormatUpgrade,
        Self::Cluster,
        Self::ClusterNodeId,
        Self::ClusterAdvertiseUrl,
        Self::ClusterInternalListen,
        Self::ClusterInternalAdvertiseUrl,
        Self::ClusterEtcdEndpoints,
        Self::ClusterEtcdCaFile,
        Self::ClusterEtcdCertFile,
        Self::ClusterEtcdKeyFile,
        Self::ClusterEtcdAuth,
        Self::ClusterEtcdPasswordFile,
        Self::ClusterEtcdMaxTxnOps,
        Self::ClusterSigningKeyFile,
        Self::ClusterCutoverTimeoutMs,
        Self::ClusterTenantMaxGraphs,
        Self::ClusterAntiAffinity,
        Self::ClusterReplicaLagTimeoutMs,
        Self::ClusterReplicaMaxLagRecords,
        Self::ClusterReplicaMaxLagBytes,
        Self::ClusterReplicaMaxLagMs,
        Self::ClusterReplicaMaxRetainedBytes,
        Self::ClusterZone,
        Self::ClusterReplicaZones,
        Self::ClusterMaxReplicas,
        Self::ClusterInternalTls,
        Self::ClusterInternalCaFile,
        Self::ClusterInternalCertFile,
        Self::ClusterInternalKeyFile,
        Self::Tls,
        Self::TlsCertFile,
        Self::TlsKeyFile,
        Self::TlsClientCaFile,
        Self::AuthCertificateMapFile,
    ];

    const fn as_str(self) -> &'static str {
        match self {
            Self::Address => "KNOTREL_ADDR",
            Self::Engine => "KNOTREL_ENGINE",
            Self::MaxPendingJobs => "KNOTREL_MAX_PENDING_JOBS",
            Self::MaxNodes => "KNOTREL_MAX_NODES",
            Self::MaxEdges => "KNOTREL_MAX_EDGES",
            Self::AllowNonLoopback => "KNOTREL_ALLOW_NON_LOOPBACK",
            Self::MaxConnections => "KNOTREL_MAX_CONNECTIONS",
            Self::HeaderReadTimeoutMs => "KNOTREL_HEADER_READ_TIMEOUT_MS",
            Self::RequestTimeoutMs => "KNOTREL_REQUEST_TIMEOUT_MS",
            Self::ShutdownTimeoutMs => "KNOTREL_SHUTDOWN_TIMEOUT_MS",
            Self::ImportStallTimeoutMs => "KNOTREL_IMPORT_STALL_TIMEOUT_MS",
            Self::Mode => "KNOTREL_MODE",
            Self::MaxImportBodyBytes => "KNOTREL_MAX_IMPORT_BODY_BYTES",
            Self::DedupWindowSize => "KNOTREL_DEDUP_WINDOW_SIZE",
            Self::MetricsEnabled => "KNOTREL_METRICS_ENABLED",
            Self::TopologyLifecycle => "KNOTREL_TOPOLOGY_LIFECYCLE",
            Self::Inspection => "KNOTREL_INSPECTION",
            Self::FeederReservedJobs => "KNOTREL_FEEDER_RESERVED_JOBS",
            Self::MaxConcurrentQueries => "KNOTREL_MAX_CONCURRENT_QUERIES",
            Self::Auth => "KNOTREL_AUTH",
            Self::AuthTrustedPeers => "KNOTREL_AUTH_TRUSTED_PEERS",
            Self::TenantMaxGraphs => "KNOTREL_TENANT_MAX_GRAPHS",
            Self::TenantMaxPendingJobs => "KNOTREL_TENANT_MAX_PENDING_JOBS",
            Self::TenantMaxExecutingJobs => "KNOTREL_TENANT_MAX_EXECUTING_JOBS",
            Self::SnapshotDir => "KNOTREL_SNAPSHOT_DIR",
            Self::DataDir => "KNOTREL_DATA_DIR",
            Self::MaxGraphs => "KNOTREL_MAX_GRAPHS",
            Self::WalCheckpointBytes => "KNOTREL_WAL_CHECKPOINT_BYTES",
            Self::RateLimit => "KNOTREL_RATE_LIMIT",
            Self::RateLimitBurst => "KNOTREL_RATE_LIMIT_BURST",
            Self::Audit => "KNOTREL_AUDIT",
            Self::MemoryBudget => "KNOTREL_MEMORY_BUDGET",
            Self::TenantMemoryBudget => "KNOTREL_TENANT_MEMORY_BUDGET",
            Self::GraphMemoryBudget => "KNOTREL_GRAPH_MEMORY_BUDGET",
            Self::MaxConcurrentLoads => "KNOTREL_MAX_CONCURRENT_LOADS",
            Self::MaxQueuedLoads => "KNOTREL_MAX_QUEUED_LOADS",
            Self::ResidencyCooldownMs => "KNOTREL_RESIDENCY_COOLDOWN_MS",
            Self::MemoryHighWatermark => "KNOTREL_MEMORY_HIGH_WATERMARK",
            Self::MemoryLowWatermark => "KNOTREL_MEMORY_LOW_WATERMARK",
            Self::BackupDir => "KNOTREL_BACKUP_DIR",
            Self::BackupStallTimeoutMs => "KNOTREL_BACKUP_STALL_TIMEOUT_MS",
            Self::StorageFormatUpgrade => "KNOTREL_STORAGE_FORMAT_UPGRADE",
            Self::Cluster => "KNOTREL_CLUSTER",
            Self::ClusterNodeId => "KNOTREL_CLUSTER_NODE_ID",
            Self::ClusterAdvertiseUrl => "KNOTREL_CLUSTER_ADVERTISE_URL",
            Self::ClusterInternalListen => "KNOTREL_CLUSTER_INTERNAL_LISTEN",
            Self::ClusterInternalAdvertiseUrl => "KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL",
            Self::ClusterEtcdEndpoints => "KNOTREL_CLUSTER_ETCD_ENDPOINTS",
            Self::ClusterEtcdCaFile => "KNOTREL_CLUSTER_ETCD_CA_FILE",
            Self::ClusterEtcdCertFile => "KNOTREL_CLUSTER_ETCD_CERT_FILE",
            Self::ClusterEtcdKeyFile => "KNOTREL_CLUSTER_ETCD_KEY_FILE",
            Self::ClusterEtcdAuth => "KNOTREL_CLUSTER_ETCD_AUTH",
            Self::ClusterEtcdPasswordFile => "KNOTREL_CLUSTER_ETCD_PASSWORD_FILE",
            Self::ClusterEtcdMaxTxnOps => "KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS",
            Self::ClusterSigningKeyFile => "KNOTREL_CLUSTER_SIGNING_KEY_FILE",
            Self::ClusterCutoverTimeoutMs => "KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS",
            Self::ClusterTenantMaxGraphs => "KNOTREL_CLUSTER_TENANT_MAX_GRAPHS",
            Self::ClusterAntiAffinity => "KNOTREL_CLUSTER_ANTI_AFFINITY",
            Self::ClusterReplicaLagTimeoutMs => "KNOTREL_CLUSTER_REPLICA_LAG_TIMEOUT_MS",
            Self::ClusterReplicaMaxLagRecords => "KNOTREL_CLUSTER_REPLICA_MAX_LAG_RECORDS",
            Self::ClusterReplicaMaxLagBytes => "KNOTREL_CLUSTER_REPLICA_MAX_LAG_BYTES",
            Self::ClusterReplicaMaxLagMs => "KNOTREL_CLUSTER_REPLICA_MAX_LAG_MS",
            Self::ClusterReplicaMaxRetainedBytes => "KNOTREL_CLUSTER_REPLICA_MAX_RETAINED_BYTES",
            Self::ClusterZone => "KNOTREL_CLUSTER_ZONE",
            Self::ClusterReplicaZones => "KNOTREL_CLUSTER_REPLICA_ZONES",
            Self::ClusterMaxReplicas => "KNOTREL_CLUSTER_MAX_REPLICAS",
            Self::ClusterInternalTls => "KNOTREL_CLUSTER_INTERNAL_TLS",
            Self::ClusterInternalCaFile => "KNOTREL_CLUSTER_INTERNAL_CA_FILE",
            Self::ClusterInternalCertFile => "KNOTREL_CLUSTER_INTERNAL_CERT_FILE",
            Self::ClusterInternalKeyFile => "KNOTREL_CLUSTER_INTERNAL_KEY_FILE",
            Self::Tls => "KNOTREL_TLS",
            Self::TlsCertFile => "KNOTREL_TLS_CERT_FILE",
            Self::TlsKeyFile => "KNOTREL_TLS_KEY_FILE",
            Self::TlsClientCaFile => "KNOTREL_TLS_CLIENT_CA_FILE",
            Self::AuthCertificateMapFile => "KNOTREL_AUTH_CERTIFICATE_MAP_FILE",
        }
    }

    fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|setting| setting.as_str() == name)
    }
}

impl fmt::Display for Setting {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Validated standalone server settings.
///
/// The environment is read only by [`Self::from_env`]. Embedded callers can use
/// [`Self::new`]. Settings are fixed when the router is constructed; the address
/// is used by the standalone executable, not by the router itself.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    address: SocketAddr,
    engine: EngineConfig,
    max_pending_jobs: usize,
    graph_limits: GraphLimits,
    max_connections: usize,
    header_read_timeout: Duration,
    request_timeout: Duration,
    shutdown_timeout: Duration,
    import_stall_timeout: Duration,
    mode: ServerMode,
    max_import_body_bytes: usize,
    dedup_window_size: usize,
    metrics_enabled: bool,
    topology_lifecycle: bool,
    inspection: bool,
    feeder_reserved_jobs: usize,
    max_concurrent_queries: Option<usize>,
    authentication: Authentication,
    tenant_quotas: TenantQuotas,
    snapshots: Option<std::sync::Arc<crate::snapshot::SnapshotDir>>,
    max_graphs: u64,
    wal_checkpoint_bytes: u64,
    durable_default_graph: bool,
    persistence: Option<crate::persistence::SharedPersistence>,
    memory: MemorySettings,
    backup_share: Option<crate::backup::Share>,
    backup_stall_timeout: Duration,
    storage_format_upgrade: bool,
    cluster: Option<ClusterSettings>,
    listener_tls: Option<std::sync::Arc<ListenerTls>>,
}

/// The memory budgets and residency settings (experimental, new in 1.4,
/// ADR 0020 and ADR 0023): budgets, if any, and how loads and eviction
/// behave. Off while `global` is `None`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MemorySettings {
    global: Option<u64>,
    tenant: Option<u64>,
    graph: Option<u64>,
    max_concurrent_loads: usize,
    max_queued_loads: usize,
    cooldown: Duration,
    high_watermark: u8,
    low_watermark: u8,
    /// Added to every graph load (test instrumentation, `test-support`).
    load_delay: Duration,
}

impl Default for MemorySettings {
    fn default() -> Self {
        Self {
            global: None,
            tenant: None,
            graph: None,
            max_concurrent_loads: ServerConfig::DEFAULT_MAX_CONCURRENT_LOADS,
            max_queued_loads: ServerConfig::DEFAULT_MAX_QUEUED_LOADS,
            cooldown: ServerConfig::DEFAULT_RESIDENCY_COOLDOWN,
            high_watermark: ServerConfig::DEFAULT_MEMORY_HIGH_WATERMARK,
            low_watermark: ServerConfig::DEFAULT_MEMORY_LOW_WATERMARK,
            load_delay: Duration::ZERO,
        }
    }
}

/// A malformed or unsupported startup setting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError(pub(crate) String);

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl Error for ConfigError {}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            address: Self::DEFAULT_ADDRESS,
            engine: EngineConfig::default(),
            max_pending_jobs: Self::DEFAULT_MAX_PENDING_JOBS,
            graph_limits: Self::DEFAULT_GRAPH_LIMITS,
            max_connections: Self::DEFAULT_MAX_CONNECTIONS,
            header_read_timeout: Self::DEFAULT_HEADER_READ_TIMEOUT,
            request_timeout: Self::DEFAULT_REQUEST_TIMEOUT,
            shutdown_timeout: Self::DEFAULT_SHUTDOWN_TIMEOUT,
            import_stall_timeout: Self::DEFAULT_IMPORT_STALL_TIMEOUT,
            mode: ServerMode::default(),
            max_import_body_bytes: Self::DEFAULT_MAX_IMPORT_BODY_BYTES,
            dedup_window_size: Self::DEFAULT_DEDUP_WINDOW_SIZE,
            metrics_enabled: false,
            topology_lifecycle: false,
            inspection: false,
            feeder_reserved_jobs: Self::DEFAULT_FEEDER_RESERVED_JOBS,
            max_concurrent_queries: None,
            authentication: Authentication::none(),
            tenant_quotas: TenantQuotas::default(),
            snapshots: None,
            max_graphs: Self::DEFAULT_MAX_GRAPHS,
            wal_checkpoint_bytes: Self::DEFAULT_WAL_CHECKPOINT_BYTES,
            durable_default_graph: false,
            persistence: None,
            memory: MemorySettings::default(),
            backup_share: None,
            backup_stall_timeout: Self::DEFAULT_BACKUP_STALL_TIMEOUT,
            storage_format_upgrade: false,
            cluster: None,
            listener_tls: None,
        }
    }
}

/// Prefix of the variables owned by the operational console container; the
/// server never defines a setting under it and ignores every such name.
const CONSOLE_VARIABLE_PREFIX: &str = "KNOTREL_CONSOLE_";

/// The console's deprecated variable names (aliases of
/// `KNOTREL_CONSOLE_UPSTREAM` and `KNOTREL_CONSOLE_UPSTREAM_TIMEOUT`, kept for
/// the 1.x series), also console-owned and ignored by the server.
const CONSOLE_LEGACY_VARIABLES: [&str; 2] = ["KNOTREL_UPSTREAM", "KNOTREL_UPSTREAM_TIMEOUT"];

/// Whether `name` belongs to the console's reserved namespace.
fn is_console_variable(name: &str) -> bool {
    name.starts_with(CONSOLE_VARIABLE_PREFIX) || CONSOLE_LEGACY_VARIABLES.contains(&name)
}

impl ServerConfig {
    /// Default loopback listener address.
    pub const DEFAULT_ADDRESS: SocketAddr =
        SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 8080);
    /// Default maximum number of admitted queued plus running graph jobs.
    pub const DEFAULT_MAX_PENDING_JOBS: usize = 32;
    /// Default process-wide maximum number of persisted graphs
    /// (`KNOTREL_MAX_GRAPHS`, experimental, new in 1.4).
    pub const DEFAULT_MAX_GRAPHS: u64 = 10_000;
    /// Largest accepted `KNOTREL_MAX_GRAPHS`: the catalog of that many graphs
    /// with every descriptive field at its bound stays under the catalog
    /// file's size limit.
    pub const MAX_GRAPHS_LIMIT: u64 = 10_000;
    /// Default log bytes, written since the newest checkpoint of a durable
    /// graph, after which an automatic checkpoint is taken
    /// (`KNOTREL_WAL_CHECKPOINT_BYTES`, experimental, new in 1.4): 64 MiB.
    pub const DEFAULT_WAL_CHECKPOINT_BYTES: u64 = 64 * 1024 * 1024;
    /// Smallest accepted nonzero `KNOTREL_WAL_CHECKPOINT_BYTES`: 1 MiB.
    pub const MIN_WAL_CHECKPOINT_BYTES: u64 = 1024 * 1024;
    /// Largest accepted `KNOTREL_WAL_CHECKPOINT_BYTES`: 1 TiB.
    pub const MAX_WAL_CHECKPOINT_BYTES: u64 = 1024 * 1024 * 1024 * 1024;
    /// Default number of graph loads running at once
    /// (`KNOTREL_MAX_CONCURRENT_LOADS`, experimental, new in 1.4).
    pub const DEFAULT_MAX_CONCURRENT_LOADS: usize = 2;
    /// Largest accepted `KNOTREL_MAX_CONCURRENT_LOADS`.
    pub const MAX_CONCURRENT_LOADS_LIMIT: usize = 64;
    /// Default number of graph loads that may wait for room or a load slot
    /// (`KNOTREL_MAX_QUEUED_LOADS`, experimental, new in 1.4).
    pub const DEFAULT_MAX_QUEUED_LOADS: usize = 64;
    /// Largest accepted `KNOTREL_MAX_QUEUED_LOADS`.
    pub const MAX_QUEUED_LOADS_LIMIT: usize = 4096;
    /// Default time after a load during which a graph is not evicted, except
    /// as a last resort (`KNOTREL_RESIDENCY_COOLDOWN_MS`, experimental, new
    /// in 1.4): 30 s.
    pub const DEFAULT_RESIDENCY_COOLDOWN: Duration = Duration::from_secs(30);
    /// Default high watermark of background eviction, in percent of the
    /// global memory budget (`KNOTREL_MEMORY_HIGH_WATERMARK`, experimental,
    /// new in 1.4).
    pub const DEFAULT_MEMORY_HIGH_WATERMARK: u8 = 90;
    /// Default low watermark of background eviction, in percent of the
    /// global memory budget (`KNOTREL_MEMORY_LOW_WATERMARK`, experimental,
    /// new in 1.4).
    pub const DEFAULT_MEMORY_LOW_WATERMARK: u8 = 80;
    /// Default ceiling on registered vertices for configured servers.
    pub const DEFAULT_MAX_NODES: usize = 100_000;
    /// Default ceiling on live edges for configured servers.
    pub const DEFAULT_MAX_EDGES: usize = 500_000;
    /// Default ceiling on simultaneously open client connections.
    pub const DEFAULT_MAX_CONNECTIONS: usize = 1024;
    /// Largest accepted connection ceiling.
    pub const MAX_CONNECTIONS_LIMIT: usize = 1_000_000;
    /// Default maximum payload size for graph import (64 MiB).
    pub const DEFAULT_MAX_IMPORT_BODY_BYTES: usize = 64 * 1024 * 1024;
    /// Largest accepted import payload ceiling (512 MiB).
    pub const MAX_IMPORT_BODY_LIMIT: usize = 512 * 1024 * 1024;
    /// Default capacity of bounded deduplication window.
    pub const DEFAULT_DEDUP_WINDOW_SIZE: usize = 10_000;
    /// Largest accepted deduplication window capacity.
    pub const MAX_DEDUP_WINDOW_SIZE: usize = 1_000_000;
    /// Default number of admission permits reserved for feeder events,
    /// barriers and gap declarations in source-managed mode.
    pub const DEFAULT_FEEDER_RESERVED_JOBS: usize = 4;
    /// Largest accepted number of reserved feeder permits.
    pub const MAX_FEEDER_RESERVED_JOBS: usize = 64;
    /// Default time a client may take to send request headers or stay idle between requests.
    pub const DEFAULT_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);
    /// Default time allowed to receive a request body and produce its response.
    pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
    /// Default time admitted requests may take to finish after shutdown begins.
    pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
    /// Default time the body of a bulk import may make no progress
    /// (experimental, new in 1.8).
    pub const DEFAULT_IMPORT_STALL_TIMEOUT: Duration = Duration::from_secs(30);
    /// Default time one file operation on the backup directory may take
    /// (experimental, new in 1.9).
    pub const DEFAULT_BACKUP_STALL_TIMEOUT: Duration = Duration::from_secs(30);
    /// How long the start of a cluster node waits for the backup directory.
    const BACKUP_DIR_START_WAIT: Duration = Duration::from_secs(5);
    /// Largest accepted timeout; timeouts must be positive so every wait is bounded.
    pub const MAX_TIMEOUT: Duration = Duration::from_secs(3600);
    /// Graph limits applied by [`Self::default`], [`Self::new`] and [`Self::from_env`].
    pub const DEFAULT_GRAPH_LIMITS: GraphLimits = GraphLimits {
        max_nodes: Some(Self::DEFAULT_MAX_NODES),
        max_edges: Some(Self::DEFAULT_MAX_EDGES),
    };

    /// Validates explicit settings without reading the environment.
    ///
    /// Returns [`ConfigError`] if `address` is not a loopback address (use
    /// [`Self::new_allowing_non_loopback`] for deliberate exposure), or if
    /// `max_pending_jobs` is zero or exceeds
    /// [`tokio::sync::Semaphore::MAX_PERMITS`]. The limit covers queued plus
    /// running graph jobs, not parallel access to the graph. Graph limits start
    /// at [`Self::DEFAULT_GRAPH_LIMITS`].
    pub fn new(
        address: SocketAddr,
        engine: EngineConfig,
        max_pending_jobs: usize,
    ) -> Result<Self, ConfigError> {
        Self::build(address, false, engine, max_pending_jobs)
    }

    /// Like [`Self::new`], but explicitly accepts a non-loopback listener address.
    ///
    /// Knotrel v0.1.0 has no authentication, authorization or TLS; see
    /// `docs/http-api.md` before using this.
    pub fn new_allowing_non_loopback(
        address: SocketAddr,
        engine: EngineConfig,
        max_pending_jobs: usize,
    ) -> Result<Self, ConfigError> {
        Self::build(address, true, engine, max_pending_jobs)
    }

    /// Reports whether the listener address is outside the loopback interface.
    pub fn is_exposed(&self) -> bool {
        !self.address.ip().is_loopback()
    }

    fn build(
        address: SocketAddr,
        allow_non_loopback: bool,
        engine: EngineConfig,
        max_pending_jobs: usize,
    ) -> Result<Self, ConfigError> {
        if !allow_non_loopback && !address.ip().is_loopback() {
            return Err(ConfigError(format!(
                "{} must be a loopback address unless {}=true",
                Setting::Address,
                Setting::AllowNonLoopback
            )));
        }
        if max_pending_jobs == 0 || max_pending_jobs > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(ConfigError(format!(
                "{} must be between 1 and {}",
                Setting::MaxPendingJobs,
                tokio::sync::Semaphore::MAX_PERMITS
            )));
        }
        Ok(Self {
            address,
            engine,
            max_pending_jobs,
            graph_limits: Self::DEFAULT_GRAPH_LIMITS,
            max_connections: Self::DEFAULT_MAX_CONNECTIONS,
            header_read_timeout: Self::DEFAULT_HEADER_READ_TIMEOUT,
            request_timeout: Self::DEFAULT_REQUEST_TIMEOUT,
            shutdown_timeout: Self::DEFAULT_SHUTDOWN_TIMEOUT,
            import_stall_timeout: Self::DEFAULT_IMPORT_STALL_TIMEOUT,
            mode: ServerMode::default(),
            max_import_body_bytes: Self::DEFAULT_MAX_IMPORT_BODY_BYTES,
            dedup_window_size: Self::DEFAULT_DEDUP_WINDOW_SIZE,
            metrics_enabled: false,
            topology_lifecycle: false,
            inspection: false,
            feeder_reserved_jobs: Self::DEFAULT_FEEDER_RESERVED_JOBS,
            max_concurrent_queries: None,
            authentication: Authentication::none(),
            tenant_quotas: TenantQuotas::default(),
            snapshots: None,
            max_graphs: Self::DEFAULT_MAX_GRAPHS,
            wal_checkpoint_bytes: Self::DEFAULT_WAL_CHECKPOINT_BYTES,
            memory: MemorySettings::default(),
            durable_default_graph: false,
            persistence: None,
            backup_share: None,
            backup_stall_timeout: Self::DEFAULT_BACKUP_STALL_TIMEOUT,
            storage_format_upgrade: false,
            cluster: None,
            listener_tls: None,
        })
    }

    /// Sets the quotas of every tenant over all its graph resources
    /// (experimental, new in 1.3, #155): at most `max_graphs` graphs created
    /// through `POST /v1/graphs`, `max_pending_jobs` admitted and
    /// `max_executing_jobs` running jobs over all of them. The default graph
    /// of the single-graph routes is exempt. Defaults: 16 graphs, 64 pending
    /// jobs, executing jobs equal to the available parallelism.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] if `max_executing_jobs` is zero or a job quota exceeds
    /// [`tokio::sync::Semaphore::MAX_PERMITS`]. Zero graphs or zero pending
    /// jobs are accepted and refuse every graph resource or job.
    pub fn with_tenant_quotas(
        mut self,
        max_graphs: usize,
        max_pending_jobs: usize,
        max_executing_jobs: usize,
    ) -> Result<Self, ConfigError> {
        self.tenant_quotas = TenantQuotas::new(max_graphs, max_pending_jobs, max_executing_jobs)
            .map_err(|_| {
                ConfigError(format!(
                    "{} must be between 1 and {}, and {} at most {}",
                    Setting::TenantMaxExecutingJobs,
                    tokio::sync::Semaphore::MAX_PERMITS,
                    Setting::TenantMaxPendingJobs,
                    tokio::sync::Semaphore::MAX_PERMITS
                ))
            })?;
        Ok(self)
    }

    /// The per-tenant graph quota ([`Self::with_tenant_quotas`]).
    pub fn tenant_max_graphs(&self) -> usize {
        self.tenant_quotas.max_graphs()
    }

    /// The per-tenant pending-job quota ([`Self::with_tenant_quotas`]).
    pub fn tenant_max_pending_jobs(&self) -> usize {
        self.tenant_quotas.max_pending_jobs()
    }

    /// The per-tenant executing-job quota ([`Self::with_tenant_quotas`]).
    pub fn tenant_max_executing_jobs(&self) -> usize {
        self.tenant_quotas.max_executing_jobs()
    }

    pub(crate) fn tenant_quotas(&self) -> TenantQuotas {
        self.tenant_quotas
    }

    /// Sets the operational mode (standalone or source-managed).
    pub fn with_mode(mut self, mode: ServerMode) -> Self {
        self.mode = mode;
        self
    }

    /// Sets the maximum payload size accepted for graph import.
    pub fn with_max_import_body_bytes(mut self, bytes: usize) -> Result<Self, ConfigError> {
        self.max_import_body_bytes = check_import_body_bytes(bytes)?;
        Ok(self)
    }

    /// Sets the number of admission permits reserved for feeder events,
    /// barriers and gap declarations (source-managed mode; ignored in
    /// standalone mode). Queries never use these permits, so they cannot
    /// refuse feeder progress. Must be from 1 to
    /// [`Self::MAX_FEEDER_RESERVED_JOBS`].
    pub fn with_feeder_reserved_jobs(mut self, jobs: usize) -> Result<Self, ConfigError> {
        if jobs == 0 || jobs > Self::MAX_FEEDER_RESERVED_JOBS {
            return Err(ConfigError(format!(
                "{} must be between 1 and {}",
                Setting::FeederReservedJobs,
                Self::MAX_FEEDER_RESERVED_JOBS
            )));
        }
        self.feeder_reserved_jobs = jobs;
        Ok(self)
    }

    /// Bounds how many all-query requests may hold or wait for the graph's
    /// shared guard at once (B2, `docs/design/b2-bounded-query-concurrency.md`).
    ///
    /// `None` (the default) means no bound: query requests run as soon as
    /// they are admitted. `Some(k)` makes admitted query requests wait, without
    /// a worker thread and outside the graph lock, until fewer than `k` others
    /// are running; writers, feeder jobs, stats and inspection never wait on
    /// it. A waiting request keeps its admission permit, so admission and
    /// `503 busy` are unchanged. Must be from 1 to the admission capacity
    /// ([`Self::max_pending_jobs`]).
    pub fn with_max_concurrent_queries(
        mut self,
        limit: Option<usize>,
    ) -> Result<Self, ConfigError> {
        if let Some(k) = limit
            && (k == 0 || k > self.max_pending_jobs)
        {
            return Err(ConfigError(format!(
                "{} must be between 1 and {} ({})",
                Setting::MaxConcurrentQueries,
                self.max_pending_jobs,
                Setting::MaxPendingJobs
            )));
        }
        self.max_concurrent_queries = limit;
        Ok(self)
    }

    /// Sets the bounded deduplication window size.
    pub fn with_dedup_window_size(mut self, size: usize) -> Result<Self, ConfigError> {
        self.dedup_window_size = check_dedup_window_size(size)?;
        Ok(self)
    }

    /// Enables or disables the `GET /metrics` Prometheus endpoint.
    ///
    /// Disabled by default. When enabled, the endpoint is served on the same
    /// listener and trust boundary as the API, without authentication; see
    /// `docs/observability-contract.md`. When disabled, the route is not
    /// registered and no HTTP accounting or timing work is performed.
    pub fn with_metrics_enabled(mut self, enabled: bool) -> Self {
        self.metrics_enabled = enabled;
        self
    }

    /// Reports whether the `GET /metrics` endpoint is enabled.
    pub fn metrics_enabled(&self) -> bool {
        self.metrics_enabled
    }

    /// Enables or disables node and edge lifecycle support (M10).
    ///
    /// Disabled by default. When enabled, the graph keeps registered topology
    /// with node-active and edge-enabled flags, answers connectivity over the
    /// effective graph, and accepts the `set_node_active`, `set_edge_enabled`,
    /// `remove_node`, `node_state` and `edge_state` operations, the matching
    /// feeder events and flagged import entries. When disabled, the plain
    /// engine is used unchanged and those requests are rejected with
    /// `topology_lifecycle_disabled`. See `docs/topology-lifecycle.md`.
    ///
    /// # Errors
    ///
    /// Enabling it returns [`ConfigError`] unless the configured engine is
    /// `compact-bfs` or `cluster-forest` (new in 1.1, experimental engine):
    /// lifecycle support for `ett` and `hdt` is deferred, and
    /// no other engine is substituted. Disabling always succeeds. The engine
    /// is fixed by [`Self::new`], so a configuration that passed this check
    /// keeps a supported engine.
    pub fn with_topology_lifecycle(mut self, enabled: bool) -> Result<Self, ConfigError> {
        if enabled && !knotrel_core::LifecycleGraph::supports_engine(self.engine) {
            return Err(ConfigError(format!(
                "{} requires {}=compact-bfs or cluster-forest; node and edge lifecycle \
                 support for {} is not available in this release",
                Setting::TopologyLifecycle,
                Setting::Engine,
                self.engine.as_str()
            )));
        }
        self.topology_lifecycle = enabled;
        Ok(self)
    }

    /// Reports whether node and edge lifecycle support is enabled.
    pub fn topology_lifecycle(&self) -> bool {
        self.topology_lifecycle
    }

    /// Enables or disables the read-only inspection routes (`GET /v1/nodes`,
    /// `GET /v1/nodes/{node}`, `GET /v1/nodes/{node}/edges`, `GET /v1/edges`).
    ///
    /// When enabled, the service keeps an ordered index of registered node IDs
    /// and, for plain `compact-bfs`, an index-to-ID vector for neighbor listing
    /// (together up to about 20 bytes per node, updated in `O(log V)` whenever a node
    /// is registered or removed) so that nodes can be listed in ascending ID
    /// order with stable cursors. When disabled (the default) neither is kept
    /// and the routes answer 409 `inspection_disabled`. Every engine supports
    /// node listing; incident and edge listing need `compact-bfs`. See
    /// `docs/http-api.md`.
    pub fn with_inspection(mut self, enabled: bool) -> Self {
        self.inspection = enabled;
        self
    }

    /// Reports whether the inspection routes are enabled.
    pub fn inspection(&self) -> bool {
        self.inspection
    }

    /// Selects the authentication extension (experimental, new in 1.3).
    ///
    /// [`Authentication::none`] (the default) keeps the behavior of earlier
    /// releases: no check runs and identity headers are ignored. Any other
    /// value authenticates every request before its body is read and before
    /// admission, and answers 401 `unauthenticated` or 403 `forbidden`; see
    /// [`crate::auth`]. Enabling it does not relax the loopback rule of
    /// [`Self::new`]: untrusted exposure stays unsupported.
    pub fn with_authentication(mut self, authentication: Authentication) -> Self {
        self.authentication = authentication;
        // Whether the listener asks for certificates depends on it.
        self.listener_tls = self
            .listener_tls
            .map(|tls| std::sync::Arc::new(tls.for_clients(self.authentication.verifier())));
        self
    }

    /// Serves the client listener over TLS only (`KNOTREL_TLS=server`,
    /// experimental, new in 1.9, [ADR 0036]), with the PEM certificate chain
    /// in `cert_file`, the server's certificate first, and its PEM key in
    /// `key_file`.
    ///
    /// [`crate::serve()`] then accepts TLS 1.2 and 1.3 and nothing else on its
    /// listener, probes and metrics included, and reads the two files again
    /// every 30 seconds: files that changed and load apply to new
    /// connections, files that do not load keep the previous ones. A client
    /// must complete the handshake within [`Self::header_read_timeout`]. A
    /// connection beyond [`Self::max_connections`] is closed without an
    /// answer.
    ///
    /// TLS encrypts the traffic and identifies the server. It identifies
    /// clients only with [`Authentication::client_certificate`]: every client
    /// then needs a certificate, on every route. Gateway identity headers are
    /// never trusted on this listener.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_TLS` if a file cannot be read or
    /// parsed, if the key does not match the certificate, or if this
    /// configuration uses [`Authentication::gateway_identity`]. Selecting it
    /// afterwards makes the routers panic.
    ///
    /// [ADR 0036]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0036-client-listener-tls.md
    pub fn with_tls(
        mut self,
        cert_file: impl Into<std::path::PathBuf>,
        key_file: impl Into<std::path::PathBuf>,
    ) -> Result<Self, ConfigError> {
        if self.authentication.gateway().is_some() {
            return Err(ConfigError(format!(
                "{}=server cannot be used with {}=gateway-identity: a TLS listener accepts any \
                 client, so the identity headers cannot be trusted",
                Setting::Tls,
                Setting::Auth
            )));
        }
        let tls = ListenerTls::load(
            cert_file.into(),
            key_file.into(),
            self.authentication.verifier(),
        )
        .map_err(|error| ConfigError(format!("{}=server: {error}", Setting::Tls)))?;
        self.listener_tls = Some(std::sync::Arc::new(tls));
        Ok(self)
    }

    /// Reports whether the client listener serves TLS ([`Self::with_tls`]).
    pub fn tls(&self) -> bool {
        self.listener_tls.is_some()
    }

    /// The client listener's TLS material, if it serves TLS.
    pub(crate) fn listener_tls(&self) -> Option<&std::sync::Arc<ListenerTls>> {
        self.listener_tls.as_ref()
    }

    /// Returns the selected authentication extension.
    pub fn authentication(&self) -> &Authentication {
        &self.authentication
    }

    /// Enables snapshots of the default graph in `dir` (experimental, new in
    /// 1.3, [ADR 0016]): persistence `snapshot`, `POST /v1/snapshots` and,
    /// at startup, restore from the newest valid snapshot.
    ///
    /// Opens the directory now, creating it if missing, and takes its
    /// exclusive lock, held while this configuration or a router built from
    /// it is alive: two servers never share one snapshot directory. Call it
    /// last, after [`Self::with_mode`]. The router refuses to start in
    /// standalone mode with a snapshot directory (see the routers' panic
    /// sections); there is no fallback to persistence `none`.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_SNAPSHOT_DIR` unless the mode is
    /// [`ServerMode::SourceManaged`] (authority `direct` with snapshots is
    /// refused), when the path is empty, when another owner holds the
    /// directory's lock, or when the directory cannot be created, read or
    /// locked.
    ///
    /// [ADR 0016]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0016-authority-snapshots-and-restore.md
    pub fn with_snapshot_dir(
        mut self,
        dir: impl Into<std::path::PathBuf>,
    ) -> Result<Self, ConfigError> {
        if self.mode != ServerMode::SourceManaged {
            return Err(ConfigError(format!(
                "{} requires {}=source_managed: snapshots of a graph with direct \
                 authority are refused (ADR 0016)",
                Setting::SnapshotDir,
                Setting::Mode
            )));
        }
        if self.persistence.is_some() {
            return Err(both_directories());
        }
        let snapshots = crate::snapshot::SnapshotDir::open(dir.into())
            .map_err(|reason| ConfigError(format!("{}: {reason}", Setting::SnapshotDir)))?;
        self.snapshots = Some(std::sync::Arc::new(snapshots));
        Ok(self)
    }

    /// The snapshot directory set by [`Self::with_snapshot_dir`], if any
    /// (experimental, new in 1.3).
    pub fn snapshot_dir(&self) -> Option<&std::path::Path> {
        self.snapshots
            .as_deref()
            .map(crate::snapshot::SnapshotDir::path)
    }

    pub(crate) fn snapshots(&self) -> Option<&std::sync::Arc<crate::snapshot::SnapshotDir>> {
        self.snapshots.as_ref()
    }

    /// Sets the process-wide maximum number of persisted graphs
    /// (`KNOTREL_MAX_GRAPHS`, experimental, new in 1.4, ADR 0022): it bounds
    /// the catalog, `deleting` graphs included. A creation beyond it answers
    /// 409 `graph_quota_exceeded`, and a data directory whose catalog holds
    /// more graphs refuses to open. Graphs that are not persisted are
    /// bounded by the tenant quotas only. Default
    /// [`Self::DEFAULT_MAX_GRAPHS`]. Call it before [`Self::with_data_dir`].
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_MAX_GRAPHS` unless it is from 1 to
    /// [`Self::MAX_GRAPHS_LIMIT`].
    pub fn with_max_graphs(mut self, max_graphs: u64) -> Result<Self, ConfigError> {
        if !(1..=Self::MAX_GRAPHS_LIMIT).contains(&max_graphs) {
            return Err(ConfigError(format!(
                "{} must be between 1 and {}",
                Setting::MaxGraphs,
                Self::MAX_GRAPHS_LIMIT
            )));
        }
        self.max_graphs = max_graphs;
        Ok(self)
    }

    /// The process-wide maximum number of persisted graphs.
    pub fn max_graphs(&self) -> u64 {
        self.max_graphs
    }

    /// Sets the log bytes, written since the newest checkpoint of a durable
    /// graph, after which an automatic checkpoint is taken in the background
    /// (`KNOTREL_WAL_CHECKPOINT_BYTES`, experimental, new in 1.4,
    /// [ADR 0019]); `0` takes none (checkpoints are then taken only on
    /// demand, and the log grows until one is). Default
    /// [`Self::DEFAULT_WAL_CHECKPOINT_BYTES`].
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_WAL_CHECKPOINT_BYTES` unless it is `0`
    /// or from [`Self::MIN_WAL_CHECKPOINT_BYTES`] to
    /// [`Self::MAX_WAL_CHECKPOINT_BYTES`].
    ///
    /// [ADR 0019]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0019-durable-writes.md
    pub fn with_wal_checkpoint_bytes(mut self, bytes: u64) -> Result<Self, ConfigError> {
        if bytes != 0
            && !(Self::MIN_WAL_CHECKPOINT_BYTES..=Self::MAX_WAL_CHECKPOINT_BYTES).contains(&bytes)
        {
            return Err(ConfigError(format!(
                "{} must be 0 or between {} and {}",
                Setting::WalCheckpointBytes,
                Self::MIN_WAL_CHECKPOINT_BYTES,
                Self::MAX_WAL_CHECKPOINT_BYTES
            )));
        }
        self.wal_checkpoint_bytes = bytes;
        Ok(self)
    }

    /// The log bytes after which a durable graph takes an automatic
    /// checkpoint; `0` when automatic checkpoints are off.
    pub fn wal_checkpoint_bytes(&self) -> u64 {
        self.wal_checkpoint_bytes
    }

    /// Sets the global memory budget in accounted bytes
    /// (`KNOTREL_MEMORY_BUDGET`, experimental, new in 1.4, [ADR 0020]): it
    /// turns residency on. The server then accounts every graph (its
    /// engine's report of its own allocations, the inspection node index and
    /// a fixed 64 KiB), reserves the peak of creations and imports and the
    /// growth a batch's engine can bound beforehand, and refuses work that
    /// does not fit ([ADR 0023]). Accounted bytes are not RSS: set the
    /// container or cgroup memory limit above this budget. Without it (the
    /// default) nothing is accounted, reserved or refused for memory.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_MEMORY_BUDGET` for zero.
    ///
    /// [ADR 0020]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0020-memory-budgets-and-whole-graph-residency.md
    /// [ADR 0023]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0023-growth-reservation-and-reconciliation.md
    pub fn with_memory_budget(mut self, bytes: u64) -> Result<Self, ConfigError> {
        self.memory.global = Some(nonzero_budget(Setting::MemoryBudget, bytes)?);
        Ok(self)
    }

    /// Sets the memory budget of every tenant, over all its graphs
    /// (`KNOTREL_TENANT_MEMORY_BUDGET`, experimental, new in 1.4); the
    /// default graph is exempt. Default: the global budget. It has no effect
    /// without [`Self::with_memory_budget`].
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_TENANT_MEMORY_BUDGET` for zero.
    pub fn with_tenant_memory_budget(mut self, bytes: u64) -> Result<Self, ConfigError> {
        self.memory.tenant = Some(nonzero_budget(Setting::TenantMemoryBudget, bytes)?);
        Ok(self)
    }

    /// Sets the memory budget of every graph (`KNOTREL_GRAPH_MEMORY_BUDGET`,
    /// experimental, new in 1.4). Default: the tenant budget. It has no
    /// effect without [`Self::with_memory_budget`].
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_GRAPH_MEMORY_BUDGET` for zero.
    pub fn with_graph_memory_budget(mut self, bytes: u64) -> Result<Self, ConfigError> {
        self.memory.graph = Some(nonzero_budget(Setting::GraphMemoryBudget, bytes)?);
        Ok(self)
    }

    /// The global memory budget, or `None` when residency is off.
    pub fn memory_budget(&self) -> Option<u64> {
        self.memory.global
    }

    /// The effective budget of each tenant (the global budget unless set),
    /// or `None` when residency is off.
    pub fn tenant_memory_budget(&self) -> Option<u64> {
        self.memory
            .global
            .map(|global| self.memory.tenant.unwrap_or(global))
    }

    /// The effective budget of each graph (the tenant budget unless set), or
    /// `None` when residency is off.
    pub fn graph_memory_budget(&self) -> Option<u64> {
        self.tenant_memory_budget()
            .map(|tenant| self.memory.graph.unwrap_or(tenant))
    }

    /// Sets how many graph loads run at once in the process
    /// (`KNOTREL_MAX_CONCURRENT_LOADS`, experimental, new in 1.4) and how many
    /// more may wait for room or a load slot (`KNOTREL_MAX_QUEUED_LOADS`); a
    /// load beyond them is refused as `memory_busy`. Defaults
    /// [`Self::DEFAULT_MAX_CONCURRENT_LOADS`] and
    /// [`Self::DEFAULT_MAX_QUEUED_LOADS`].
    ///
    /// # Errors
    ///
    /// [`ConfigError`] unless `concurrent` is from 1 to
    /// [`Self::MAX_CONCURRENT_LOADS_LIMIT`] and `queued` at most
    /// [`Self::MAX_QUEUED_LOADS_LIMIT`].
    pub fn with_graph_loads(
        mut self,
        concurrent: usize,
        queued: usize,
    ) -> Result<Self, ConfigError> {
        if !(1..=Self::MAX_CONCURRENT_LOADS_LIMIT).contains(&concurrent) {
            return Err(ConfigError(format!(
                "{} must be between 1 and {}",
                Setting::MaxConcurrentLoads,
                Self::MAX_CONCURRENT_LOADS_LIMIT
            )));
        }
        if queued > Self::MAX_QUEUED_LOADS_LIMIT {
            return Err(ConfigError(format!(
                "{} must be at most {}",
                Setting::MaxQueuedLoads,
                Self::MAX_QUEUED_LOADS_LIMIT
            )));
        }
        self.memory.max_concurrent_loads = concurrent;
        self.memory.max_queued_loads = queued;
        Ok(self)
    }

    /// The number of graph loads running at once.
    pub fn max_concurrent_loads(&self) -> usize {
        self.memory.max_concurrent_loads
    }

    /// The number of graph loads that may wait.
    pub fn max_queued_loads(&self) -> usize {
        self.memory.max_queued_loads
    }

    /// Sets the time after a load during which a graph is not evicted, except
    /// as a last resort for a load that has no other way to make room
    /// (`KNOTREL_RESIDENCY_COOLDOWN_MS`, experimental, new in 1.4). Default
    /// [`Self::DEFAULT_RESIDENCY_COOLDOWN`].
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_RESIDENCY_COOLDOWN_MS` if it exceeds
    /// [`Self::MAX_TIMEOUT`].
    pub fn with_residency_cooldown(mut self, cooldown: Duration) -> Result<Self, ConfigError> {
        if cooldown > Self::MAX_TIMEOUT {
            return Err(ConfigError(format!(
                "{} must be at most {} ms",
                Setting::ResidencyCooldownMs,
                Self::MAX_TIMEOUT.as_millis()
            )));
        }
        self.memory.cooldown = cooldown;
        Ok(self)
    }

    /// The cooldown after a load.
    pub fn residency_cooldown(&self) -> Duration {
        self.memory.cooldown
    }

    /// Sets the watermarks of background eviction, in percent of the global
    /// budget (`KNOTREL_MEMORY_HIGH_WATERMARK`, `KNOTREL_MEMORY_LOW_WATERMARK`,
    /// experimental, new in 1.4): above `high` accounted bytes, inactive
    /// `bounded` graphs are evicted down to `low`. Defaults
    /// [`Self::DEFAULT_MEMORY_HIGH_WATERMARK`] and
    /// [`Self::DEFAULT_MEMORY_LOW_WATERMARK`].
    ///
    /// # Errors
    ///
    /// [`ConfigError`] unless `1 <= low < high <= 100`.
    pub fn with_memory_watermarks(mut self, high: u8, low: u8) -> Result<Self, ConfigError> {
        if low == 0 || low >= high || high > 100 {
            return Err(ConfigError(format!(
                "{} and {} must be percentages with 1 <= low < high <= 100",
                Setting::MemoryHighWatermark,
                Setting::MemoryLowWatermark
            )));
        }
        self.memory.high_watermark = high;
        self.memory.low_watermark = low;
        Ok(self)
    }

    /// The `(high, low)` eviction watermarks in percent of the global budget.
    pub fn memory_watermarks(&self) -> (u8, u8) {
        (self.memory.high_watermark, self.memory.low_watermark)
    }

    /// Makes every load of an unloaded `bounded` graph take at least
    /// `delay` longer, so tests can overlap requests with a load. Test
    /// instrumentation.
    #[cfg(feature = "test-support")]
    #[must_use]
    pub fn with_load_delay_for_test(mut self, delay: Duration) -> Self {
        self.memory.load_delay = delay;
        self
    }

    /// The delay added to every graph load; zero outside tests.
    pub(crate) fn load_delay(&self) -> Duration {
        self.memory.load_delay
    }

    /// The runtime's residency settings: budgets when residency is on, and
    /// the load and eviction settings.
    pub(crate) fn residency_config(&self) -> knotrel_runtime::ResidencyConfig {
        let memory = self.memory;
        let config = knotrel_runtime::ResidencyConfig::default()
            .with_max_queued_loads(memory.max_queued_loads)
            .with_cooldown(memory.cooldown)
            .with_max_concurrent_loads(memory.max_concurrent_loads)
            .and_then(|config| config.with_watermarks(memory.high_watermark, memory.low_watermark))
            .expect("the builders validate loads and watermarks");
        let Some(global) = memory.global else {
            return config;
        };
        let budgets = knotrel_runtime::MemoryBudgets::new(global)
            .and_then(|budgets| match memory.tenant {
                Some(tenant) => budgets.with_tenant(tenant),
                None => Ok(budgets),
            })
            .and_then(|budgets| match memory.graph {
                Some(graph) => budgets.with_graph(graph),
                None => Ok(budgets),
            })
            .expect("the builders refuse zero budgets");
        config.with_budgets(budgets)
    }

    /// Makes the default graph durable (`KNOTREL_MODE=durable`,
    /// experimental, new in 1.4, [ADR 0019] decision 2): authority `knotrel`,
    /// persistence `wal`, in `graphs/default/` of the data directory.
    ///
    /// [`Self::mode`] stays [`ServerMode::Standalone`]: the default graph
    /// takes direct mutations, each acknowledged only once synced to its
    /// log, and no feeder. [`Self::with_data_dir`], which must follow,
    /// creates the log on first start, or recovers the graph from its newest
    /// checkpoint and its log, and fails if it cannot; a router built from a
    /// configuration with this setting and no data directory panics, since
    /// the server never falls back to an in-memory default graph.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_MODE` in source-managed mode, or
    /// after [`Self::with_data_dir`] or [`Self::with_snapshot_dir`].
    ///
    /// [ADR 0019]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0019-durable-writes.md
    pub fn with_durable_default_graph(mut self) -> Result<Self, ConfigError> {
        if self.mode == ServerMode::SourceManaged {
            return Err(ConfigError(format!(
                "{}: a durable default graph takes no feeder, so it cannot be source-managed",
                Setting::Mode
            )));
        }
        if self.persistence.is_some() || self.snapshots.is_some() {
            return Err(ConfigError(format!(
                "{}: make the default graph durable before opening the data directory",
                Setting::Mode
            )));
        }
        self.durable_default_graph = true;
        Ok(self)
    }

    /// Whether the default graph is durable
    /// ([`Self::with_durable_default_graph`]).
    pub fn durable_default_graph(&self) -> bool {
        self.durable_default_graph
    }

    /// Persists graphs in the data directory `dir` (`KNOTREL_DATA_DIR`,
    /// experimental, new in 1.4, [ADR 0022]).
    ///
    /// Opens the directory now, creating it if missing, takes its exclusive
    /// lock (held while this configuration or a router built from it is
    /// alive), loads the catalog, finishes every deletion whose `deleting`
    /// mark was published and removes graph directories without a catalog
    /// entry. A router built from this configuration then reopens every
    /// catalogued graph. Created `source_managed` graphs are catalogued, with
    /// persistence `snapshot` by default; `standalone` graphs stay in memory.
    /// In source-managed mode the default graph also takes snapshots, in
    /// `graphs/default/snapshots/`, as with `KNOTREL_SNAPSHOT_DIR`. Before
    /// the catalog is loaded, the directory's storage format is checked, and
    /// upgraded only if [`Self::with_storage_format_upgrade`] allows it. Call
    /// it last, after [`Self::with_mode`], [`Self::with_topology_lifecycle`],
    /// [`Self::with_tenant_quotas`], [`Self::with_max_graphs`] and
    /// [`Self::with_storage_format_upgrade`].
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_DATA_DIR` when `KNOTREL_SNAPSHOT_DIR`
    /// is also set, the path is empty, another owner holds the lock, the
    /// directory cannot be created, read or locked, it needs a storage format
    /// upgrade that is not allowed (the message names the versions found and
    /// required), an unfinished upgrade cannot be finished, the catalog is
    /// corrupt, of an unknown format version or holds more than
    /// [`Self::max_graphs`] graphs, or a catalogued graph cannot be reopened
    /// with these settings (an unknown engine, an engine without topology
    /// lifecycle support while it is enabled, more graphs for one tenant
    /// than its quota, or a durable graph whose log or checkpoints cannot be
    /// opened or recovered).
    ///
    /// [ADR 0022]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0022-persistent-catalog-and-idempotent-creation.md
    pub fn with_data_dir(self, dir: impl Into<std::path::PathBuf>) -> Result<Self, ConfigError> {
        self.open_data_dir(dir.into(), None)
    }

    /// [`Self::with_data_dir`] with the wall clock of creation entries
    /// replaced (milliseconds since the Unix epoch). Test instrumentation.
    #[cfg(feature = "test-support")]
    pub fn with_data_dir_and_clock_for_test(
        self,
        dir: impl Into<std::path::PathBuf>,
        clock: knotrel_runtime::CatalogClock,
    ) -> Result<Self, ConfigError> {
        self.open_data_dir(dir.into(), Some(clock))
    }

    fn open_data_dir(
        mut self,
        dir: std::path::PathBuf,
        clock: Option<knotrel_runtime::CatalogClock>,
    ) -> Result<Self, ConfigError> {
        if self.snapshots.is_some() || self.persistence.is_some() {
            return Err(both_directories());
        }
        if self.durable_default_graph && self.mode == ServerMode::SourceManaged {
            return Err(ConfigError(format!(
                "{}: a durable default graph takes no feeder, so it cannot be source-managed",
                Setting::Mode
            )));
        }
        let persistence = crate::persistence::Persistence::open(dir, &self, clock)
            .map_err(|reason| ConfigError(format!("{}: {reason}", Setting::DataDir)))?;
        if self.mode == ServerMode::SourceManaged {
            let snapshots = crate::snapshot::SnapshotDir::open(persistence.default_snapshots_dir())
                .map_err(|reason| ConfigError(format!("{}: {reason}", Setting::DataDir)))?;
            self.snapshots = Some(std::sync::Arc::new(snapshots));
        }
        self.persistence = Some(crate::persistence::SharedPersistence(std::sync::Arc::new(
            persistence,
        )));
        Ok(self)
    }

    /// Allows the upgrade of the data directory's storage format
    /// (`KNOTREL_STORAGE_FORMAT_UPGRADE`, experimental, new in 1.5, [ADR 0021]
    /// decision 7). Call it before [`Self::with_data_dir`]. Default off.
    ///
    /// When a data directory holds an older format version that this release
    /// reads but no longer writes, [`Self::with_data_dir`] refuses it unless
    /// the upgrade is allowed; with the opt-in it rewrites the older files in
    /// the newest version, crash-safely, before the directory is opened.
    /// After an upgrade the previous release can no longer open the
    /// directory: back it up first, since restoring that backup with the
    /// previous release is the only way back. No format of this release
    /// needs an upgrade, so a 1.4 data directory opens unchanged with or
    /// without the opt-in. An upgrade interrupted by a crash is finished at
    /// the next start, with or without the opt-in.
    ///
    /// [ADR 0021]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0021-backup-restore-and-format-upgrade.md
    pub fn with_storage_format_upgrade(mut self, allowed: bool) -> Self {
        self.storage_format_upgrade = allowed;
        self
    }

    /// Whether the storage format upgrade is allowed
    /// ([`Self::with_storage_format_upgrade`]).
    pub fn storage_format_upgrade(&self) -> bool {
        self.storage_format_upgrade
    }

    /// The data directory set by [`Self::with_data_dir`], if any
    /// (experimental, new in 1.4).
    pub fn data_dir(&self) -> Option<&std::path::Path> {
        self.persistence()
            .map(|persistence| persistence.catalog().layout().root())
    }

    pub(crate) fn persistence(&self) -> Option<&std::sync::Arc<crate::persistence::Persistence>> {
        self.persistence.as_ref().map(|shared| &shared.0)
    }

    /// Writes backups into `dir` and restores them from it
    /// (`KNOTREL_BACKUP_DIR`, experimental, new in 1.4, [ADR 0021]). Call it
    /// after [`Self::with_data_dir`]: backups and restores are of catalogued
    /// graphs. Creates the directory if missing. It is not locked: a backup
    /// set is read-only once its manifest is published.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_BACKUP_DIR` when the path is empty,
    /// no data directory is set, the directory cannot be created or
    /// resolved, or it overlaps the data directory (one contains the
    /// other): a backup must survive the loss of the data directory.
    /// [`Self::from_env`] on a cluster node logs a directory that cannot be
    /// created or resolved instead, and starts.
    ///
    /// [ADR 0021]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0021-backup-restore-and-format-upgrade.md
    pub fn with_backup_dir(self, dir: impl Into<std::path::PathBuf>) -> Result<Self, ConfigError> {
        let limit = self.backup_stall_timeout;
        self.backup_dir_resolved(dir.into(), limit, false)
    }

    /// [`Self::with_backup_dir`] waiting at most `limit` for the directory.
    /// If it may be `absent`, a directory that cannot be created or resolved
    /// now is logged and used as named: a cluster node serves its graphs
    /// whether or not the directory it shares answers (ADR 0054).
    fn backup_dir_resolved(
        mut self,
        dir: std::path::PathBuf,
        limit: Duration,
        absent: bool,
    ) -> Result<Self, ConfigError> {
        let refuse = |reason: String| ConfigError(format!("{}: {reason}", Setting::BackupDir));
        if dir.as_os_str().is_empty() {
            return Err(refuse("must be a nonempty directory path".into()));
        }
        let Some(data_dir) = self.data_dir() else {
            return Err(refuse(format!("requires {}", Setting::DataDir)));
        };
        let cannot = |path: &std::path::Path, error: std::io::Error| {
            refuse(format!("cannot create {}: {error}", path.display()))
        };
        let data = std::fs::canonicalize(data_dir).map_err(|error| cannot(data_dir, error))?;
        let backups = match crate::backup::resolve_share(dir.clone(), limit) {
            Ok(backups) => backups,
            Err(error) if absent => {
                tracing::error!(
                    dir = %dir.display(), %error,
                    "the backup directory is not available: the node starts, and backups, \
                     restores and listings fail until it is"
                );
                std::path::absolute(&dir).map_err(|error| cannot(&dir, error))?
            }
            Err(error) => return Err(cannot(&dir, error)),
        };
        if backups.starts_with(&data) || data.starts_with(&backups) {
            return Err(refuse(format!(
                "{} overlaps the data directory {}: a backup must survive the loss of the data \
                 directory",
                dir.display(),
                data_dir.display()
            )));
        }
        self.backup_share = Some(crate::backup::Share::new(
            backups,
            self.backup_stall_timeout,
        ));
        Ok(self)
    }

    /// [`Self::with_backup_dir`] of a directory that can stop answering.
    #[cfg(test)]
    pub(crate) fn with_backup_storage_for_test(
        mut self,
        storage: knotrel_storage::backup::BackupStorage,
    ) -> Self {
        self.backup_share = Some(crate::backup::Share::over(storage));
        self
    }

    /// The backup directory with its limits.
    pub(crate) fn backup_share(&self) -> Option<&crate::backup::Share> {
        self.backup_share.as_ref()
    }

    /// The backup directory set by [`Self::with_backup_dir`], resolved, if
    /// any (experimental, new in 1.4).
    pub fn backup_dir(&self) -> Option<&std::path::Path> {
        self.backup_share.as_ref().map(crate::backup::Share::dir)
    }

    /// Turns cluster mode on with `settings` (`KNOTREL_CLUSTER=true`,
    /// experimental, new in 1.5, [ADR 0024]). Call it after
    /// [`Self::with_storage_format_upgrade`] and [`Self::with_data_dir`].
    /// Default off: without it the server is a single node, opens no
    /// connection to a control plane and answers as in 1.4 ([ADR 0032]).
    ///
    /// In cluster mode `GET /v1/info` adds a `cluster` object naming this
    /// node and its advertised client URL.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_CLUSTER` when no data directory is
    /// set, when the storage format upgrade is not allowed (cluster mode
    /// writes the catalog format that records ownership epochs, [ADR 0026]),
    /// when `settings` has no etcd control plane
    /// ([`ClusterSettings::with_etcd`]), or naming
    /// `KNOTREL_CLUSTER_INTERNAL_LISTEN` when the internal listener is the
    /// client listener's address. A [`ConfigError`] naming
    /// `KNOTREL_CLUSTER_ETCD_ENDPOINTS` when the etcd TLS files cannot be
    /// read or parsed: they are loaded here, so a misconfigured node fails
    /// at startup rather than on its first request. No connection is opened.
    ///
    /// ```no_run
    /// use knotrel_server::{ClusterSettings, ServerConfig};
    ///
    /// let cluster = ClusterSettings::new("n1", "https://n1.example:8080", "10.0.0.1:7000".parse()?)?
    ///     .with_etcd(
    ///         vec!["https://etcd-0.internal:2379".into()],
    ///         "/etc/knotrel/etcd-ca.pem",
    ///         "/etc/knotrel/n1.pem",
    ///         "/etc/knotrel/n1-key.pem",
    ///     )?;
    /// let config = ServerConfig::default()
    ///     .with_storage_format_upgrade(true)
    ///     .with_data_dir("/var/lib/knotrel")?
    ///     .with_cluster(cluster)?;
    /// assert_eq!(config.cluster().map(ClusterSettings::node_id), Some("n1"));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    ///
    /// [ADR 0024]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0024-whole-graph-distribution.md
    /// [ADR 0026]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md
    /// [ADR 0032]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0032-cluster-code-in-the-published-binary.md
    pub fn with_cluster(mut self, settings: ClusterSettings) -> Result<Self, ConfigError> {
        let mut settings = settings;
        if let Some(reason) = cluster_prerequisite(
            self.data_dir().is_some(),
            self.storage_format_upgrade,
            settings.etcd.is_some() || settings.link.is_some(),
        ) {
            return Err(reason);
        }
        check_internal_listen(settings.internal_listen, self.address)?;
        if let Some(path) = settings.etcd_password_file() {
            let readable = std::fs::read_to_string(path)
                .map_err(|error| error.to_string())
                .and_then(|text| {
                    if text.trim_end_matches(['\n', '\r']).is_empty() {
                        Err("the file is empty".to_owned())
                    } else {
                        Ok(())
                    }
                });
            if let Err(error) = readable {
                return Err(ConfigError(format!(
                    "{}: {} cannot be used: {error}",
                    Setting::ClusterEtcdPasswordFile,
                    path.display()
                )));
            }
        }
        let mut link = match settings.link.take() {
            Some(link) => link,
            None => {
                let data_dir = self
                    .data_dir()
                    .expect("cluster_prerequisite requires a data directory");
                let key = match settings.signing_key_file() {
                    Some(path) => Some(
                        knotrel_cluster::NodeSigningKey::load(
                            settings.cluster_node_id().clone(),
                            path,
                        )
                        .map_err(|error| {
                            ConfigError(format!("{}: {error}", Setting::ClusterSigningKeyFile))
                        })?,
                    ),
                    None => None,
                };
                crate::cluster::ControlPlaneLink::etcd(&settings, data_dir, key).map_err(
                    |error| {
                        ConfigError(format!(
                            "{}: the etcd TLS credentials cannot be loaded: {error}",
                            Setting::ClusterEtcdEndpoints
                        ))
                    },
                )?
            }
        };
        link.etcd_auth = settings.etcd_auth;
        link.internal_tls = internal_tls(&settings, &link)?;
        #[cfg(test)]
        {
            link.internal_loopback = settings.internal_loopback;
            if settings.idle {
                link.background = false;
            }
        }
        settings.link = Some(link);
        self.cluster = Some(settings);
        Ok(self)
    }

    /// Checks, in cluster mode, that the etcd cluster the endpoints reach is
    /// the one this data directory joined first, and records it on the
    /// first start (experimental, new in 1.5). Call it at startup, before
    /// serving: the node checks again before every join, so an etcd that
    /// cannot be reached now is only logged. Without cluster mode it does
    /// nothing.
    ///
    /// It then selects the control-plane layout etcd holds (layout 1, or
    /// layout 2 from 1.8, #409): on layout 2 it checks that etcd
    /// authentication is `password`, that every etcd member accepts
    /// transactions of `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` operations, that
    /// the operator provisioned this node and registered its signing key
    /// (`KNOTREL_CLUSTER_SIGNING_KEY_FILE`) as active, and that the node
    /// count fits the limit that setting allows. When etcd cannot be reached
    /// now, the layout is selected before the first join instead.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] when the data directory belongs to another etcd
    /// cluster (a wrong endpoint, or a rebuilt or restored etcd), or the
    /// cluster ID cannot be recorded, or this node must not run on the
    /// layout etcd holds: the server must not start.
    pub async fn verify_etcd_cluster(&self) -> Result<(), ConfigError> {
        let (Some(link), Some(persistence)) = (
            self.cluster().and_then(ClusterSettings::control_plane_link),
            self.persistence(),
        ) else {
            return Ok(());
        };
        // First: with authentication off, a `password` node must not start,
        // and must not read the cluster ID from an etcd anyone can write.
        crate::cluster::verify_etcd_auth(link, persistence.catalog().layout().root())
            .await
            .map_err(|error| ConfigError(format!("{}: {error}", Setting::ClusterEtcdAuth)))?;
        match crate::cluster::pin_etcd_cluster(link.plane.as_ref(), persistence).await {
            Ok(id) => {
                tracing::info!(etcd_cluster = %id, "the etcd cluster is the data directory's");
            }
            Err(crate::cluster::PinError::Plane(error)) => {
                tracing::warn!(%error, "the etcd cluster ID cannot be read yet; it is checked before joining");
                return Ok(());
            }
            Err(error) => {
                return Err(ConfigError(format!(
                    "{}: {error}",
                    Setting::ClusterEtcdEndpoints
                )));
            }
        }
        let Some(layout) = &link.layout else {
            return Ok(());
        };
        match layout.select().await {
            Ok(_) => Ok(()),
            // The reason names the setting at fault, if one is (the
            // layout's refusals, `cluster::layout`), or none: the cause is
            // not always the endpoints.
            Err(knotrel_cluster::ControlPlaneError::Invalid(reason)) => Err(ConfigError(reason)),
            Err(error) => {
                tracing::warn!(%error, "the control-plane layout cannot be read yet; it is selected before joining");
                Ok(())
            }
        }
    }

    /// The cluster settings set by [`Self::with_cluster`], or `None` when
    /// cluster mode is off (the default; experimental, new in 1.5).
    pub fn cluster(&self) -> Option<&ClusterSettings> {
        self.cluster.as_ref()
    }

    /// Returns the operating mode of the server.
    pub fn mode(&self) -> ServerMode {
        self.mode
    }

    /// Returns the maximum allowed size in bytes for a graph import payload.
    pub fn max_import_body_bytes(&self) -> usize {
        self.max_import_body_bytes
    }

    /// Returns the capacity of the bounded deduplication window.
    pub fn dedup_window_size(&self) -> usize {
        self.dedup_window_size
    }

    /// Returns the number of admission permits reserved for feeder events,
    /// barriers and gap declarations.
    pub fn feeder_reserved_jobs(&self) -> usize {
        self.feeder_reserved_jobs
    }

    /// Returns the bound on concurrently running query requests, if any.
    pub fn max_concurrent_queries(&self) -> Option<usize> {
        self.max_concurrent_queries
    }

    /// Replaces the open-connection ceiling.
    ///
    /// Returns [`ConfigError`] unless `limit` is in `1..=`[`Self::MAX_CONNECTIONS_LIMIT`].
    pub fn with_max_connections(mut self, limit: usize) -> Result<Self, ConfigError> {
        self.max_connections = check_connections(limit)?;
        Ok(self)
    }

    /// Replaces the header-read timeout, which also bounds keep-alive idle time.
    ///
    /// Returns [`ConfigError`] unless the value is positive and at most [`Self::MAX_TIMEOUT`].
    pub fn with_header_read_timeout(mut self, timeout: Duration) -> Result<Self, ConfigError> {
        self.header_read_timeout = check_timeout(Setting::HeaderReadTimeoutMs, timeout)?;
        Ok(self)
    }

    /// Replaces the per-request timeout covering body receipt and handling.
    ///
    /// Returns [`ConfigError`] unless the value is positive and at most [`Self::MAX_TIMEOUT`].
    pub fn with_request_timeout(mut self, timeout: Duration) -> Result<Self, ConfigError> {
        self.request_timeout = check_timeout(Setting::RequestTimeoutMs, timeout)?;
        Ok(self)
    }

    /// Replaces the bounded drain period used after a shutdown request.
    ///
    /// Returns [`ConfigError`] unless the value is positive and at most [`Self::MAX_TIMEOUT`].
    pub fn with_shutdown_timeout(mut self, timeout: Duration) -> Result<Self, ConfigError> {
        self.shutdown_timeout = check_timeout(Setting::ShutdownTimeoutMs, timeout)?;
        Ok(self)
    }

    /// Replaces how long the body of a bulk import may make no progress
    /// (`KNOTREL_IMPORT_STALL_TIMEOUT_MS`, experimental, new in 1.8).
    ///
    /// A bulk import is not covered by [`Self::with_request_timeout`]: it may
    /// take as long as its body keeps arriving.
    ///
    /// Returns [`ConfigError`] unless the value is positive and at most [`Self::MAX_TIMEOUT`].
    pub fn with_import_stall_timeout(mut self, timeout: Duration) -> Result<Self, ConfigError> {
        self.import_stall_timeout = check_timeout(Setting::ImportStallTimeoutMs, timeout)?;
        Ok(self)
    }

    /// Replaces how long one file operation on the backup directory may take
    /// (`KNOTREL_BACKUP_STALL_TIMEOUT_MS`, experimental, new in 1.9). Call it
    /// before [`Self::with_backup_dir`].
    ///
    /// It is not a limit on a backup or restore, which may take as long as
    /// the storage keeps answering. When it is exceeded the backup, restore,
    /// replace or listing fails and the graph is released: a network file
    /// system that hangs does not hold the graphs.
    ///
    /// Returns [`ConfigError`] unless the value is positive and at most [`Self::MAX_TIMEOUT`].
    pub fn with_backup_stall_timeout(mut self, timeout: Duration) -> Result<Self, ConfigError> {
        self.backup_stall_timeout = check_timeout(Setting::BackupStallTimeoutMs, timeout)?;
        Ok(self)
    }

    /// Returns how long one file operation on the backup directory may take
    /// ([`Self::with_backup_stall_timeout`]).
    pub fn backup_stall_timeout(&self) -> Duration {
        self.backup_stall_timeout
    }

    /// Returns the maximum number of simultaneously served connections.
    pub fn max_connections(&self) -> usize {
        self.max_connections
    }

    /// Returns how long a client may take to send headers or remain idle.
    pub fn header_read_timeout(&self) -> Duration {
        self.header_read_timeout
    }

    /// Returns the limit on receiving a request body and producing its response.
    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    /// Returns the drain deadline applied after a shutdown request.
    pub fn shutdown_timeout(&self) -> Duration {
        self.shutdown_timeout
    }

    /// Returns how long the body of a bulk import may make no progress
    /// (experimental, new in 1.8).
    pub fn import_stall_timeout(&self) -> Duration {
        self.import_stall_timeout
    }

    /// Replaces the immutable graph cardinality limits; zero is valid, None is unlimited.
    pub fn with_graph_limits(mut self, limits: GraphLimits) -> Self {
        self.graph_limits = limits;
        self
    }

    /// Returns the cardinality ceilings for this server's graph instance.
    pub fn graph_limits(&self) -> GraphLimits {
        self.graph_limits
    }

    /// Loads and validates a snapshot of the process environment.
    ///
    /// Recognized variables are `KNOTREL_ADDR` (default `127.0.0.1:8080`),
    /// `KNOTREL_ENGINE` (`compact-bfs` by default, or experimental `ett`, `hdt` or
    /// `cluster-forest`, new in 1.1; see the
    /// [engine selection guide](https://knotrel.github.io/knotrel/choosing-an-engine.html)) and
    /// `KNOTREL_MAX_PENDING_JOBS` (default `32`). `KNOTREL_MAX_NODES` and
    /// `KNOTREL_MAX_EDGES` are nonnegative decimal integers or `unlimited`; absent
    /// means [`Self::DEFAULT_MAX_NODES`] / [`Self::DEFAULT_MAX_EDGES`], zero
    /// forbids new entries. A non-loopback `KNOTREL_ADDR` is rejected unless
    /// `KNOTREL_ALLOW_NON_LOOPBACK` is exactly `true` (`false` is also accepted).
    ///
    /// `KNOTREL_MAX_CONNECTIONS` (default 1024) is a positive integer.
    /// `KNOTREL_HEADER_READ_TIMEOUT_MS` (5000), `KNOTREL_REQUEST_TIMEOUT_MS` (30000) and
    /// `KNOTREL_SHUTDOWN_TIMEOUT_MS` (10000) are positive millisecond counts of at most
    /// one hour, and so is `KNOTREL_IMPORT_STALL_TIMEOUT_MS` (30000, new in
    /// 1.8), how long the body of a bulk import may make no progress.
    /// `KNOTREL_METRICS_ENABLED` and
    /// `KNOTREL_TOPOLOGY_LIFECYCLE` are exactly `true` or `false` (default).
    /// `KNOTREL_MAX_CONCURRENT_QUERIES` (unset by default, meaning no bound) is
    /// a positive integer of at most `KNOTREL_MAX_PENDING_JOBS`; see
    /// [`Self::with_max_concurrent_queries`].
    ///
    /// `KNOTREL_AUTH` (experimental, new in 1.3) is `none` (default) or
    /// `gateway-identity` ([`Self::with_authentication`]), or, new in 1.9,
    /// `client-certificate`, which needs `KNOTREL_TLS=server`,
    /// `KNOTREL_TLS_CLIENT_CA_FILE` and `KNOTREL_AUTH_CERTIFICATE_MAP_FILE`
    /// ([`Authentication::client_certificate`]).
    /// `KNOTREL_AUTH_TRUSTED_PEERS` is an optional comma-separated list of IP
    /// addresses or CIDR ranges ([`crate::auth::GatewayIdentity::with_trusted_peers`]),
    /// accepted only with `KNOTREL_AUTH=gateway-identity`.
    ///
    /// `KNOTREL_RATE_LIMIT` (experimental, new in 1.4) is `off` (default),
    /// `<n>/s` or `<n>/min`, and `KNOTREL_RATE_LIMIT_BURST` (default `n`) a
    /// bucket size; both from 1 to 1 000 000
    /// ([`crate::auth::Authentication::with_rate_limit`]). `KNOTREL_AUDIT`
    /// (experimental, new in 1.4) is `off` (default), `changes` or `all`
    /// ([`crate::auth::Authentication::with_audit`]). A rate limit and an
    /// audit level other than `off` require an identity (`KNOTREL_AUTH` other than `none`);
    /// the burst requires a rate limit.
    ///
    /// `KNOTREL_TENANT_MAX_GRAPHS` (16), `KNOTREL_TENANT_MAX_PENDING_JOBS`
    /// (64) and `KNOTREL_TENANT_MAX_EXECUTING_JOBS` (available parallelism)
    /// are nonnegative integers (the last one positive); see
    /// [`Self::with_tenant_quotas`] (experimental, new in 1.3).
    ///
    /// `KNOTREL_SNAPSHOT_DIR` (experimental, new in 1.3) is a directory path,
    /// accepted only with `KNOTREL_MODE=source_managed`; it is opened and
    /// locked here, after every other setting is validated
    /// ([`Self::with_snapshot_dir`]).
    ///
    /// `KNOTREL_DATA_DIR` (experimental, new in 1.4) is a directory path,
    /// opened, locked and recovered here, last ([`Self::with_data_dir`]);
    /// setting it together with `KNOTREL_SNAPSHOT_DIR` is an error.
    /// `KNOTREL_MAX_GRAPHS` (experimental, new in 1.4) is an integer from 1
    /// to 10 000, default 10 000 ([`Self::with_max_graphs`]).
    /// `KNOTREL_WAL_CHECKPOINT_BYTES` (experimental, new in 1.4) is `0` or an
    /// integer from 1 MiB to 1 TiB, default 64 MiB
    /// ([`Self::with_wal_checkpoint_bytes`]).
    /// `KNOTREL_STORAGE_FORMAT_UPGRADE` (experimental, new in 1.5) is `true`
    /// or `false`, default `false`, and `true` requires `KNOTREL_DATA_DIR`
    /// ([`Self::with_storage_format_upgrade`]).
    /// `KNOTREL_CLUSTER` (experimental, new in 1.5) is `true` or `false`,
    /// default `false` ([`Self::with_cluster`]). `true` requires
    /// `KNOTREL_DATA_DIR`, `KNOTREL_STORAGE_FORMAT_UPGRADE=true`,
    /// `KNOTREL_CLUSTER_NODE_ID`, `KNOTREL_CLUSTER_ADVERTISE_URL`,
    /// `KNOTREL_CLUSTER_INTERNAL_LISTEN` and `KNOTREL_CLUSTER_ETCD_ENDPOINTS`
    /// (comma-separated) with `KNOTREL_CLUSTER_ETCD_CA_FILE`, `_CERT_FILE` and
    /// `_KEY_FILE` ([`ClusterSettings::new`], [`ClusterSettings::with_etcd`]);
    /// `KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS` is optional, default 5000
    /// ([`ClusterSettings::with_cutover_timeout`]). Every `KNOTREL_CLUSTER_*`
    /// variable is refused unless `KNOTREL_CLUSTER=true`.
    ///
    /// `KNOTREL_TLS` (experimental, new in 1.9) is `off` (default) or
    /// `server`, which needs `KNOTREL_TLS_CERT_FILE` and
    /// `KNOTREL_TLS_KEY_FILE` ([`Self::with_tls`]).
    ///
    /// Returns [`ConfigError`] for unknown `KNOTREL_` keys, non-Unicode names
    /// or values in that namespace, unsupported engines and malformed values.
    /// Unrelated environment variables are ignored, and so are the variables
    /// owned by the operational console: every `KNOTREL_CONSOLE_*` name and the
    /// console's deprecated aliases `KNOTREL_UPSTREAM` and
    /// `KNOTREL_UPSTREAM_TIMEOUT`, so that one environment file can configure
    /// both. No server setting uses those names. There is no hot reload.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_variables(std::env::vars_os())
    }

    /// Returns the socket address requested for the standalone listener.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Returns the implementation selected for the empty graph at startup.
    pub fn engine(&self) -> EngineConfig {
        self.engine
    }

    /// Returns the maximum number of admitted queued plus running graph jobs.
    pub fn max_pending_jobs(&self) -> usize {
        self.max_pending_jobs
    }

    // Snapshot first: validation never depends on repeated environment reads.
    fn from_variables(
        variables: impl IntoIterator<Item = (OsString, OsString)>,
    ) -> Result<Self, ConfigError> {
        let mut settings = BTreeMap::new();
        for (name, value) in variables {
            if !name.to_string_lossy().starts_with("KNOTREL_") {
                continue;
            }
            let name = name
                .into_string()
                .map_err(|_| ConfigError("KNOTREL_ setting name must be valid Unicode".into()))?;
            if is_console_variable(&name) {
                continue;
            }
            let Some(setting) = Setting::parse(&name) else {
                return Err(ConfigError(format!("unknown setting: {name}")));
            };
            let value = value
                .into_string()
                .map_err(|_| ConfigError(format!("{name} must be valid Unicode")))?;
            settings.insert(setting, value);
        }
        let defaults = Self::default();
        let address = match settings.get(&Setting::Address) {
            Some(value) => value.parse().map_err(|_| {
                ConfigError(format!(
                    "{} must be an IP socket address such as 127.0.0.1:8080",
                    Setting::Address
                ))
            })?,
            None => defaults.address,
        };
        let allow_non_loopback = match settings.get(&Setting::AllowNonLoopback).map(String::as_str)
        {
            None | Some("false") => false,
            Some("true") => true,
            Some(_) => {
                return Err(ConfigError(format!(
                    "{} must be true or false",
                    Setting::AllowNonLoopback
                )));
            }
        };
        let metrics_enabled = match settings.get(&Setting::MetricsEnabled).map(String::as_str) {
            None | Some("false") => false,
            Some("true") => true,
            Some(_) => {
                return Err(ConfigError(format!(
                    "{} must be true or false",
                    Setting::MetricsEnabled
                )));
            }
        };
        let topology_lifecycle = match settings
            .get(&Setting::TopologyLifecycle)
            .map(String::as_str)
        {
            None | Some("false") => false,
            Some("true") => true,
            Some(_) => {
                return Err(ConfigError(format!(
                    "{} must be true or false",
                    Setting::TopologyLifecycle
                )));
            }
        };
        let inspection = match settings.get(&Setting::Inspection).map(String::as_str) {
            None | Some("false") => false,
            Some("true") => true,
            Some(_) => {
                return Err(ConfigError(format!(
                    "{} must be true or false",
                    Setting::Inspection
                )));
            }
        };
        let engine = match settings.get(&Setting::Engine).map(String::as_str) {
            None | Some("compact-bfs") => EngineConfig::CompactBfs,
            Some("ett") => EngineConfig::EulerTour,
            Some("hdt") => EngineConfig::Hdt,
            Some("cluster-forest") => EngineConfig::ClusterForest,
            Some(_) => {
                return Err(ConfigError(format!(
                    "{} must be compact-bfs, ett, hdt or cluster-forest",
                    Setting::Engine
                )));
            }
        };
        let durable_default_graph =
            settings.get(&Setting::Mode).map(String::as_str) == Some("durable");
        let mode = match settings.get(&Setting::Mode).map(String::as_str) {
            None | Some("standalone" | "durable") => ServerMode::Standalone,
            Some("source_managed") | Some("source-managed") => ServerMode::SourceManaged,
            Some(_) => {
                return Err(ConfigError(format!(
                    "{} must be standalone, source_managed, source-managed or durable",
                    Setting::Mode
                )));
            }
        };
        let max_import_body_bytes = match settings.get(&Setting::MaxImportBodyBytes) {
            Some(value) => parse_decimal(Setting::MaxImportBodyBytes, value)?,
            None => defaults.max_import_body_bytes,
        };
        let dedup_window_size = match settings.get(&Setting::DedupWindowSize) {
            Some(value) => parse_decimal(Setting::DedupWindowSize, value)?,
            None => defaults.dedup_window_size,
        };
        let trusted_peers = settings
            .get(&Setting::AuthTrustedPeers)
            .map(|value| parse_peers(value))
            .transpose()?;
        let authentication = match settings.get(&Setting::Auth).map(String::as_str) {
            None | Some("none" | "client-certificate") if trusted_peers.is_some() => {
                return Err(ConfigError(format!(
                    "{} requires {}=gateway-identity",
                    Setting::AuthTrustedPeers,
                    Setting::Auth
                )));
            }
            None | Some("none") => Authentication::none(),
            Some("gateway-identity") => {
                let gateway = GatewayIdentity::new();
                Authentication::gateway_identity(match trusted_peers {
                    Some(peers) => gateway.with_trusted_peers(peers),
                    None => gateway,
                })
            }
            Some("client-certificate") => client_certificate_settings(&settings)?,
            Some(_) => {
                return Err(ConfigError(format!(
                    "{} must be none, gateway-identity or client-certificate",
                    Setting::Auth
                )));
            }
        };
        if authentication.client_certificates().is_none()
            && let Some(key) = [Setting::TlsClientCaFile, Setting::AuthCertificateMapFile]
                .iter()
                .find(|key| settings.contains_key(key))
        {
            return Err(ConfigError(format!(
                "{key} requires {}=client-certificate",
                Setting::Auth
            )));
        }
        let authentication = with_controls(authentication, &settings)?;
        let max_concurrent_queries = settings
            .get(&Setting::MaxConcurrentQueries)
            .map(|value| parse_decimal(Setting::MaxConcurrentQueries, value))
            .transpose()?;
        let tenant_quota = |key: Setting, default: usize| -> Result<usize, ConfigError> {
            settings
                .get(&key)
                .map_or(Ok(default), |value| parse_decimal(key, value))
        };
        let tenant_max_graphs = tenant_quota(
            Setting::TenantMaxGraphs,
            defaults.tenant_quotas.max_graphs(),
        )?;
        let tenant_max_pending_jobs = tenant_quota(
            Setting::TenantMaxPendingJobs,
            defaults.tenant_quotas.max_pending_jobs(),
        )?;
        let tenant_max_executing_jobs = tenant_quota(
            Setting::TenantMaxExecutingJobs,
            defaults.tenant_quotas.max_executing_jobs(),
        )?;
        let feeder_reserved_jobs = match settings.get(&Setting::FeederReservedJobs) {
            Some(value) => parse_decimal(Setting::FeederReservedJobs, value)?,
            None => defaults.feeder_reserved_jobs,
        };
        let max_pending_jobs = match settings.get(&Setting::MaxPendingJobs) {
            Some(value) => {
                if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(ConfigError(format!(
                        "{} must be a positive decimal integer",
                        Setting::MaxPendingJobs
                    )));
                }
                value.parse().map_err(|_| {
                    ConfigError(format!("{} is out of range", Setting::MaxPendingJobs))
                })?
            }
            None => defaults.max_pending_jobs,
        };
        let parse_limit =
            |key: Setting, default: Option<usize>| -> Result<Option<usize>, ConfigError> {
                settings.get(&key).map_or(Ok(default), |value| {
                    if value == "unlimited" {
                        return Ok(None);
                    }
                    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
                        return Err(ConfigError(format!(
                            "{key} must be a nonnegative decimal integer or unlimited"
                        )));
                    }
                    value
                        .parse()
                        .map(Some)
                        .map_err(|_| ConfigError(format!("{key} is out of range")))
                })
            };
        let limits = GraphLimits {
            max_nodes: parse_limit(Setting::MaxNodes, Self::DEFAULT_GRAPH_LIMITS.max_nodes)?,
            max_edges: parse_limit(Setting::MaxEdges, Self::DEFAULT_GRAPH_LIMITS.max_edges)?,
        };
        let max_connections = match settings.get(&Setting::MaxConnections) {
            Some(value) => parse_decimal(Setting::MaxConnections, value)?,
            None => defaults.max_connections,
        };
        let timeout = |key: Setting, default: Duration| -> Result<Duration, ConfigError> {
            match settings.get(&key) {
                Some(value) => Ok(Duration::from_millis(
                    parse_decimal(key, value)?
                        .try_into()
                        .map_err(|_| ConfigError(format!("{key} is out of range")))?,
                )),
                None => Ok(default),
            }
        };
        let config = Self::build(address, allow_non_loopback, engine, max_pending_jobs)?
            .with_mode(mode)
            .with_authentication(authentication)
            .with_metrics_enabled(metrics_enabled)
            .with_topology_lifecycle(topology_lifecycle)?
            .with_inspection(inspection)
            .with_max_import_body_bytes(max_import_body_bytes)?
            .with_dedup_window_size(dedup_window_size)?
            .with_feeder_reserved_jobs(feeder_reserved_jobs)?
            .with_max_concurrent_queries(max_concurrent_queries)?
            .with_tenant_quotas(
                tenant_max_graphs,
                tenant_max_pending_jobs,
                tenant_max_executing_jobs,
            )?
            .with_graph_limits(limits)
            .with_max_connections(max_connections)?
            .with_header_read_timeout(timeout(
                Setting::HeaderReadTimeoutMs,
                defaults.header_read_timeout,
            )?)?
            .with_request_timeout(timeout(
                Setting::RequestTimeoutMs,
                defaults.request_timeout,
            )?)?
            .with_shutdown_timeout(timeout(
                Setting::ShutdownTimeoutMs,
                defaults.shutdown_timeout,
            )?)?
            .with_import_stall_timeout(timeout(
                Setting::ImportStallTimeoutMs,
                defaults.import_stall_timeout,
            )?)?
            .with_backup_stall_timeout(timeout(
                Setting::BackupStallTimeoutMs,
                defaults.backup_stall_timeout,
            )?)?;
        let config = match settings.get(&Setting::WalCheckpointBytes) {
            // Saturated: anything over the limit is refused the same way.
            Some(value) => config.with_wal_checkpoint_bytes(
                u64::try_from(parse_decimal(Setting::WalCheckpointBytes, value)?)
                    .unwrap_or(u64::MAX),
            )?,
            None => config,
        };
        let config = with_memory_settings(config, &settings)?;
        let config = match settings.get(&Setting::MaxGraphs) {
            // Saturated: anything over the limit is refused the same way.
            Some(value) => config.with_max_graphs(
                u64::try_from(parse_decimal(Setting::MaxGraphs, value)?).unwrap_or(u64::MAX),
            )?,
            None => config,
        };
        let config = match settings
            .get(&Setting::StorageFormatUpgrade)
            .map(String::as_str)
        {
            None | Some("false") => config,
            Some("true") if settings.contains_key(&Setting::DataDir) => {
                config.with_storage_format_upgrade(true)
            }
            Some("true") => {
                return Err(ConfigError(format!(
                    "{} requires {}: only a data directory is upgraded",
                    Setting::StorageFormatUpgrade,
                    Setting::DataDir
                )));
            }
            Some(_) => {
                return Err(ConfigError(format!(
                    "{} must be true or false",
                    Setting::StorageFormatUpgrade
                )));
            }
        };
        let config = if durable_default_graph {
            if !settings.contains_key(&Setting::DataDir) {
                return Err(ConfigError(format!(
                    "{}=durable needs {}: a durable default graph is never kept in memory only",
                    Setting::Mode,
                    Setting::DataDir
                )));
            }
            config.with_durable_default_graph()?
        } else {
            config
        };
        let config = with_tls_settings(config, &settings)?;
        // Validated before any directory is opened, attached after.
        let cluster = cluster_settings(&settings, config.address)?;
        // Last: opening a directory has effects (creation, lock), so it
        // happens only once every other setting is valid.
        let config = match (
            settings.get(&Setting::SnapshotDir),
            settings.get(&Setting::DataDir),
        ) {
            (Some(_), Some(_)) => Err(both_directories()),
            (Some(dir), None) => config.with_snapshot_dir(dir),
            (None, Some(dir)) => config.with_data_dir(dir),
            (None, None) => Ok(config),
        }?;
        let config = match settings.get(&Setting::BackupDir) {
            // A cluster node serves its graphs without it (ADR 0054).
            Some(dir) if cluster.is_some() => {
                let limit = config
                    .backup_stall_timeout
                    .min(ServerConfig::BACKUP_DIR_START_WAIT);
                config.backup_dir_resolved(dir.into(), limit, true)?
            }
            Some(dir) => config.with_backup_dir(dir)?,
            None => config,
        };
        match cluster {
            Some(cluster) => config.with_cluster(cluster),
            None => Ok(config),
        }
    }
}

/// The authentication of `KNOTREL_AUTH=client-certificate`: it needs TLS on
/// the client listener, the client CAs and the certificate map.
fn client_certificate_settings(
    settings: &BTreeMap<Setting, String>,
) -> Result<Authentication, ConfigError> {
    let selected = format!("{}=client-certificate", Setting::Auth);
    if settings.get(&Setting::Tls).map(String::as_str) != Some("server") {
        return Err(ConfigError(format!(
            "{selected} requires {}=server",
            Setting::Tls
        )));
    }
    let [ca, map] = [Setting::TlsClientCaFile, Setting::AuthCertificateMapFile].map(|key| {
        settings
            .get(&key)
            .ok_or_else(|| ConfigError(format!("{selected} needs {key}")))
    });
    let cluster = settings.get(&Setting::Cluster).map(String::as_str) == Some("true");
    crate::auth::ClientCertificates::load_with(ca?.into(), map?.into(), cluster)
        .map(Authentication::client_certificate)
        .map_err(|error| ConfigError(format!("{selected}: {error}")))
}

/// Applies `KNOTREL_TLS` and its files to `config`: the files are required
/// with `server` and refused with `off`.
fn with_tls_settings(
    config: ServerConfig,
    settings: &BTreeMap<Setting, String>,
) -> Result<ServerConfig, ConfigError> {
    const FILES: [Setting; 2] = [Setting::TlsCertFile, Setting::TlsKeyFile];
    match settings.get(&Setting::Tls).map(String::as_str) {
        None | Some("off") => match FILES.iter().find(|key| settings.contains_key(key)) {
            Some(key) => Err(ConfigError(format!(
                "{key} requires {}=server",
                Setting::Tls
            ))),
            None => Ok(config),
        },
        Some("server") => {
            let [cert, key] = FILES.map(|key| {
                settings
                    .get(&key)
                    .ok_or_else(|| ConfigError(format!("{}=server needs {key}", Setting::Tls)))
            });
            config.with_tls(cert?, key?)
        }
        Some(_) => Err(ConfigError(format!(
            "{} must be off or server",
            Setting::Tls
        ))),
    }
}

/// Attaches `KNOTREL_RATE_LIMIT`, `KNOTREL_RATE_LIMIT_BURST` and
/// `KNOTREL_AUDIT` to `authentication`. Both controls need a verified
/// identity, so they are refused with `KNOTREL_AUTH=none`.
fn with_controls(
    authentication: Authentication,
    settings: &BTreeMap<Setting, String>,
) -> Result<Authentication, ConfigError> {
    let requires_auth = |key: Setting| {
        ConfigError(format!(
            "{key} requires {} with a verified identity (gateway-identity or client-certificate)",
            Setting::Auth
        ))
    };
    let rate_limit = match settings.get(&Setting::RateLimit).map(String::as_str) {
        None | Some("off") => None,
        Some(value) => Some(value.parse::<RateLimit>().map_err(|_| {
            ConfigError(format!(
                "{} must be off, <n>/s or <n>/min with n from 1 to {}",
                Setting::RateLimit,
                RateLimit::MAX_REQUESTS
            ))
        })?),
    };
    let invalid_burst = || {
        ConfigError(format!(
            "{} must be between 1 and {}",
            Setting::RateLimitBurst,
            RateLimit::MAX_REQUESTS
        ))
    };
    let authentication = match (rate_limit, settings.get(&Setting::RateLimitBurst)) {
        (None, Some(_)) => {
            return Err(ConfigError(format!(
                "{} requires {}",
                Setting::RateLimitBurst,
                Setting::RateLimit
            )));
        }
        (None, None) => authentication,
        (Some(limit), burst) => {
            let limit = match burst {
                // Digits only, so `+5` is refused like `5x`.
                Some(burst) => burst
                    .bytes()
                    .all(|b| b.is_ascii_digit())
                    .then(|| burst.parse::<u32>().ok())
                    .flatten()
                    .and_then(|burst| limit.with_burst(burst).ok())
                    .ok_or_else(invalid_burst)?,
                None => limit,
            };
            authentication
                .with_rate_limit(limit)
                .map_err(|_| requires_auth(Setting::RateLimit))?
        }
    };
    let audit = match settings.get(&Setting::Audit) {
        None => AuditLevel::Off,
        Some(value) => value
            .parse::<AuditLevel>()
            .map_err(|_| ConfigError(format!("{} must be off, changes or all", Setting::Audit)))?,
    };
    authentication
        .with_audit(audit)
        .map_err(|_| requires_auth(Setting::Audit))
}

/// A nonempty comma-separated list of IP addresses or CIDR ranges.
fn parse_peers(value: &str) -> Result<Vec<PeerRange>, ConfigError> {
    let invalid = || {
        ConfigError(format!(
            "{} must be a comma-separated list of IP addresses or CIDR ranges",
            Setting::AuthTrustedPeers
        ))
    };
    // `split` yields at least one entry, and an empty entry fails to parse,
    // so the list is never empty.
    value
        .split(',')
        .map(|entry| entry.trim().parse::<PeerRange>().map_err(|_| invalid()))
        .collect()
}

// Strict ASCII decimal: no sign, whitespace, separators or empty strings.
/// The refusal of `KNOTREL_SNAPSHOT_DIR` together with `KNOTREL_DATA_DIR`.
fn both_directories() -> ConfigError {
    ConfigError(format!(
        "{} and {} cannot both be set: with a data directory, the default \
         graph's snapshots are in graphs/default/snapshots/",
        Setting::SnapshotDir,
        Setting::DataDir
    ))
}

fn parse_decimal(key: Setting, value: &str) -> Result<usize, ConfigError> {
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ConfigError(format!(
            "{key} must be a positive decimal integer"
        )));
    }
    value
        .parse()
        .map_err(|_| ConfigError(format!("{key} is out of range")))
}

/// A nonzero budget for `key`.
fn nonzero_budget(key: Setting, bytes: u64) -> Result<u64, ConfigError> {
    if bytes == 0 {
        return Err(ConfigError(format!(
            "{key} must be a positive number of bytes"
        )));
    }
    Ok(bytes)
}

/// Applies the memory budget and residency settings of `settings` to
/// `config`. The tenant and graph budgets, the loads, the cooldown and the
/// watermarks need `KNOTREL_MEMORY_BUDGET`: without it residency is off, so
/// they would silently do nothing.
fn with_memory_settings(
    config: ServerConfig,
    settings: &BTreeMap<Setting, String>,
) -> Result<ServerConfig, ConfigError> {
    const DEPENDENT: [Setting; 7] = [
        Setting::TenantMemoryBudget,
        Setting::GraphMemoryBudget,
        Setting::MaxConcurrentLoads,
        Setting::MaxQueuedLoads,
        Setting::ResidencyCooldownMs,
        Setting::MemoryHighWatermark,
        Setting::MemoryLowWatermark,
    ];
    let Some(global) = settings.get(&Setting::MemoryBudget) else {
        return match DEPENDENT.into_iter().find(|key| settings.contains_key(key)) {
            Some(key) => Err(ConfigError(format!(
                "{key} requires {}",
                Setting::MemoryBudget
            ))),
            None => Ok(config),
        };
    };
    // A value beyond usize is refused as out of range by `parse_decimal`;
    // usize is at most 64 bits, so the conversion never saturates.
    let bytes = |key: Setting, value: &str| -> Result<u64, ConfigError> {
        Ok(u64::try_from(parse_decimal(key, value)?).unwrap_or(u64::MAX))
    };
    let mut config = config.with_memory_budget(bytes(Setting::MemoryBudget, global)?)?;
    if let Some(value) = settings.get(&Setting::TenantMemoryBudget) {
        config = config.with_tenant_memory_budget(bytes(Setting::TenantMemoryBudget, value)?)?;
    }
    if let Some(value) = settings.get(&Setting::GraphMemoryBudget) {
        config = config.with_graph_memory_budget(bytes(Setting::GraphMemoryBudget, value)?)?;
    }
    let count = |key: Setting, default: usize| -> Result<usize, ConfigError> {
        settings
            .get(&key)
            .map_or(Ok(default), |value| parse_decimal(key, value))
    };
    let concurrent = count(Setting::MaxConcurrentLoads, config.max_concurrent_loads())?;
    let queued = count(Setting::MaxQueuedLoads, config.max_queued_loads())?;
    config = config.with_graph_loads(concurrent, queued)?;
    if let Some(value) = settings.get(&Setting::ResidencyCooldownMs) {
        let millis = bytes(Setting::ResidencyCooldownMs, value)?;
        config = config.with_residency_cooldown(Duration::from_millis(millis))?;
    }
    let (high, low) = config.memory_watermarks();
    let percent = |key: Setting, default: u8| -> Result<u8, ConfigError> {
        settings.get(&key).map_or(Ok(default), |value| {
            // Anything over 255 is out of range like anything over 100.
            Ok(u8::try_from(parse_decimal(key, value)?).unwrap_or(u8::MAX))
        })
    };
    config.with_memory_watermarks(
        percent(Setting::MemoryHighWatermark, high)?,
        percent(Setting::MemoryLowWatermark, low)?,
    )
}

fn check_connections(limit: usize) -> Result<usize, ConfigError> {
    if limit == 0 || limit > ServerConfig::MAX_CONNECTIONS_LIMIT {
        return Err(ConfigError(format!(
            "{} must be between 1 and {}",
            Setting::MaxConnections,
            ServerConfig::MAX_CONNECTIONS_LIMIT
        )));
    }
    Ok(limit)
}

fn check_import_body_bytes(bytes: usize) -> Result<usize, ConfigError> {
    if bytes == 0 || bytes > ServerConfig::MAX_IMPORT_BODY_LIMIT {
        return Err(ConfigError(format!(
            "{} must be between 1 and {}",
            Setting::MaxImportBodyBytes,
            ServerConfig::MAX_IMPORT_BODY_LIMIT
        )));
    }
    Ok(bytes)
}

fn check_dedup_window_size(size: usize) -> Result<usize, ConfigError> {
    if size == 0 || size > ServerConfig::MAX_DEDUP_WINDOW_SIZE {
        return Err(ConfigError(format!(
            "{} must be between 1 and {}",
            Setting::DedupWindowSize,
            ServerConfig::MAX_DEDUP_WINDOW_SIZE
        )));
    }
    Ok(size)
}

fn check_timeout(key: Setting, timeout: Duration) -> Result<Duration, ConfigError> {
    if timeout.is_zero() || timeout > ServerConfig::MAX_TIMEOUT {
        return Err(ConfigError(format!(
            "{key} must be between 1 and {} milliseconds",
            ServerConfig::MAX_TIMEOUT.as_millis()
        )));
    }
    Ok(timeout)
}

/// How the placement of new graphs spreads them over the nodes of a cluster
/// (`KNOTREL_CLUSTER_ANTI_AFFINITY`, experimental, new in 1.5). In every
/// case a graph goes only to a node with room for it.
///
/// ```
/// use knotrel_server::{AntiAffinity, ClusterSettings};
///
/// let cluster = ClusterSettings::new("n1", "https://n1.example", "10.0.0.1:7000".parse()?)?
///     .with_anti_affinity(AntiAffinity::Tenant)
///     .with_tenant_max_graphs(500)?;
/// assert_eq!(cluster.anti_affinity(), AntiAffinity::Tenant);
/// assert_eq!(cluster.tenant_max_graphs(), Some(500));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AntiAffinity {
    /// `none`: the receiving node keeps a new graph when it has room, else
    /// the node with the most room takes it.
    #[default]
    None,
    /// `tenant`: a new graph goes to the node with room that holds the
    /// fewest of its tenant's graphs (the receiving node, then the node with
    /// the most room, on a tie), so one node's loss takes as few of a
    /// tenant's graphs as possible.
    Tenant,
}

impl AntiAffinity {
    /// The setting's value: `none` or `tenant`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Tenant => "tenant",
        }
    }

    /// Parses a value of `KNOTREL_CLUSTER_ANTI_AFFINITY`.
    pub fn parse(value: &str) -> Option<Self> {
        [Self::None, Self::Tenant]
            .into_iter()
            .find(|anti_affinity| anti_affinity.as_str() == value)
    }
}

/// Whether the copies of a graph must be in different zones
/// (`KNOTREL_CLUSTER_REPLICA_ZONES`, experimental, new in 1.9). A node states
/// its zone with `KNOTREL_CLUSTER_ZONE`.
///
/// ```
/// use knotrel_server::{ClusterSettings, ReplicaZones};
///
/// let cluster = ClusterSettings::new("n1", "https://n1.example", "10.0.0.1:7000".parse()?)?
///     .with_zone("rack-1")?
///     .with_replica_zones(ReplicaZones::Required)
///     .with_max_replicas(20);
/// assert_eq!(cluster.zone(), Some("rack-1"));
/// assert_eq!(cluster.replica_zones(), ReplicaZones::Required);
/// assert_eq!(cluster.max_replicas(), Some(20));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReplicaZones {
    /// `preferred`: different zones where the nodes with room allow it.
    #[default]
    Preferred,
    /// `required`: a graph is not replicated unless every copy, the leader's
    /// included, is in a zone of its own.
    Required,
}

impl ReplicaZones {
    /// The setting's value: `preferred` or `required`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Preferred => "preferred",
            Self::Required => "required",
        }
    }

    /// Parses a value of `KNOTREL_CLUSTER_REPLICA_ZONES`.
    pub fn parse(value: &str) -> Option<Self> {
        [Self::Preferred, Self::Required]
            .into_iter()
            .find(|zones| zones.as_str() == value)
    }
}

/// How far the replicas of a graph may fall behind its leader (experimental,
/// new in 1.9, [ADR 0039] decision 6 and [ADR 0041] decision 6). The defaults
/// are initial values.
///
/// ```
/// use knotrel_server::{ClusterSettings, ReplicationLimits};
///
/// let limits = ReplicationLimits {
///     max_lag_records: 1_000,
///     ..ReplicationLimits::default()
/// };
/// let cluster = ClusterSettings::new("n1", "https://n1.example", "10.0.0.1:7000".parse()?)?
///     .with_replication_limits(limits)?;
/// assert_eq!(cluster.replication_limits().max_lag_records, 1_000);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// [ADR 0039]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0039-replication-acknowledgement-levels.md
/// [ADR 0041]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0041-replica-lifecycle-and-placement.md
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicationLimits {
    /// `KNOTREL_CLUSTER_REPLICA_LAG_TIMEOUT_MS`: how long a member of the
    /// in-sync set may go without the leader's whole log before it is removed
    /// from the set. 2 s to 60 s; 5 s by default.
    pub lag_timeout: Duration,
    /// `KNOTREL_CLUSTER_REPLICA_MAX_LAG_RECORDS`: at level `leader`, how many
    /// records may be on no replica before writes are refused. At least 1;
    /// 10 000 by default.
    pub max_lag_records: u64,
    /// `KNOTREL_CLUSTER_REPLICA_MAX_LAG_BYTES`: the same for the bytes of
    /// those records in the log. At least 1; 64 MiB by default.
    pub max_lag_bytes: u64,
    /// `KNOTREL_CLUSTER_REPLICA_MAX_LAG_MS`: the same for the time since the
    /// oldest of those records was synced. 1 ms to 1 h; 5 s by default.
    pub max_lag: Duration,
    /// `KNOTREL_CLUSTER_REPLICA_MAX_RETAINED_BYTES`: how much of its log the
    /// leader keeps for a replica that is behind. Past it, the replica may
    /// have to copy the graph again. At least 1 MiB; 1 GiB by default.
    pub max_retained_bytes: u64,
}

impl Default for ReplicationLimits {
    fn default() -> Self {
        Self {
            lag_timeout: Duration::from_secs(5),
            max_lag_records: 10_000,
            max_lag_bytes: 64 << 20,
            max_lag: Duration::from_secs(5),
            max_retained_bytes: 1 << 30,
        }
    }
}

/// How a cluster node authenticates to etcd (`KNOTREL_CLUSTER_ETCD_AUTH`,
/// experimental, new in 1.8, [ADR 0035]). The node's etcd user is its node
/// identifier, and its password is read from
/// `KNOTREL_CLUSTER_ETCD_PASSWORD_FILE`.
///
/// ```
/// use knotrel_server::{ClusterSettings, EtcdAuthMode};
///
/// let cluster = ClusterSettings::new("n1", "https://n1.example", "10.0.0.1:7000".parse()?)?
///     .with_etcd_auth(EtcdAuthMode::Password, Some("/etc/knotrel/etcd-password".into()))?;
/// assert_eq!(cluster.etcd_auth(), EtcdAuthMode::Password);
/// assert_eq!(EtcdAuthMode::parse("transition"), Some(EtcdAuthMode::Transition));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// [ADR 0035]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum EtcdAuthMode {
    /// `none`: no etcd user; etcd must have authentication off, as in 1.7.
    #[default]
    None,
    /// `password`: the node authenticates as its etcd user and sends a
    /// token with every request. If etcd's authentication is turned off
    /// without the operator's rollback record, the node stops serving and
    /// writing, and reports not ready; with authentication off at startup,
    /// it refuses to start.
    Password,
    /// `transition`: migration mode. While etcd has authentication off, the
    /// node works without a token and logs a warning. Once it has
    /// authenticated, it records that in its data directory and behaves as
    /// `password`, even after a restart.
    Transition,
}

impl EtcdAuthMode {
    /// The setting's value: `none`, `password` or `transition`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Password => "password",
            Self::Transition => "transition",
        }
    }

    /// Parses a value of `KNOTREL_CLUSTER_ETCD_AUTH`.
    pub fn parse(value: &str) -> Option<Self> {
        [Self::None, Self::Password, Self::Transition]
            .into_iter()
            .find(|mode| mode.as_str() == value)
    }
}

/// How a cluster node protects its internal listener and its requests to
/// other nodes' (`KNOTREL_CLUSTER_INTERNAL_TLS`, experimental, new in 1.8,
/// [ADR 0034]).
///
/// ```
/// use knotrel_server::InternalTlsMode;
///
/// assert_eq!(InternalTlsMode::default(), InternalTlsMode::Off);
/// assert_eq!(InternalTlsMode::parse("mutual"), Some(InternalTlsMode::Mutual));
/// assert_eq!(InternalTlsMode::Mutual.as_str(), "mutual");
/// ```
///
/// [ADR 0034]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0034-internal-listener-mutual-tls.md
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum InternalTlsMode {
    /// `off`: plain HTTP, as in 1.7. The deployment must keep the internal
    /// network private and protect its traffic (a service mesh, an
    /// encrypted overlay).
    #[default]
    Off,
    /// `mutual`: TLS 1.3 with a certificate on both ends. Each node checks
    /// that the other's certificate names the host of that node's
    /// registered internal URL, and never falls back to plain HTTP.
    /// Requires etcd authentication ([`EtcdAuthMode::Password`]).
    Mutual,
}

impl InternalTlsMode {
    /// The setting's value: `off` or `mutual`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Mutual => "mutual",
        }
    }

    /// Parses a value of `KNOTREL_CLUSTER_INTERNAL_TLS`.
    pub fn parse(value: &str) -> Option<Self> {
        [Self::Off, Self::Mutual]
            .into_iter()
            .find(|mode| mode.as_str() == value)
    }
}

/// Cluster mode settings (experimental, new in 1.5, [ADR 0024]): this
/// node's identity, the client URL returned in owner hints, the internal
/// listener for migration traffic, the etcd control plane, the bound of
/// a planned move's write cutover, and the placement of new graphs (a
/// cluster-wide tenant quota, anti-affinity). Attach them with
/// [`ServerConfig::with_cluster`]; [`ServerConfig::from_env`] reads them
/// from the `KNOTREL_CLUSTER_*` variables.
///
/// ```
/// use knotrel_server::ClusterSettings;
/// use std::time::Duration;
///
/// let cluster = ClusterSettings::new("n1", "https://n1.example:8080/", "10.0.0.1:7000".parse()?)?
///     .with_cutover_timeout(Duration::from_secs(2))?;
/// assert_eq!(cluster.node_id(), "n1");
/// assert_eq!(cluster.advertise_url(), "https://n1.example:8080");
/// assert_eq!(cluster.cutover_timeout(), Duration::from_secs(2));
/// assert!(ClusterSettings::new("n/1", "https://n1.example", "10.0.0.1:7000".parse()?).is_err());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// [ADR 0024]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0024-whole-graph-distribution.md
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterSettings {
    node_id: ClusterNodeId,
    advertise_url: String,
    internal_listen: SocketAddr,
    internal_advertise_url: Option<String>,
    etcd: Option<EtcdSettings>,
    etcd_auth: EtcdAuthMode,
    etcd_password_file: Option<std::path::PathBuf>,
    /// etcd's `--max-txn-ops`, as `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` states it.
    etcd_max_txn_ops: usize,
    /// The node's handover-receipt key (`KNOTREL_CLUSTER_SIGNING_KEY_FILE`).
    signing_key_file: Option<std::path::PathBuf>,
    cutover_timeout: Duration,
    tenant_max_graphs: Option<u64>,
    anti_affinity: AntiAffinity,
    replication_limits: ReplicationLimits,
    zone: Option<String>,
    replica_zones: ReplicaZones,
    max_replicas: Option<u64>,
    /// `KNOTREL_CLUSTER_INTERNAL_TLS` and, with `mutual`, its files.
    internal_tls: InternalTlsMode,
    internal_tls_files: Option<crate::internal::tls::TlsFiles>,
    /// Whether cluster-scope backup discovery is enabled without internal
    /// mutual TLS, which only tests set (`with_backup_discovery_for_test`);
    /// ADR 0046 enables it with `mutual` regardless.
    backup_discovery: bool,
    /// Whether this node's internal client connects every peer at
    /// 127.0.0.1, so tests can name nodes by hosts that do not resolve.
    #[cfg(test)]
    internal_loopback: bool,
    /// Whether the node runs without background tasks on etcd, as with
    /// [`Self::with_control_plane_for_test`] and `background` false
    /// (test instrumentation).
    #[cfg(test)]
    idle: bool,
    /// The connection to the control plane: built from `etcd` by
    /// [`ServerConfig::with_cluster`], or injected by a test.
    link: Option<crate::cluster::ControlPlaneLink>,
}

/// The etcd control plane of [`ClusterSettings::with_etcd`]: validated
/// `https://host:port` origins and the paths of the TLS client credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EtcdSettings {
    pub(crate) endpoints: Vec<String>,
    pub(crate) ca_file: std::path::PathBuf,
    pub(crate) cert_file: std::path::PathBuf,
    pub(crate) key_file: std::path::PathBuf,
}

impl ClusterSettings {
    /// Default bound of the write cutover of a planned move
    /// (`KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS`): 5 seconds ([ADR 0028]).
    ///
    /// [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md
    pub const DEFAULT_CUTOVER_TIMEOUT: Duration = Duration::from_secs(5);
    /// Largest accepted cutover bound: 60 seconds. Writes to a moving graph
    /// are suspended for up to this long.
    pub const MAX_CUTOVER_TIMEOUT: Duration = Duration::from_secs(60);
    /// Largest number of etcd endpoints (`KNOTREL_CLUSTER_ETCD_ENDPOINTS`).
    pub const MAX_ETCD_ENDPOINTS: usize = 16;

    /// Validates this node's identity and listeners, with the default
    /// cutover bound and no control plane yet.
    ///
    /// - `node_id` (`KNOTREL_CLUSTER_NODE_ID`): 1 to 64 ASCII letters,
    ///   digits, `.`, `_` and `-`, unique in the cluster.
    /// - `advertise_url` (`KNOTREL_CLUSTER_ADVERTISE_URL`): the `http://` or
    ///   `https://` origin where clients reach this node, such as
    ///   `https://n1.example:8080`. Owner hints name it, so it must reach
    ///   this node's client listener (directly or through a proxy). It has no
    ///   user information, path, query or fragment; a single trailing `/` is
    ///   removed.
    /// - `internal_listen` (`KNOTREL_CLUSTER_INTERNAL_LISTEN`): the socket
    ///   address of the internal listener for migration traffic, on a
    ///   network that only cluster nodes reach ([ADR 0029]). It is never
    ///   named in a hint or in `GET /v1/info`.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming the variable whose value is invalid.
    ///
    /// [ADR 0029]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md
    pub fn new(
        node_id: &str,
        advertise_url: &str,
        internal_listen: SocketAddr,
    ) -> Result<Self, ConfigError> {
        let node_id = ClusterNodeId::new(node_id).map_err(|_| {
            ConfigError(format!(
                "{} must be 1 to {} ASCII letters, digits, '.', '_' or '-'",
                Setting::ClusterNodeId,
                ClusterNodeId::MAX_LEN,
            ))
        })?;
        let advertise_url = parse_origin(Setting::ClusterAdvertiseUrl, advertise_url, false)?;
        Ok(Self {
            node_id,
            advertise_url,
            internal_listen,
            internal_advertise_url: None,
            etcd: None,
            etcd_auth: EtcdAuthMode::None,
            etcd_password_file: None,
            etcd_max_txn_ops: knotrel_cluster::DEFAULT_MAX_TXN_OPS,
            signing_key_file: None,
            cutover_timeout: Self::DEFAULT_CUTOVER_TIMEOUT,
            tenant_max_graphs: None,
            anti_affinity: AntiAffinity::None,
            replication_limits: ReplicationLimits::default(),
            zone: None,
            replica_zones: ReplicaZones::Preferred,
            max_replicas: None,
            internal_tls: InternalTlsMode::Off,
            internal_tls_files: None,
            backup_discovery: false,
            #[cfg(test)]
            internal_loopback: false,
            #[cfg(test)]
            idle: false,
            link: None,
        })
    }

    /// Uses the etcd cluster at `endpoints` as the control plane
    /// ([ADR 0025]), authenticated with TLS client certificates:
    /// `ca_file` holds the certificate authorities that sign etcd's server
    /// certificates, `cert_file` this node's client certificate chain and
    /// `key_file` its private key, all PEM (`KNOTREL_CLUSTER_ETCD_ENDPOINTS`,
    /// `_CA_FILE`, `_CERT_FILE`, `_KEY_FILE`). The files are read by
    /// [`ServerConfig::with_cluster`], not here.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_CLUSTER_ETCD_ENDPOINTS` unless there
    /// are 1 to [`Self::MAX_ETCD_ENDPOINTS`] distinct `https://host:port`
    /// origins, or naming the file variable whose path is empty.
    ///
    /// [ADR 0025]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0025-etcd-control-plane.md
    pub fn with_etcd(
        mut self,
        endpoints: Vec<String>,
        ca_file: impl Into<std::path::PathBuf>,
        cert_file: impl Into<std::path::PathBuf>,
        key_file: impl Into<std::path::PathBuf>,
    ) -> Result<Self, ConfigError> {
        let key = Setting::ClusterEtcdEndpoints;
        if endpoints.is_empty() || endpoints.len() > Self::MAX_ETCD_ENDPOINTS {
            return Err(ConfigError(format!(
                "{key} must list 1 to {} endpoints",
                Self::MAX_ETCD_ENDPOINTS
            )));
        }
        let mut origins: Vec<String> = Vec::with_capacity(endpoints.len());
        for endpoint in &endpoints {
            let origin = parse_origin(key, endpoint, true)?;
            if origins.contains(&origin) {
                return Err(ConfigError(format!("{key} lists {origin} twice")));
            }
            origins.push(origin);
        }
        let file = |key: Setting, path: std::path::PathBuf| {
            if path.as_os_str().is_empty() {
                Err(ConfigError(format!("{key} must be a nonempty file path")))
            } else {
                Ok(path)
            }
        };
        self.etcd = Some(EtcdSettings {
            endpoints: origins,
            ca_file: file(Setting::ClusterEtcdCaFile, ca_file.into())?,
            cert_file: file(Setting::ClusterEtcdCertFile, cert_file.into())?,
            key_file: file(Setting::ClusterEtcdKeyFile, key_file.into())?,
        });
        Ok(self)
    }

    /// Replaces the bound of the write cutover of a planned move
    /// (`KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS`, default
    /// [`Self::DEFAULT_CUTOVER_TIMEOUT`], [ADR 0028] decision 5). Once it has
    /// passed, the move may be aborted and writes resume on the source.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS` unless the
    /// bound is at least one millisecond and at most
    /// [`Self::MAX_CUTOVER_TIMEOUT`].
    ///
    /// [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md
    pub fn with_cutover_timeout(mut self, timeout: Duration) -> Result<Self, ConfigError> {
        if timeout < Duration::from_millis(1) || timeout > Self::MAX_CUTOVER_TIMEOUT {
            return Err(ConfigError(format!(
                "{} must be from 1 to {} milliseconds",
                Setting::ClusterCutoverTimeoutMs,
                Self::MAX_CUTOVER_TIMEOUT.as_millis()
            )));
        }
        self.cutover_timeout = timeout;
        Ok(self)
    }

    /// Sets the URL other nodes use to reach this node's internal listener
    /// (`KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL`): an origin such as
    /// `http://10.0.0.1:7000`, with the same rules as the advertised client
    /// URL. Needed when the internal listener binds every interface
    /// (`0.0.0.0` or `[::]`) and other nodes reach it at an address other
    /// than the client URL's host, or through a proxy.
    ///
    /// Without internal TLS (the default) it must use `http://`: the
    /// internal transfer speaks plain HTTP over a private network or mesh
    /// ([ADR 0029]). With [`InternalTlsMode::Mutual`] (set it first with
    /// [`Self::with_internal_mutual_tls`]) it must use `https://`, and its
    /// host is the name this node's internal certificate must carry
    /// ([ADR 0033]).
    ///
    /// Without it, other nodes use the internal listener's address, or,
    /// when the listener binds every interface, the advertised client URL's
    /// host with the internal listener's port, over `http://` (or
    /// `https://` with mutual TLS).
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL` when
    /// the value is not such an origin, or its scheme does not match
    /// `KNOTREL_CLUSTER_INTERNAL_TLS`.
    ///
    /// [ADR 0029]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md
    /// [ADR 0033]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0033-node-identity-and-certificate-binding.md
    ///
    /// ```
    /// use knotrel_server::ClusterSettings;
    ///
    /// let cluster = ClusterSettings::new("n1", "https://n1.example:8080", "0.0.0.0:7000".parse()?)?
    ///     .with_internal_advertise_url("http://10.0.0.1:7000/")?;
    /// assert_eq!(cluster.internal_advertise_url(), Some("http://10.0.0.1:7000"));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn with_internal_advertise_url(mut self, url: &str) -> Result<Self, ConfigError> {
        let origin = parse_origin(Setting::ClusterInternalAdvertiseUrl, url, false)?;
        check_internal_scheme(self.internal_tls, &origin)?;
        self.internal_advertise_url = Some(origin);
        Ok(self)
    }

    /// Turns on internal mutual TLS (`KNOTREL_CLUSTER_INTERNAL_TLS=mutual`,
    /// experimental, new in 1.8, [ADR 0034]): `ca_file` holds the internal
    /// CA bundle, `cert_file` this node's certificate chain and `key_file`
    /// its private key, all PEM (`KNOTREL_CLUSTER_INTERNAL_CA_FILE`,
    /// `_CERT_FILE`, `_KEY_FILE`).
    ///
    /// [`ServerConfig::with_cluster`] loads them and refuses a certificate
    /// that does not chain to the CA, does not allow both server and client
    /// use, is not valid for the host of the internal advertise URL, or has
    /// a wildcard name ([ADR 0033] decision 2); it also requires
    /// [`EtcdAuthMode::Password`]. The node reads the files again every 30
    /// seconds: new material applies to new connections, and material that
    /// does not load keeps the previous one.
    ///
    /// The internal advertise URL becomes `https://`: call this before
    /// [`Self::with_internal_advertise_url`].
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming the variable of an empty path, or naming
    /// `KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL` when an `http://` internal
    /// advertise URL is set already.
    ///
    /// [ADR 0033]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0033-node-identity-and-certificate-binding.md
    /// [ADR 0034]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0034-internal-listener-mutual-tls.md
    ///
    /// ```
    /// use knotrel_server::{ClusterSettings, InternalTlsMode};
    ///
    /// let cluster = ClusterSettings::new("n1", "https://n1.example:8080", "0.0.0.0:7443".parse()?)?
    ///     .with_internal_mutual_tls(
    ///         "/etc/knotrel/internal-ca.pem",
    ///         "/etc/knotrel/internal.pem",
    ///         "/etc/knotrel/internal-key.pem",
    ///     )?
    ///     .with_internal_advertise_url("https://n1.internal:7443")?;
    /// assert_eq!(cluster.internal_tls(), InternalTlsMode::Mutual);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn with_internal_mutual_tls(
        mut self,
        ca_file: impl Into<std::path::PathBuf>,
        cert_file: impl Into<std::path::PathBuf>,
        key_file: impl Into<std::path::PathBuf>,
    ) -> Result<Self, ConfigError> {
        let files = crate::internal::tls::TlsFiles {
            ca: ca_file.into(),
            cert: cert_file.into(),
            key: key_file.into(),
        };
        for (key, path) in [
            (Setting::ClusterInternalCaFile, &files.ca),
            (Setting::ClusterInternalCertFile, &files.cert),
            (Setting::ClusterInternalKeyFile, &files.key),
        ] {
            if path.as_os_str().is_empty() {
                return Err(ConfigError(format!("{key} must be a nonempty file path")));
            }
        }
        if let Some(url) = &self.internal_advertise_url {
            check_internal_scheme(InternalTlsMode::Mutual, url)?;
        }
        self.internal_tls = InternalTlsMode::Mutual;
        self.internal_tls_files = Some(files);
        Ok(self)
    }

    /// How this node protects its internal traffic
    /// (`KNOTREL_CLUSTER_INTERNAL_TLS`).
    pub fn internal_tls(&self) -> InternalTlsMode {
        self.internal_tls
    }

    /// The internal TLS files, with [`InternalTlsMode::Mutual`].
    pub(crate) fn internal_tls_files(&self) -> Option<&crate::internal::tls::TlsFiles> {
        self.internal_tls_files.as_ref()
    }

    /// Runs the node on etcd without background tasks: no task joins the
    /// cluster, renews the lease, recovers or carries out move requests;
    /// the test drives them (test instrumentation).
    #[cfg(all(test, feature = "test-support"))]
    pub(crate) fn without_background_for_test(mut self) -> Self {
        self.idle = true;
        self
    }

    /// Connects this node's internal client to every peer at 127.0.0.1,
    /// whatever the host of its URL (test instrumentation).
    #[cfg(test)]
    pub(crate) fn with_internal_loopback_for_test(mut self) -> Self {
        self.internal_loopback = true;
        self
    }

    /// This node's identifier (`KNOTREL_CLUSTER_NODE_ID`).
    pub fn node_id(&self) -> &str {
        self.node_id.as_str()
    }

    /// This node's identifier as the control plane's validated
    /// [`ClusterNodeId`], for registration and ownership claims.
    pub(crate) fn cluster_node_id(&self) -> &ClusterNodeId {
        &self.node_id
    }

    /// The client URL returned in owner hints
    /// (`KNOTREL_CLUSTER_ADVERTISE_URL`), without a trailing `/`.
    pub fn advertise_url(&self) -> &str {
        &self.advertise_url
    }

    /// The address of the internal listener for migration traffic
    /// (`KNOTREL_CLUSTER_INTERNAL_LISTEN`).
    pub fn internal_listen(&self) -> SocketAddr {
        self.internal_listen
    }

    /// The URL other nodes use to reach this node's internal listener, if
    /// set ([`Self::with_internal_advertise_url`]).
    pub fn internal_advertise_url(&self) -> Option<&str> {
        self.internal_advertise_url.as_deref()
    }

    /// The bound of the write cutover of a planned move
    /// (`KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS`).
    pub fn cutover_timeout(&self) -> Duration {
        self.cutover_timeout
    }

    /// Sets the cluster-wide limit of each tenant's created graphs
    /// (`KNOTREL_CLUSTER_TENANT_MAX_GRAPHS`, no limit by default). A creation
    /// over it answers 409 `graph_quota_exceeded`, as the tenant's quota of
    /// a single node does. `KNOTREL_TENANT_MAX_GRAPHS` keeps counting each
    /// node's graphs.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_CLUSTER_TENANT_MAX_GRAPHS` when
    /// `limit` is zero.
    pub fn with_tenant_max_graphs(mut self, limit: u64) -> Result<Self, ConfigError> {
        if limit == 0 {
            return Err(ConfigError(format!(
                "{} must be at least 1",
                Setting::ClusterTenantMaxGraphs
            )));
        }
        self.tenant_max_graphs = Some(limit);
        Ok(self)
    }

    /// The cluster-wide limit of each tenant's created graphs
    /// (`KNOTREL_CLUSTER_TENANT_MAX_GRAPHS`), if any.
    pub fn tenant_max_graphs(&self) -> Option<u64> {
        self.tenant_max_graphs
    }

    /// Sets how new graphs are spread over the nodes
    /// (`KNOTREL_CLUSTER_ANTI_AFFINITY`, default [`AntiAffinity::None`]).
    #[must_use]
    pub fn with_anti_affinity(mut self, anti_affinity: AntiAffinity) -> Self {
        self.anti_affinity = anti_affinity;
        self
    }

    /// How new graphs are spread over the nodes
    /// (`KNOTREL_CLUSTER_ANTI_AFFINITY`).
    pub fn anti_affinity(&self) -> AntiAffinity {
        self.anti_affinity
    }

    /// Sets how far the replicas of the graphs that this node leads may fall
    /// behind (experimental, new in 1.9).
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming the setting of a value out of its range (see
    /// [`ReplicationLimits`]).
    pub fn with_replication_limits(
        mut self,
        limits: ReplicationLimits,
    ) -> Result<Self, ConfigError> {
        let millis = |time: Duration| u64::try_from(time.as_millis()).unwrap_or(u64::MAX);
        for (setting, value, min, max) in [
            (
                Setting::ClusterReplicaLagTimeoutMs,
                millis(limits.lag_timeout),
                2_000,
                60_000,
            ),
            (
                Setting::ClusterReplicaMaxLagRecords,
                limits.max_lag_records,
                1,
                u64::MAX,
            ),
            (
                Setting::ClusterReplicaMaxLagBytes,
                limits.max_lag_bytes,
                1,
                u64::MAX,
            ),
            (
                Setting::ClusterReplicaMaxLagMs,
                millis(limits.max_lag),
                1,
                3_600_000,
            ),
            (
                Setting::ClusterReplicaMaxRetainedBytes,
                limits.max_retained_bytes,
                1 << 20,
                u64::MAX,
            ),
        ] {
            if value < min {
                return Err(ConfigError(format!("{setting} must be at least {min}")));
            }
            if value > max {
                return Err(ConfigError(format!("{setting} must be at most {max}")));
            }
        }
        self.replication_limits = limits;
        Ok(self)
    }

    /// Sets the zone this node is in (`KNOTREL_CLUSTER_ZONE`, none by
    /// default): nodes that one failure can take down together share a zone,
    /// and the copies of a graph go to different ones.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_CLUSTER_ZONE` unless `zone` is 1 to 63
    /// ASCII letters, digits, `.`, `_` or `-`.
    pub fn with_zone(mut self, zone: &str) -> Result<Self, ConfigError> {
        let allowed = |byte: u8| byte.is_ascii_alphanumeric() || b"._-".contains(&byte);
        if zone.is_empty() || zone.len() > 63 || !zone.bytes().all(allowed) {
            return Err(ConfigError(format!(
                "{} must be 1 to 63 ASCII letters, digits, '.', '_' or '-'",
                Setting::ClusterZone
            )));
        }
        self.zone = Some(zone.to_owned());
        Ok(self)
    }

    /// The zone this node is in.
    pub fn zone(&self) -> Option<&str> {
        self.zone.as_deref()
    }

    /// Sets whether the copies of the graphs that this node leads must be in
    /// different zones (`KNOTREL_CLUSTER_REPLICA_ZONES`).
    #[must_use]
    pub fn with_replica_zones(mut self, zones: ReplicaZones) -> Self {
        self.replica_zones = zones;
        self
    }

    /// Whether the copies of a graph must be in different zones.
    pub fn replica_zones(&self) -> ReplicaZones {
        self.replica_zones
    }

    /// Sets how many replicas of other nodes' graphs this node takes
    /// (`KNOTREL_CLUSTER_MAX_REPLICAS`); 0 for none. By default as many as
    /// `KNOTREL_MAX_GRAPHS`, which does not count them.
    #[must_use]
    pub fn with_max_replicas(mut self, limit: u64) -> Self {
        self.max_replicas = Some(limit);
        self
    }

    /// How many replicas this node takes; `None` for as many as
    /// `KNOTREL_MAX_GRAPHS`.
    pub fn max_replicas(&self) -> Option<u64> {
        self.max_replicas
    }

    /// How far the replicas of the graphs that this node leads may fall
    /// behind.
    pub fn replication_limits(&self) -> ReplicationLimits {
        self.replication_limits
    }

    /// Sets how this node authenticates to etcd (`KNOTREL_CLUSTER_ETCD_AUTH`,
    /// default [`EtcdAuthMode::None`], and
    /// `KNOTREL_CLUSTER_ETCD_PASSWORD_FILE`, [ADR 0035]). With
    /// [`EtcdAuthMode::Password`] or [`EtcdAuthMode::Transition`] the node
    /// authenticates as the etcd user named like its node identifier, with
    /// the password held in `password_file` (a trailing line break is
    /// ignored). The file is read by [`ServerConfig::with_cluster`] and at
    /// every authentication, so a new password takes effect without a
    /// restart; during a rotation, the node also tries the last password
    /// etcd accepted.
    ///
    /// With authentication on, etcd refuses every request whose client
    /// certificate has a common name: issue the node's etcd client
    /// certificate without one.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_CLUSTER_ETCD_AUTH` when `password` or
    /// `transition` has no password file, or naming
    /// `KNOTREL_CLUSTER_ETCD_PASSWORD_FILE` when it is set with `none` or is
    /// an empty path.
    ///
    /// [ADR 0035]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md
    pub fn with_etcd_auth(
        mut self,
        mode: EtcdAuthMode,
        password_file: Option<std::path::PathBuf>,
    ) -> Result<Self, ConfigError> {
        match (mode, &password_file) {
            (EtcdAuthMode::None, Some(_)) => {
                return Err(ConfigError(format!(
                    "{} requires {}=password or transition",
                    Setting::ClusterEtcdPasswordFile,
                    Setting::ClusterEtcdAuth
                )));
            }
            (EtcdAuthMode::Password | EtcdAuthMode::Transition, None) => {
                return Err(ConfigError(format!(
                    "{}={} needs {}",
                    Setting::ClusterEtcdAuth,
                    mode.as_str(),
                    Setting::ClusterEtcdPasswordFile
                )));
            }
            (_, Some(path)) if path.as_os_str().is_empty() => {
                return Err(ConfigError(format!(
                    "{} must be a nonempty file path",
                    Setting::ClusterEtcdPasswordFile
                )));
            }
            _ => {}
        }
        self.etcd_auth = mode;
        self.etcd_password_file = password_file;
        Ok(self)
    }

    /// How this node authenticates to etcd (`KNOTREL_CLUSTER_ETCD_AUTH`).
    pub fn etcd_auth(&self) -> EtcdAuthMode {
        self.etcd_auth
    }

    /// The file holding this node's etcd password
    /// (`KNOTREL_CLUSTER_ETCD_PASSWORD_FILE`), if authentication is on.
    pub fn etcd_password_file(&self) -> Option<&std::path::Path> {
        self.etcd_password_file.as_deref()
    }

    /// States etcd's `--max-txn-ops` (`KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS`,
    /// default 128, etcd's default; experimental, new in 1.8). It matters
    /// only on control-plane layout 2, whose largest transactions grow with
    /// the node count: at startup a layout-2 node confirms the value on
    /// every etcd member and refuses to start if a member's limit is lower,
    /// and it allows at most
    /// [`knotrel_cluster::max_nodes_for_max_txn_ops`] nodes (41 at 128).
    /// Raise etcd's flag on every member first, then this setting.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` below 8.
    pub fn with_etcd_max_txn_ops(mut self, max_txn_ops: usize) -> Result<Self, ConfigError> {
        if max_txn_ops < 8 {
            return Err(ConfigError(format!(
                "{} must be an integer of at least 8",
                Setting::ClusterEtcdMaxTxnOps
            )));
        }
        self.etcd_max_txn_ops = max_txn_ops;
        Ok(self)
    }

    /// etcd's `--max-txn-ops` as this node assumes it
    /// (`KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS`).
    pub fn etcd_max_txn_ops(&self) -> usize {
        self.etcd_max_txn_ops
    }

    /// Sets the file holding this node's Ed25519 handover-receipt key, a
    /// PKCS #8 private key in PEM or DER (`KNOTREL_CLUSTER_SIGNING_KEY_FILE`,
    /// [ADR 0045] decision 3; experimental, new in 1.8). Required on
    /// control-plane layout 2, where the node signs a receipt for every
    /// graph it hands over; the operator registers its public part as
    /// `active` when it provisions the node, and the node refuses to start
    /// otherwise. Ignored on layout 1. The file is read by
    /// [`ServerConfig::with_cluster`].
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming `KNOTREL_CLUSTER_SIGNING_KEY_FILE` for an
    /// empty path.
    ///
    /// [ADR 0045]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0045-signed-handover-receipts.md
    pub fn with_signing_key_file(
        mut self,
        path: impl Into<std::path::PathBuf>,
    ) -> Result<Self, ConfigError> {
        let path = path.into();
        if path.as_os_str().is_empty() {
            return Err(ConfigError(format!(
                "{} must be a nonempty file path",
                Setting::ClusterSigningKeyFile
            )));
        }
        self.signing_key_file = Some(path);
        Ok(self)
    }

    /// The file holding this node's handover-receipt key
    /// (`KNOTREL_CLUSTER_SIGNING_KEY_FILE`), if set.
    pub fn signing_key_file(&self) -> Option<&std::path::Path> {
        self.signing_key_file.as_deref()
    }

    /// The etcd control plane's settings ([`Self::with_etcd`]).
    pub(crate) fn etcd(&self) -> Option<&EtcdSettings> {
        self.etcd.as_ref()
    }

    /// Whether cluster-scope backup discovery (`GET /v1/backups?scope=cluster`
    /// and the internal listing route) is enabled. [ADR 0046] allows it only
    /// with internal mutual TLS: `true` with `KNOTREL_CLUSTER_INTERNAL_TLS=mutual`,
    /// and with `off` only in tests that ask for it.
    ///
    /// [ADR 0046]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0046-backup-discovery-over-the-internal-listener.md
    pub(crate) fn backup_discovery(&self) -> bool {
        self.internal_tls == InternalTlsMode::Mutual || self.backup_discovery
    }

    /// Enables cluster-scope backup discovery without internal mutual TLS,
    /// so its logic is also tested over plain HTTP ([ADR 0046] decision 4).
    /// Test instrumentation only.
    ///
    /// [ADR 0046]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0046-backup-discovery-over-the-internal-listener.md
    #[cfg(test)]
    pub(crate) fn with_backup_discovery_for_test(mut self) -> Self {
        self.backup_discovery = true;
        self
    }

    /// Sets the lease timing of the test control plane
    /// ([`Self::with_control_plane_for_test`]), so a test can renew fast.
    #[cfg(test)]
    pub(crate) fn with_lease_timing_for_test(
        mut self,
        timing: crate::cluster::LeaseTiming,
    ) -> Self {
        self.link
            .as_mut()
            .expect("set after with_control_plane_for_test")
            .timing = timing;
        self
    }

    /// The connection to the control plane, set once
    /// [`ServerConfig::with_cluster`] accepted these settings.
    pub(crate) fn control_plane_link(&self) -> Option<&crate::cluster::ControlPlaneLink> {
        self.link.as_ref()
    }

    /// Forgets the control plane set by [`Self::with_control_plane_for_test`],
    /// so [`ServerConfig::with_cluster`] connects to the etcd these settings
    /// name, as in production (the real-etcd tests of layout 2).
    #[cfg(all(test, feature = "test-support"))]
    #[must_use]
    pub(crate) fn without_control_plane_for_test(mut self) -> Self {
        self.link = None;
        self
    }

    /// Uses `plane` as the control plane instead of etcd, with `clock` for
    /// lease deadlines. With `background` false no task joins the cluster
    /// or renews the lease: the test drives them. Test instrumentation:
    /// cluster contract tests run several in-process nodes on one in-memory
    /// control plane.
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    #[must_use]
    pub fn with_control_plane_for_test(
        mut self,
        plane: std::sync::Arc<dyn knotrel_cluster::ControlPlane>,
        clock: std::sync::Arc<dyn knotrel_runtime::LeaseClock>,
        background: bool,
    ) -> Self {
        self.link = Some(crate::cluster::ControlPlaneLink {
            plane,
            clock,
            timing: crate::cluster::LeaseTiming::standard(),
            background,
            etcd_auth: EtcdAuthMode::None,
            telemetry: crate::cluster::telemetry::ClusterTelemetry::new(),
            internal_tls: None,
            layout: None,
            #[cfg(test)]
            internal_loopback: false,
        });
        self
    }
}

/// Reads the `KNOTREL_CLUSTER*` variables: `None` unless
/// `KNOTREL_CLUSTER=true`, and then every setting except the cutover bound
/// is required. Every cluster variable is refused without
/// `KNOTREL_CLUSTER=true`, so a single-node server reads none of them
/// (ADR 0032 decision 2). The prerequisites are checked here too, before
/// any directory is opened.
fn cluster_settings(
    settings: &BTreeMap<Setting, String>,
    address: SocketAddr,
) -> Result<Option<ClusterSettings>, ConfigError> {
    const DEPENDENT: [Setting; 27] = [
        Setting::ClusterNodeId,
        Setting::ClusterAdvertiseUrl,
        Setting::ClusterInternalListen,
        Setting::ClusterInternalAdvertiseUrl,
        Setting::ClusterEtcdEndpoints,
        Setting::ClusterEtcdCaFile,
        Setting::ClusterEtcdCertFile,
        Setting::ClusterEtcdKeyFile,
        Setting::ClusterEtcdAuth,
        Setting::ClusterEtcdPasswordFile,
        Setting::ClusterEtcdMaxTxnOps,
        Setting::ClusterSigningKeyFile,
        Setting::ClusterCutoverTimeoutMs,
        Setting::ClusterTenantMaxGraphs,
        Setting::ClusterAntiAffinity,
        Setting::ClusterReplicaLagTimeoutMs,
        Setting::ClusterReplicaMaxLagRecords,
        Setting::ClusterReplicaMaxLagBytes,
        Setting::ClusterReplicaMaxLagMs,
        Setting::ClusterReplicaMaxRetainedBytes,
        Setting::ClusterZone,
        Setting::ClusterReplicaZones,
        Setting::ClusterMaxReplicas,
        Setting::ClusterInternalTls,
        Setting::ClusterInternalCaFile,
        Setting::ClusterInternalCertFile,
        Setting::ClusterInternalKeyFile,
    ];
    match settings.get(&Setting::Cluster).map(String::as_str) {
        Some("true") => {}
        None | Some("false") => {
            return match DEPENDENT.iter().find(|key| settings.contains_key(key)) {
                Some(key) => Err(ConfigError(format!(
                    "{key} requires {}=true",
                    Setting::Cluster
                ))),
                None => Ok(None),
            };
        }
        Some(_) => {
            return Err(ConfigError(format!(
                "{} must be true or false",
                Setting::Cluster
            )));
        }
    }
    if let Some(reason) = cluster_prerequisite(
        settings.contains_key(&Setting::DataDir),
        settings
            .get(&Setting::StorageFormatUpgrade)
            .map(String::as_str)
            == Some("true"),
        true,
    ) {
        return Err(reason);
    }
    let required = |key: Setting| {
        settings
            .get(&key)
            .map(String::as_str)
            .ok_or_else(|| ConfigError(format!("{}=true needs {key}", Setting::Cluster)))
    };
    let internal_listen = required(Setting::ClusterInternalListen)?
        .parse()
        .map_err(|_| {
            ConfigError(format!(
                "{} must be an IP socket address such as 10.0.0.1:7000",
                Setting::ClusterInternalListen
            ))
        })?;
    check_internal_listen(internal_listen, address)?;
    let endpoints = required(Setting::ClusterEtcdEndpoints)?
        .split(',')
        .map(|endpoint| endpoint.trim().to_owned())
        .collect();
    let cluster = ClusterSettings::new(
        required(Setting::ClusterNodeId)?,
        required(Setting::ClusterAdvertiseUrl)?,
        internal_listen,
    )?
    .with_etcd(
        endpoints,
        required(Setting::ClusterEtcdCaFile)?,
        required(Setting::ClusterEtcdCertFile)?,
        required(Setting::ClusterEtcdKeyFile)?,
    )?;
    let cluster = internal_tls_settings(settings, cluster)?;
    let cluster = match settings.get(&Setting::ClusterInternalAdvertiseUrl) {
        Some(value) => cluster.with_internal_advertise_url(value)?,
        None => cluster,
    };
    let mode = match settings.get(&Setting::ClusterEtcdAuth) {
        Some(value) => EtcdAuthMode::parse(value).ok_or_else(|| {
            ConfigError(format!(
                "{} must be none, password or transition",
                Setting::ClusterEtcdAuth
            ))
        })?,
        None => EtcdAuthMode::None,
    };
    let cluster = cluster.with_etcd_auth(
        mode,
        settings
            .get(&Setting::ClusterEtcdPasswordFile)
            .map(std::path::PathBuf::from),
    )?;
    let cluster = match settings.get(&Setting::ClusterEtcdMaxTxnOps) {
        Some(value) => {
            let limit = knotrel_cluster::parse_max_txn_ops(Some(value)).map_err(|_| {
                ConfigError(format!(
                    "{} must be an integer of at least 8",
                    Setting::ClusterEtcdMaxTxnOps
                ))
            })?;
            cluster.with_etcd_max_txn_ops(limit)?
        }
        None => cluster,
    };
    let cluster = match settings.get(&Setting::ClusterSigningKeyFile) {
        Some(value) => cluster.with_signing_key_file(value)?,
        None => cluster,
    };
    let cluster = match settings.get(&Setting::ClusterCutoverTimeoutMs) {
        Some(value) => {
            let millis = parse_decimal(Setting::ClusterCutoverTimeoutMs, value)?;
            // Saturated: anything over the limit is refused the same way.
            let millis = u64::try_from(millis).unwrap_or(u64::MAX);
            cluster.with_cutover_timeout(Duration::from_millis(millis))?
        }
        None => cluster,
    };
    let cluster = match settings.get(&Setting::ClusterTenantMaxGraphs) {
        Some(value) => {
            let limit = parse_decimal(Setting::ClusterTenantMaxGraphs, value)?;
            // Saturated: anything over the limit is refused the same way.
            cluster.with_tenant_max_graphs(u64::try_from(limit).unwrap_or(u64::MAX))?
        }
        None => cluster,
    };
    let cluster = match settings.get(&Setting::ClusterAntiAffinity) {
        Some(value) => cluster.with_anti_affinity(AntiAffinity::parse(value).ok_or_else(|| {
            ConfigError(format!(
                "{} must be none or tenant",
                Setting::ClusterAntiAffinity
            ))
        })?),
        None => cluster,
    };
    let mut cluster = cluster.with_replication_limits(replication_limits(settings)?)?;
    if let Some(zone) = settings.get(&Setting::ClusterZone) {
        cluster = cluster.with_zone(zone)?;
    }
    if let Some(value) = settings.get(&Setting::ClusterReplicaZones) {
        let zones = ReplicaZones::parse(value).ok_or_else(|| {
            ConfigError(format!(
                "{} must be preferred or required",
                Setting::ClusterReplicaZones
            ))
        })?;
        cluster = cluster.with_replica_zones(zones);
    }
    if let Some(value) = settings.get(&Setting::ClusterMaxReplicas) {
        let limit = parse_decimal(Setting::ClusterMaxReplicas, value)?;
        cluster = cluster.with_max_replicas(u64::try_from(limit).unwrap_or(u64::MAX));
    }
    Ok(Some(cluster))
}

/// The `KNOTREL_CLUSTER_REPLICA_*` settings, checked by
/// [`ClusterSettings::with_replication_limits`].
fn replication_limits(
    settings: &BTreeMap<Setting, String>,
) -> Result<ReplicationLimits, ConfigError> {
    let set = |setting: Setting, target: &mut u64| -> Result<(), ConfigError> {
        if let Some(value) = settings.get(&setting) {
            *target = u64::try_from(parse_decimal(setting, value)?).unwrap_or(u64::MAX);
        }
        Ok(())
    };
    let set_time = |setting: Setting, target: &mut Duration| -> Result<(), ConfigError> {
        if let Some(value) = settings.get(&setting) {
            let millis = u64::try_from(parse_decimal(setting, value)?).unwrap_or(u64::MAX);
            *target = Duration::from_millis(millis);
        }
        Ok(())
    };
    let mut limits = ReplicationLimits::default();
    set_time(Setting::ClusterReplicaLagTimeoutMs, &mut limits.lag_timeout)?;
    set(
        Setting::ClusterReplicaMaxLagRecords,
        &mut limits.max_lag_records,
    )?;
    set(
        Setting::ClusterReplicaMaxLagBytes,
        &mut limits.max_lag_bytes,
    )?;
    set_time(Setting::ClusterReplicaMaxLagMs, &mut limits.max_lag)?;
    set(
        Setting::ClusterReplicaMaxRetainedBytes,
        &mut limits.max_retained_bytes,
    )?;
    Ok(limits)
}

/// Applies `KNOTREL_CLUSTER_INTERNAL_TLS` and its files to `cluster`: the
/// files are required with `mutual` and refused with `off`.
fn internal_tls_settings(
    settings: &BTreeMap<Setting, String>,
    cluster: ClusterSettings,
) -> Result<ClusterSettings, ConfigError> {
    const FILES: [Setting; 3] = [
        Setting::ClusterInternalCaFile,
        Setting::ClusterInternalCertFile,
        Setting::ClusterInternalKeyFile,
    ];
    let mode = match settings.get(&Setting::ClusterInternalTls) {
        Some(value) => InternalTlsMode::parse(value).ok_or_else(|| {
            ConfigError(format!(
                "{} must be off or mutual",
                Setting::ClusterInternalTls
            ))
        })?,
        None => InternalTlsMode::Off,
    };
    match mode {
        InternalTlsMode::Off => match FILES.iter().find(|key| settings.contains_key(key)) {
            Some(key) => Err(ConfigError(format!(
                "{key} requires {}=mutual",
                Setting::ClusterInternalTls
            ))),
            None => Ok(cluster),
        },
        InternalTlsMode::Mutual => {
            let [ca, cert, key] = FILES.map(|key| {
                settings.get(&key).cloned().ok_or_else(|| {
                    ConfigError(format!(
                        "{}=mutual needs {key}",
                        Setting::ClusterInternalTls
                    ))
                })
            });
            cluster.with_internal_mutual_tls(ca?, cert?, key?)
        }
    }
}

/// Refuses an internal advertise URL `origin` whose scheme does not match
/// `mode`: `http://` without internal TLS, `https://` with mutual TLS
/// (ADR 0034 decision 1).
fn check_internal_scheme(mode: InternalTlsMode, origin: &str) -> Result<(), ConfigError> {
    let tls = origin.starts_with("https://");
    match (mode, tls) {
        (InternalTlsMode::Off, true) => Err(ConfigError(format!(
            "{} must use http:// with {}=off: the internal transfer then runs over plain HTTP on \
             a private network or mesh; use {}=mutual for native TLS",
            Setting::ClusterInternalAdvertiseUrl,
            Setting::ClusterInternalTls,
            Setting::ClusterInternalTls
        ))),
        (InternalTlsMode::Mutual, false) => Err(ConfigError(format!(
            "{} must use https:// with {}=mutual",
            Setting::ClusterInternalAdvertiseUrl,
            Setting::ClusterInternalTls
        ))),
        _ => Ok(()),
    }
}

/// The first unmet prerequisite of cluster mode, if any: a data directory,
/// the storage format opt-in (cluster mode writes the catalog format with
/// ownership epochs, ADR 0026) and a control plane.
fn cluster_prerequisite(
    data_dir: bool,
    storage_format_upgrade: bool,
    control_plane: bool,
) -> Option<ConfigError> {
    if !data_dir {
        Some(ConfigError(format!(
            "{} requires {}: ownership epochs are recorded in the data directory",
            Setting::Cluster,
            Setting::DataDir
        )))
    } else if !storage_format_upgrade {
        Some(ConfigError(format!(
            "{} requires {}=true: cluster mode writes a newer catalog format, which the \
             previous release cannot open",
            Setting::Cluster,
            Setting::StorageFormatUpgrade
        )))
    } else if !control_plane {
        Some(ConfigError(format!(
            "{} requires an etcd control plane ({})",
            Setting::Cluster,
            Setting::ClusterEtcdEndpoints
        )))
    } else {
        None
    }
}

/// Checks internal mutual TLS (ADR 0034 decision 1) and loads its material:
/// `None` with `off`. `mutual` requires etcd authentication (Q6), and this
/// node's certificate must pass ADR 0033 decision 2 for the host of its
/// internal URL.
fn internal_tls(
    settings: &ClusterSettings,
    link: &crate::cluster::ControlPlaneLink,
) -> Result<Option<std::sync::Arc<crate::internal::InternalTls>>, ConfigError> {
    let url = crate::cluster::internal_url(settings);
    check_internal_scheme(settings.internal_tls, &url)?;
    let Some(files) = settings.internal_tls_files() else {
        return Ok(None);
    };
    if settings.etcd_auth != EtcdAuthMode::Password {
        return Err(ConfigError(format!(
            "{}=mutual requires {}=password: without etcd authentication any node could rewrite \
             another node's registration, which binds its certificate",
            Setting::ClusterInternalTls,
            Setting::ClusterEtcdAuth
        )));
    }
    let host = crate::internal::tls::url_host(&url).unwrap_or_default();
    crate::internal::InternalTls::load(files.clone(), host, link.telemetry.clone())
        .map(|tls| Some(std::sync::Arc::new(tls)))
        .map_err(|error| ConfigError(format!("{}: {error}", Setting::ClusterInternalTls)))
}

/// Refuses an internal listener on the client listener's address. Port 0
/// (any free port, in tests) never collides.
fn check_internal_listen(internal: SocketAddr, client: SocketAddr) -> Result<(), ConfigError> {
    if internal.port() != 0 && internal == client {
        return Err(ConfigError(format!(
            "{} must differ from {}: migration traffic has its own listener",
            Setting::ClusterInternalListen,
            Setting::Address
        )));
    }
    Ok(())
}

/// Validates an `http://` or `https://` origin (`https://` only when
/// `https_only`): a scheme, then a host (a name, an IPv4 address or a
/// bracketed IPv6 address) and an optional port from 1 to 65535, then
/// nothing but an optional single `/`, which is removed. User information,
/// paths, queries, fragments, whitespace and non-ASCII characters are
/// refused. At most [`MAX_URL_BYTES`] bytes. Linear in the
/// length of `value`.
fn parse_origin(key: Setting, value: &str, https_only: bool) -> Result<String, ConfigError> {
    let refuse = || {
        ConfigError(if https_only {
            format!("{key} must list origins such as https://etcd-0.internal:2379")
        } else {
            format!(
                "{key} must be an http:// or https:// origin such as https://n1.example:8080, \
                 without a path"
            )
        })
    };
    if value.len() > MAX_URL_BYTES {
        return Err(refuse());
    }
    let rest = match value.strip_prefix("https://") {
        Some(rest) => rest,
        None if https_only => return Err(refuse()),
        None => value.strip_prefix("http://").ok_or_else(refuse)?,
    };
    let authority = rest.strip_suffix('/').unwrap_or(rest);
    if authority.is_empty()
        || !authority
            .bytes()
            .all(|byte| byte.is_ascii_graphic() && !matches!(byte, b'/' | b'?' | b'#' | b'@'))
    {
        return Err(refuse());
    }
    let (valid_host, port) = match authority.strip_prefix('[') {
        Some(bracketed) => {
            let (address, after) = bracketed.split_once(']').ok_or_else(refuse)?;
            let port = match after {
                "" => None,
                _ => Some(after.strip_prefix(':').ok_or_else(refuse)?),
            };
            (address.parse::<std::net::Ipv6Addr>().is_ok(), port)
        }
        None => {
            let (host, port) = match authority.split_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (authority, None),
            };
            let valid = !host.is_empty()
                && host
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'));
            (valid, port)
        }
    };
    let valid_port = port.is_none_or(|port| {
        !port.is_empty()
            && port.bytes().all(|byte| byte.is_ascii_digit())
            && port.parse::<u16>().is_ok_and(|port| port != 0)
    });
    if !valid_host || !valid_port {
        return Err(refuse());
    }
    Ok(value[..value.len() - (rest.len() - authority.len())].to_owned())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn setting_names_form_one_exhaustive_configuration_domain() {
        let names = Setting::ALL.map(Setting::as_str);
        assert_eq!(
            names,
            [
                "KNOTREL_ADDR",
                "KNOTREL_ENGINE",
                "KNOTREL_MAX_PENDING_JOBS",
                "KNOTREL_MAX_NODES",
                "KNOTREL_MAX_EDGES",
                "KNOTREL_ALLOW_NON_LOOPBACK",
                "KNOTREL_MAX_CONNECTIONS",
                "KNOTREL_HEADER_READ_TIMEOUT_MS",
                "KNOTREL_REQUEST_TIMEOUT_MS",
                "KNOTREL_SHUTDOWN_TIMEOUT_MS",
                "KNOTREL_IMPORT_STALL_TIMEOUT_MS",
                "KNOTREL_MODE",
                "KNOTREL_MAX_IMPORT_BODY_BYTES",
                "KNOTREL_DEDUP_WINDOW_SIZE",
                "KNOTREL_METRICS_ENABLED",
                "KNOTREL_TOPOLOGY_LIFECYCLE",
                "KNOTREL_INSPECTION",
                "KNOTREL_FEEDER_RESERVED_JOBS",
                "KNOTREL_MAX_CONCURRENT_QUERIES",
                "KNOTREL_AUTH",
                "KNOTREL_AUTH_TRUSTED_PEERS",
                "KNOTREL_TENANT_MAX_GRAPHS",
                "KNOTREL_TENANT_MAX_PENDING_JOBS",
                "KNOTREL_TENANT_MAX_EXECUTING_JOBS",
                "KNOTREL_SNAPSHOT_DIR",
                "KNOTREL_DATA_DIR",
                "KNOTREL_MAX_GRAPHS",
                "KNOTREL_WAL_CHECKPOINT_BYTES",
                "KNOTREL_RATE_LIMIT",
                "KNOTREL_RATE_LIMIT_BURST",
                "KNOTREL_AUDIT",
                "KNOTREL_MEMORY_BUDGET",
                "KNOTREL_TENANT_MEMORY_BUDGET",
                "KNOTREL_GRAPH_MEMORY_BUDGET",
                "KNOTREL_MAX_CONCURRENT_LOADS",
                "KNOTREL_MAX_QUEUED_LOADS",
                "KNOTREL_RESIDENCY_COOLDOWN_MS",
                "KNOTREL_MEMORY_HIGH_WATERMARK",
                "KNOTREL_MEMORY_LOW_WATERMARK",
                "KNOTREL_BACKUP_DIR",
                "KNOTREL_BACKUP_STALL_TIMEOUT_MS",
                "KNOTREL_STORAGE_FORMAT_UPGRADE",
                "KNOTREL_CLUSTER",
                "KNOTREL_CLUSTER_NODE_ID",
                "KNOTREL_CLUSTER_ADVERTISE_URL",
                "KNOTREL_CLUSTER_INTERNAL_LISTEN",
                "KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL",
                "KNOTREL_CLUSTER_ETCD_ENDPOINTS",
                "KNOTREL_CLUSTER_ETCD_CA_FILE",
                "KNOTREL_CLUSTER_ETCD_CERT_FILE",
                "KNOTREL_CLUSTER_ETCD_KEY_FILE",
                "KNOTREL_CLUSTER_ETCD_AUTH",
                "KNOTREL_CLUSTER_ETCD_PASSWORD_FILE",
                "KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS",
                "KNOTREL_CLUSTER_SIGNING_KEY_FILE",
                "KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS",
                "KNOTREL_CLUSTER_TENANT_MAX_GRAPHS",
                "KNOTREL_CLUSTER_ANTI_AFFINITY",
                "KNOTREL_CLUSTER_REPLICA_LAG_TIMEOUT_MS",
                "KNOTREL_CLUSTER_REPLICA_MAX_LAG_RECORDS",
                "KNOTREL_CLUSTER_REPLICA_MAX_LAG_BYTES",
                "KNOTREL_CLUSTER_REPLICA_MAX_LAG_MS",
                "KNOTREL_CLUSTER_REPLICA_MAX_RETAINED_BYTES",
                "KNOTREL_CLUSTER_ZONE",
                "KNOTREL_CLUSTER_REPLICA_ZONES",
                "KNOTREL_CLUSTER_MAX_REPLICAS",
                "KNOTREL_CLUSTER_INTERNAL_TLS",
                "KNOTREL_CLUSTER_INTERNAL_CA_FILE",
                "KNOTREL_CLUSTER_INTERNAL_CERT_FILE",
                "KNOTREL_CLUSTER_INTERNAL_KEY_FILE",
                "KNOTREL_TLS",
                "KNOTREL_TLS_CERT_FILE",
                "KNOTREL_TLS_KEY_FILE",
                "KNOTREL_TLS_CLIENT_CA_FILE",
                "KNOTREL_AUTH_CERTIFICATE_MAP_FILE",
            ]
        );
        for (setting, name) in Setting::ALL.into_iter().zip(names) {
            assert_eq!(Setting::parse(name), Some(setting));
            // The console's namespace stays disjoint from the server's settings.
            assert!(!is_console_variable(name), "{name}");
        }
        assert_eq!(Setting::parse("KNOTREL_UNKNOWN"), None);
    }

    #[test]
    fn metrics_exposure_is_disabled_by_default_and_strictly_validated() {
        assert!(!ServerConfig::default().metrics_enabled());
        assert!(!ServerConfig::from_variables([]).unwrap().metrics_enabled());
        let enabled =
            ServerConfig::from_variables([("KNOTREL_METRICS_ENABLED".into(), "true".into())])
                .unwrap();
        assert!(enabled.metrics_enabled());
        let disabled =
            ServerConfig::from_variables([("KNOTREL_METRICS_ENABLED".into(), "false".into())])
                .unwrap();
        assert!(!disabled.metrics_enabled());
        for value in [
            "", "TRUE", "True", "1", "0", "yes", "on", " true", "enabled",
        ] {
            let error =
                ServerConfig::from_variables([("KNOTREL_METRICS_ENABLED".into(), value.into())])
                    .unwrap_err();
            assert_eq!(
                error.to_string(),
                "KNOTREL_METRICS_ENABLED must be true or false",
                "{value:?}"
            );
        }
        let explicit = ServerConfig::default().with_metrics_enabled(true);
        assert!(explicit.metrics_enabled());
        assert!(!explicit.with_metrics_enabled(false).metrics_enabled());
    }

    #[test]
    fn inspection_is_disabled_by_default_and_strictly_validated() {
        assert!(!ServerConfig::default().inspection());
        let enabled =
            ServerConfig::from_variables([("KNOTREL_INSPECTION".into(), "true".into())]).unwrap();
        assert!(enabled.inspection());
        let disabled =
            ServerConfig::from_variables([("KNOTREL_INSPECTION".into(), "false".into())]).unwrap();
        assert!(!disabled.inspection());
        for value in ["", "TRUE", "1", " true"] {
            let error = ServerConfig::from_variables([("KNOTREL_INSPECTION".into(), value.into())])
                .unwrap_err();
            assert_eq!(
                error.to_string(),
                "KNOTREL_INSPECTION must be true or false"
            );
        }
        // Inspection works with every engine; only incident listing needs compact-bfs.
        let ett = ServerConfig::from_variables([
            ("KNOTREL_ENGINE".into(), "ett".into()),
            ("KNOTREL_INSPECTION".into(), "true".into()),
        ])
        .unwrap();
        assert!(ett.inspection());
        assert!(ServerConfig::default().with_inspection(true).inspection());
    }

    #[test]
    fn topology_lifecycle_is_disabled_by_default_and_strictly_validated() {
        assert!(!ServerConfig::default().topology_lifecycle());
        assert!(
            !ServerConfig::from_variables([])
                .unwrap()
                .topology_lifecycle()
        );
        let enabled =
            ServerConfig::from_variables([("KNOTREL_TOPOLOGY_LIFECYCLE".into(), "true".into())])
                .unwrap();
        assert!(enabled.topology_lifecycle());
        let disabled =
            ServerConfig::from_variables([("KNOTREL_TOPOLOGY_LIFECYCLE".into(), "false".into())])
                .unwrap();
        assert!(!disabled.topology_lifecycle());
        for value in ["", "TRUE", "1", "yes", " true"] {
            let error =
                ServerConfig::from_variables([("KNOTREL_TOPOLOGY_LIFECYCLE".into(), value.into())])
                    .unwrap_err();
            assert_eq!(
                error.to_string(),
                "KNOTREL_TOPOLOGY_LIFECYCLE must be true or false",
                "{value:?}"
            );
        }
        let explicit = ServerConfig::default()
            .with_topology_lifecycle(true)
            .unwrap();
        assert!(explicit.topology_lifecycle());
        assert!(
            !explicit
                .with_topology_lifecycle(false)
                .unwrap()
                .topology_lifecycle()
        );
    }

    /// Every engine/lifecycle combination, from the environment and from the
    /// embedded builder: lifecycle is accepted only with `compact-bfs` and
    /// `cluster-forest`; the
    /// rejection names both settings and the engine; the engine and the mode
    /// are never changed, and disabling lifecycle keeps every engine.
    #[test]
    fn lifecycle_is_supported_only_on_lifecycle_engines_without_fallback() {
        let engines = [
            ("compact-bfs", EngineConfig::CompactBfs),
            ("ett", EngineConfig::EulerTour),
            ("hdt", EngineConfig::Hdt),
            ("cluster-forest", EngineConfig::ClusterForest),
        ];
        for (name, engine) in engines {
            for mode in ["standalone", "source_managed"] {
                for lifecycle in [false, true] {
                    let variables = [
                        ("KNOTREL_ENGINE".into(), name.into()),
                        ("KNOTREL_MODE".into(), mode.into()),
                        (
                            "KNOTREL_TOPOLOGY_LIFECYCLE".into(),
                            lifecycle.to_string().into(),
                        ),
                    ];
                    let from_env = ServerConfig::from_variables(variables);
                    let embedded = ServerConfig::new("127.0.0.1:0".parse().unwrap(), engine, 8)
                        .unwrap()
                        .with_mode(if mode == "standalone" {
                            ServerMode::Standalone
                        } else {
                            ServerMode::SourceManaged
                        })
                        .with_topology_lifecycle(lifecycle);
                    if lifecycle && !knotrel_core::LifecycleGraph::supports_engine(engine) {
                        for error in [from_env.unwrap_err(), embedded.unwrap_err()] {
                            assert_eq!(
                                error.to_string(),
                                format!(
                                    "KNOTREL_TOPOLOGY_LIFECYCLE requires KNOTREL_ENGINE=compact-bfs \
                                     or cluster-forest; node and edge lifecycle support for {name} \
                                     is not available in this release"
                                )
                            );
                        }
                    } else {
                        for config in [from_env.unwrap(), embedded.unwrap()] {
                            assert_eq!(config.engine(), engine, "{name} {mode} {lifecycle}");
                            assert_eq!(config.topology_lifecycle(), lifecycle);
                            assert_eq!(
                                config.mode() == ServerMode::Standalone,
                                mode == "standalone"
                            );
                        }
                    }
                }
            }
        }
        // A rejected request leaves the original configuration usable as is.
        let ett =
            ServerConfig::new("127.0.0.1:0".parse().unwrap(), EngineConfig::EulerTour, 8).unwrap();
        assert!(ett.clone().with_topology_lifecycle(true).is_err());
        let kept = ett.with_topology_lifecycle(false).unwrap();
        assert_eq!(kept.engine(), EngineConfig::EulerTour);
        assert!(!kept.topology_lifecycle());
    }

    #[test]
    fn snapshot_defaults_and_explicit_values_do_not_depend_on_process_environment() {
        let default = ServerConfig::from_variables([(
            OsString::from("OTHER_APP"),
            OsString::from("ignored"),
        )])
        .unwrap();
        assert_eq!(default.address(), "127.0.0.1:8080".parse().unwrap());
        assert_eq!(default.engine(), EngineConfig::CompactBfs);
        assert_eq!(default.max_pending_jobs(), 32);
        let selected = ServerConfig::from_variables([
            ("KNOTREL_ADDR".into(), "[::1]:0".into()),
            ("KNOTREL_ENGINE".into(), "ett".into()),
            ("KNOTREL_MAX_PENDING_JOBS".into(), "7".into()),
        ])
        .unwrap();
        assert_eq!(selected.address(), "[::1]:0".parse().unwrap());
        assert_eq!(selected.engine(), EngineConfig::EulerTour);
        assert_eq!(selected.max_pending_jobs(), 7);
    }

    #[test]
    fn graph_limits_load_independently_and_accept_zero() {
        let defaults = ServerConfig::from_variables([]).unwrap();
        assert_eq!(defaults.graph_limits(), ServerConfig::DEFAULT_GRAPH_LIMITS);
        let limits = ServerConfig::from_variables([
            ("KNOTREL_MAX_NODES".into(), "0".into()),
            ("KNOTREL_MAX_EDGES".into(), "12".into()),
        ])
        .unwrap()
        .graph_limits();
        assert_eq!(
            limits,
            GraphLimits {
                max_nodes: Some(0),
                max_edges: Some(12)
            }
        );
        let only_edges =
            ServerConfig::from_variables([("KNOTREL_MAX_EDGES".into(), "0".into())]).unwrap();
        assert_eq!(
            only_edges.graph_limits(),
            GraphLimits {
                max_nodes: ServerConfig::DEFAULT_GRAPH_LIMITS.max_nodes,
                max_edges: Some(0)
            }
        );
        let unlimited = ServerConfig::from_variables([
            ("KNOTREL_MAX_NODES".into(), "unlimited".into()),
            ("KNOTREL_MAX_EDGES".into(), "unlimited".into()),
        ])
        .unwrap();
        assert_eq!(unlimited.graph_limits(), GraphLimits::default());
        for value in ["Unlimited", "none", "-1", ""] {
            let error = ServerConfig::from_variables([("KNOTREL_MAX_NODES".into(), value.into())])
                .unwrap_err();
            assert!(error.to_string().starts_with("KNOTREL_MAX_NODES"));
        }
    }

    #[test]
    fn non_loopback_addresses_need_explicit_opt_in() {
        for address in [
            "0.0.0.0:8080",
            "[::]:8080",
            "192.168.1.10:8080",
            "[::ffff:127.0.0.1]:1",
        ] {
            let error = ServerConfig::from_variables([("KNOTREL_ADDR".into(), address.into())])
                .unwrap_err();
            assert!(error.to_string().contains("KNOTREL_ALLOW_NON_LOOPBACK"));
            assert!(!error.to_string().contains(address), "echoed {address}");
            let allowed = ServerConfig::from_variables([
                ("KNOTREL_ADDR".into(), address.into()),
                ("KNOTREL_ALLOW_NON_LOOPBACK".into(), "true".into()),
            ])
            .unwrap();
            assert!(allowed.is_exposed());
            assert!(
                ServerConfig::from_variables([
                    ("KNOTREL_ADDR".into(), address.into()),
                    ("KNOTREL_ALLOW_NON_LOOPBACK".into(), "false".into()),
                ])
                .is_err()
            );
        }
        for address in ["127.0.0.1:0", "127.9.9.9:80", "[::1]:80"] {
            let config =
                ServerConfig::from_variables([("KNOTREL_ADDR".into(), address.into())]).unwrap();
            assert!(!config.is_exposed());
        }
        for value in ["", "TRUE", "1", "yes", " true"] {
            let error = ServerConfig::from_variables([
                ("KNOTREL_ADDR".into(), "0.0.0.0:1".into()),
                ("KNOTREL_ALLOW_NON_LOOPBACK".into(), value.into()),
            ])
            .unwrap_err();
            assert!(error.to_string().starts_with("KNOTREL_ALLOW_NON_LOOPBACK"));
        }
        let any: SocketAddr = "0.0.0.0:1".parse().unwrap();
        assert!(ServerConfig::new(any, EngineConfig::Hdt, 1).is_err());
        assert!(ServerConfig::new_allowing_non_loopback(any, EngineConfig::Hdt, 1).is_ok());
    }

    #[test]
    fn lifecycle_settings_default_load_and_reject_unbounded_values() {
        let defaults = ServerConfig::from_variables([]).unwrap();
        assert_eq!(defaults.max_connections(), 1024);
        assert_eq!(defaults.header_read_timeout(), Duration::from_secs(5));
        assert_eq!(defaults.request_timeout(), Duration::from_secs(30));
        assert_eq!(defaults.shutdown_timeout(), Duration::from_secs(10));
        assert_eq!(defaults.import_stall_timeout(), Duration::from_secs(30));
        assert_eq!(defaults.backup_stall_timeout(), Duration::from_secs(30));
        let loaded = ServerConfig::from_variables([
            ("KNOTREL_MAX_CONNECTIONS".into(), "3".into()),
            ("KNOTREL_HEADER_READ_TIMEOUT_MS".into(), "1".into()),
            ("KNOTREL_REQUEST_TIMEOUT_MS".into(), "250".into()),
            ("KNOTREL_SHUTDOWN_TIMEOUT_MS".into(), "3600000".into()),
            ("KNOTREL_IMPORT_STALL_TIMEOUT_MS".into(), "75".into()),
            ("KNOTREL_BACKUP_STALL_TIMEOUT_MS".into(), "80".into()),
        ])
        .unwrap();
        assert_eq!(loaded.max_connections(), 3);
        assert_eq!(loaded.header_read_timeout(), Duration::from_millis(1));
        assert_eq!(loaded.request_timeout(), Duration::from_millis(250));
        assert_eq!(loaded.shutdown_timeout(), Duration::from_secs(3600));
        assert_eq!(loaded.import_stall_timeout(), Duration::from_millis(75));
        assert_eq!(loaded.backup_stall_timeout(), Duration::from_millis(80));
        let common = [
            "",
            "0",
            "-1",
            "+1",
            " 1",
            "1.5",
            "1s",
            "unlimited",
            "18446744073709551616",
        ];
        let cases = [
            ("KNOTREL_MAX_CONNECTIONS", "1000001"),
            ("KNOTREL_HEADER_READ_TIMEOUT_MS", "3600001"),
            ("KNOTREL_REQUEST_TIMEOUT_MS", "3600001"),
            ("KNOTREL_SHUTDOWN_TIMEOUT_MS", "3600001"),
            ("KNOTREL_IMPORT_STALL_TIMEOUT_MS", "3600001"),
            ("KNOTREL_BACKUP_STALL_TIMEOUT_MS", "0"),
        ];
        for (key, over_limit) in cases {
            for value in common.into_iter().chain([over_limit]) {
                let error = ServerConfig::from_variables([(key.into(), value.into())])
                    .map(|_| ())
                    .unwrap_err();
                assert!(error.to_string().starts_with(key), "{key}={value}");
            }
        }
        assert!(defaults.clone().with_max_connections(0).is_err());
        assert!(
            defaults
                .clone()
                .with_request_timeout(Duration::ZERO)
                .is_err()
        );
        assert!(
            defaults
                .with_shutdown_timeout(Duration::from_secs(3601))
                .is_err()
        );
    }

    #[test]
    fn max_concurrent_queries_configuration_and_limits() {
        let defaults = ServerConfig::default();
        assert_eq!(defaults.max_concurrent_queries(), None);
        let parsed =
            ServerConfig::from_variables([("KNOTREL_MAX_CONCURRENT_QUERIES".into(), "4".into())])
                .unwrap();
        assert_eq!(parsed.max_concurrent_queries(), Some(4));
        let parsed = ServerConfig::from_variables([
            ("KNOTREL_MAX_PENDING_JOBS".into(), "8".into()),
            ("KNOTREL_MAX_CONCURRENT_QUERIES".into(), "8".into()),
        ])
        .unwrap();
        assert_eq!(parsed.max_concurrent_queries(), Some(8));
        for (pending, limit) in [
            ("32", "0"),
            ("8", "9"),
            ("32", "-1"),
            ("32", "four"),
            ("32", ""),
        ] {
            let err = ServerConfig::from_variables([
                ("KNOTREL_MAX_PENDING_JOBS".into(), pending.into()),
                ("KNOTREL_MAX_CONCURRENT_QUERIES".into(), limit.into()),
            ])
            .unwrap_err();
            assert!(
                err.to_string().contains("KNOTREL_MAX_CONCURRENT_QUERIES"),
                "{pending} {limit}: {err}"
            );
        }
        assert!(
            defaults
                .clone()
                .with_max_concurrent_queries(Some(32))
                .is_ok()
        );
        assert!(
            defaults
                .clone()
                .with_max_concurrent_queries(Some(33))
                .is_err()
        );
        assert!(defaults.with_max_concurrent_queries(None).is_ok());
    }

    #[test]
    fn tenant_quotas_configuration_and_limits() {
        let defaults = ServerConfig::default();
        assert_eq!(defaults.tenant_max_graphs(), 16);
        assert_eq!(defaults.tenant_max_pending_jobs(), 64);
        assert!(defaults.tenant_max_executing_jobs() >= 1);
        let custom = ServerConfig::from_variables([
            ("KNOTREL_TENANT_MAX_GRAPHS".into(), "0".into()),
            ("KNOTREL_TENANT_MAX_PENDING_JOBS".into(), "5".into()),
            ("KNOTREL_TENANT_MAX_EXECUTING_JOBS".into(), "2".into()),
        ])
        .unwrap();
        assert_eq!(
            (
                custom.tenant_max_graphs(),
                custom.tenant_max_pending_jobs(),
                custom.tenant_max_executing_jobs()
            ),
            (0, 5, 2)
        );
        for (name, value) in [
            ("KNOTREL_TENANT_MAX_EXECUTING_JOBS", "0"),
            ("KNOTREL_TENANT_MAX_GRAPHS", "-1"),
            ("KNOTREL_TENANT_MAX_PENDING_JOBS", "many"),
        ] {
            assert!(
                ServerConfig::from_variables([(name.into(), value.into())]).is_err(),
                "{name}={value}"
            );
        }
        assert!(defaults.with_tenant_quotas(1, 1, usize::MAX).is_err());
    }

    #[test]
    fn feeder_reserved_jobs_configuration_and_limits() {
        let defaults = ServerConfig::from_variables([]).unwrap();
        assert_eq!(
            defaults.feeder_reserved_jobs(),
            ServerConfig::DEFAULT_FEEDER_RESERVED_JOBS
        );
        let custom =
            ServerConfig::from_variables([("KNOTREL_FEEDER_RESERVED_JOBS".into(), "8".into())])
                .unwrap();
        assert_eq!(custom.feeder_reserved_jobs(), 8);
        for bad in ["0", "65", "-1", "four", ""] {
            assert!(
                ServerConfig::from_variables([("KNOTREL_FEEDER_RESERVED_JOBS".into(), bad.into())])
                    .is_err(),
                "{bad:?} must be rejected"
            );
        }
        assert!(defaults.clone().with_feeder_reserved_jobs(64).is_ok());
        assert!(defaults.with_feeder_reserved_jobs(65).is_err());
    }

    #[test]
    fn dedup_window_size_configuration_and_limits() {
        let defaults = ServerConfig::from_variables([]).unwrap();
        assert_eq!(
            defaults.dedup_window_size(),
            ServerConfig::DEFAULT_DEDUP_WINDOW_SIZE
        );
        let custom =
            ServerConfig::from_variables([("KNOTREL_DEDUP_WINDOW_SIZE".into(), "5000".into())])
                .unwrap();
        assert_eq!(custom.dedup_window_size(), 5000);

        assert!(defaults.clone().with_dedup_window_size(0).is_err());
        assert!(defaults.clone().with_dedup_window_size(1_000_001).is_err());
        assert!(defaults.with_dedup_window_size(10).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn non_unicode_configuration_is_rejected_but_unrelated_environment_is_ignored() {
        use std::os::unix::ffi::OsStringExt;
        assert!(
            ServerConfig::from_variables([(
                "KNOTREL_ENGINE".into(),
                OsString::from_vec(vec![0xff])
            )])
            .is_err()
        );
        assert!(
            ServerConfig::from_variables([(
                OsString::from_vec(b"KNOTREL_\xff".to_vec()),
                "ett".into()
            )])
            .is_err()
        );
        assert!(
            ServerConfig::from_variables([(
                OsString::from_vec(vec![0xff]),
                OsString::from_vec(vec![0xff])
            )])
            .is_ok()
        );
    }

    #[test]
    fn console_variables_are_ignored() {
        let config = ServerConfig::from_variables([
            (
                "KNOTREL_CONSOLE_UPSTREAM".into(),
                "http://knotrel:8080".into(),
            ),
            ("KNOTREL_CONSOLE_UPSTREAM_TIMEOUT".into(), "35s".into()),
            ("KNOTREL_CONSOLE_LISTEN".into(), "127.0.0.1:8080".into()),
            ("KNOTREL_CONSOLE_SERVER_NAMES".into(), "localhost".into()),
            ("KNOTREL_CONSOLE_SERVER_LABEL".into(), "demo".into()),
            // The prefix is reserved as a whole, including future names.
            ("KNOTREL_CONSOLE_FUTURE_SETTING".into(), "x".into()),
            ("KNOTREL_CONSOLE_".into(), "".into()),
            ("KNOTREL_ENGINE".into(), "hdt".into()),
        ])
        .unwrap();
        assert_eq!(config.engine(), EngineConfig::Hdt);
        assert_eq!(config.address(), ServerConfig::default().address());
    }

    #[test]
    fn authentication_settings() {
        let vars = |pairs: &[(&str, &str)]| {
            ServerConfig::from_variables(
                pairs
                    .iter()
                    .map(|(name, value)| (OsString::from(name), OsString::from(value))),
            )
        };
        assert!(!vars(&[]).unwrap().authentication().is_enabled());
        assert!(
            !vars(&[("KNOTREL_AUTH", "none")])
                .unwrap()
                .authentication()
                .is_enabled()
        );
        let gateway = vars(&[("KNOTREL_AUTH", "gateway-identity")]).unwrap();
        assert_eq!(gateway.authentication().mode(), Some("gateway-identity"));
        assert!(
            gateway
                .authentication()
                .gateway()
                .unwrap()
                .trusted_peers()
                .is_none()
        );
        let peers = vars(&[
            ("KNOTREL_AUTH", "gateway-identity"),
            ("KNOTREL_AUTH_TRUSTED_PEERS", "10.0.0.5, fd00::/8"),
        ])
        .unwrap();
        assert_eq!(
            peers
                .authentication()
                .gateway()
                .unwrap()
                .trusted_peers()
                .unwrap()
                .len(),
            2
        );
        for bad in [
            vec![("KNOTREL_AUTH", "jwt")],
            vec![("KNOTREL_AUTH", "Gateway-Identity")],
            vec![("KNOTREL_AUTH_TRUSTED_PEERS", "10.0.0.5")],
            vec![
                ("KNOTREL_AUTH", "none"),
                ("KNOTREL_AUTH_TRUSTED_PEERS", "10.0.0.5"),
            ],
            vec![
                ("KNOTREL_AUTH", "gateway-identity"),
                ("KNOTREL_AUTH_TRUSTED_PEERS", ""),
            ],
            vec![
                ("KNOTREL_AUTH", "gateway-identity"),
                ("KNOTREL_AUTH_TRUSTED_PEERS", "10.0.0.5,"),
            ],
            vec![
                ("KNOTREL_AUTH", "gateway-identity"),
                ("KNOTREL_AUTH_TRUSTED_PEERS", "gateway"),
            ],
            vec![("KNOTREL_AUTH_TOKEN", "x")],
        ] {
            assert!(vars(&bad).is_err(), "{bad:?}");
        }
        // Enabling authentication never relaxes the loopback rule.
        let error = vars(&[
            ("KNOTREL_AUTH", "gateway-identity"),
            ("KNOTREL_ADDR", "0.0.0.0:8080"),
        ])
        .unwrap_err();
        assert!(
            error.to_string().contains("KNOTREL_ALLOW_NON_LOOPBACK"),
            "{error}"
        );
        assert!(
            vars(&[
                ("KNOTREL_AUTH", "gateway-identity"),
                ("KNOTREL_ADDR", "0.0.0.0:8080"),
                ("KNOTREL_ALLOW_NON_LOOPBACK", "true"),
            ])
            .is_ok()
        );
    }

    #[test]
    fn listener_tls_needs_its_files_and_refuses_gateway_identity() {
        use crate::internal::tls::test_certs::pem;
        let vars = |pairs: &[(&str, &str)]| {
            ServerConfig::from_variables(
                pairs
                    .iter()
                    .map(|(name, value)| (OsString::from(name), OsString::from(value))),
            )
        };
        let file = |name: &str| pem(name).to_str().unwrap().to_owned();
        let (cert, key, other) = (file("n1"), file("n1-key"), file("n2-key"));
        let files = [
            ("KNOTREL_TLS_CERT_FILE", cert.as_str()),
            ("KNOTREL_TLS_KEY_FILE", key.as_str()),
        ];
        let server = ("KNOTREL_TLS", "server");
        assert!(vars(&[server, files[0], files[1]]).unwrap().tls());
        assert!(!vars(&[]).unwrap().tls());
        assert!(!vars(&[("KNOTREL_TLS", "off")]).unwrap().tls());
        for (settings, expected) in [
            (
                vec![("KNOTREL_TLS", "mutual")],
                "KNOTREL_TLS must be off or server",
            ),
            (
                vec![server, files[1]],
                "KNOTREL_TLS=server needs KNOTREL_TLS_CERT_FILE",
            ),
            (
                vec![server, files[0]],
                "KNOTREL_TLS=server needs KNOTREL_TLS_KEY_FILE",
            ),
            (
                vec![files[1]],
                "KNOTREL_TLS_KEY_FILE requires KNOTREL_TLS=server",
            ),
            (
                vec![("KNOTREL_TLS", "off"), files[0]],
                "KNOTREL_TLS_CERT_FILE requires KNOTREL_TLS=server",
            ),
            (
                vec![server, files[0], ("KNOTREL_TLS_KEY_FILE", &other)],
                "KNOTREL_TLS=server: invalid TLS key file",
            ),
            (
                vec![
                    server,
                    files[0],
                    files[1],
                    ("KNOTREL_AUTH", "gateway-identity"),
                ],
                "KNOTREL_TLS=server cannot be used with KNOTREL_AUTH=gateway-identity",
            ),
        ] {
            let error = vars(&settings).unwrap_err().to_string();
            assert!(error.starts_with(expected), "{settings:?}: {error}");
        }
    }

    #[test]
    fn client_certificates_need_tls_and_their_files() {
        use crate::internal::tls::test_certs::pem;
        let vars = |pairs: &[(&str, &str)]| {
            ServerConfig::from_variables(
                pairs
                    .iter()
                    .map(|(name, value)| (OsString::from(name), OsString::from(value))),
            )
        };
        let file = |path: std::path::PathBuf| path.to_str().unwrap().to_owned();
        let fixture = |name: &str| file(crate::client_certificates::test_files::path(name));
        let (cert, key) = (file(pem("n1")), file(pem("n1-key")));
        let (ca, map, cluster_map) = (
            fixture("ca.pem"),
            fixture("map.json"),
            fixture("cluster-map.json"),
        );
        let auth = ("KNOTREL_AUTH", "client-certificate");
        let ca = ("KNOTREL_TLS_CLIENT_CA_FILE", ca.as_str());
        let map = ("KNOTREL_AUTH_CERTIFICATE_MAP_FILE", map.as_str());
        let tls = [
            ("KNOTREL_TLS", "server"),
            ("KNOTREL_TLS_CERT_FILE", cert.as_str()),
            ("KNOTREL_TLS_KEY_FILE", key.as_str()),
        ];
        let with = |more: &[(&str, &str)]| {
            let all: Vec<_> = tls.iter().chain(more).copied().collect();
            vars(&all)
        };
        let config = with(&[auth, ca, map, ("KNOTREL_RATE_LIMIT", "5/s")]).unwrap();
        assert_eq!(config.authentication().mode(), Some("client-certificate"));
        assert!(config.tls() && config.authentication().rate_limit().is_some());
        for (result, expected) in [
            (
                vars(&[auth, ca, map]),
                "KNOTREL_AUTH=client-certificate requires KNOTREL_TLS=server",
            ),
            (
                with(&[auth, map]),
                "KNOTREL_AUTH=client-certificate needs KNOTREL_TLS_CLIENT_CA_FILE",
            ),
            (
                with(&[auth, ca]),
                "KNOTREL_AUTH=client-certificate needs KNOTREL_AUTH_CERTIFICATE_MAP_FILE",
            ),
            (
                with(&[ca]),
                "KNOTREL_TLS_CLIENT_CA_FILE requires KNOTREL_AUTH=client-certificate",
            ),
            (
                with(&[("KNOTREL_AUTH", "none"), map]),
                "KNOTREL_AUTH_CERTIFICATE_MAP_FILE requires KNOTREL_AUTH=client-certificate",
            ),
            (
                with(&[auth, ca, map, ("KNOTREL_AUTH_TRUSTED_PEERS", "10.0.0.5")]),
                "KNOTREL_AUTH_TRUSTED_PEERS requires KNOTREL_AUTH=gateway-identity",
            ),
            (
                with(&[auth, ca, ("KNOTREL_AUTH_CERTIFICATE_MAP_FILE", ca.1)]),
                "KNOTREL_AUTH=client-certificate: invalid certificate map",
            ),
            (
                with(&[
                    auth,
                    ca,
                    ("KNOTREL_AUTH_CERTIFICATE_MAP_FILE", &cluster_map),
                ]),
                "KNOTREL_AUTH=client-certificate: invalid certificate map",
            ),
        ] {
            let error = result.unwrap_err().to_string();
            assert!(error.starts_with(expected), "{expected}: {error}");
        }
    }

    #[test]
    #[should_panic(expected = "client certificates need a TLS listener")]
    fn client_certificates_without_tls_build_no_router() {
        use crate::client_certificates::{ClientCertificates, test_files::path};
        let certificates = ClientCertificates::load(path("ca.pem"), path("map.json")).unwrap();
        let config = ServerConfig::default()
            .with_authentication(Authentication::client_certificate(certificates));
        let _ = crate::router_with_config(config);
    }

    #[test]
    #[should_panic(expected = "gateway identity headers are not trusted on a TLS listener")]
    fn gateway_identity_selected_after_tls_builds_no_router() {
        use crate::internal::tls::test_certs::pem;
        let config = ServerConfig::default()
            .with_tls(pem("n1"), pem("n1-key"))
            .unwrap()
            .with_authentication(Authentication::gateway_identity(GatewayIdentity::new()));
        let _ = crate::router_with_config(config);
    }

    #[test]
    fn rate_limit_and_audit_settings_require_a_verified_identity() {
        use crate::auth::RatePeriod;
        let vars = |pairs: &[(&str, &str)]| {
            ServerConfig::from_variables(
                pairs
                    .iter()
                    .map(|(name, value)| (OsString::from(name), OsString::from(value))),
            )
        };
        let gateway = ("KNOTREL_AUTH", "gateway-identity");
        let defaults = vars(&[gateway]).unwrap();
        assert_eq!(defaults.authentication().rate_limit(), None);
        assert_eq!(defaults.authentication().audit(), AuditLevel::Off);

        let limited = vars(&[gateway, ("KNOTREL_RATE_LIMIT", "120/min")]).unwrap();
        let limit = limited.authentication().rate_limit().unwrap();
        assert_eq!(
            (limit.requests(), limit.period(), limit.burst()),
            (120, RatePeriod::Minute, 120)
        );
        let burst = vars(&[
            gateway,
            ("KNOTREL_RATE_LIMIT", "50/s"),
            ("KNOTREL_RATE_LIMIT_BURST", "7"),
            ("KNOTREL_AUDIT", "changes"),
        ])
        .unwrap();
        let limit = burst.authentication().rate_limit().unwrap();
        assert_eq!(
            (limit.requests(), limit.period(), limit.burst()),
            (50, RatePeriod::Second, 7)
        );
        assert_eq!(burst.authentication().audit(), AuditLevel::Changes);
        assert_eq!(
            vars(&[gateway, ("KNOTREL_AUDIT", "all")])
                .unwrap()
                .authentication()
                .audit(),
            AuditLevel::All
        );
        // `off` is accepted without authentication; nothing else is.
        assert!(vars(&[("KNOTREL_RATE_LIMIT", "off"), ("KNOTREL_AUDIT", "off")]).is_ok());

        let cases: Vec<(Vec<(&str, &str)>, &str)> = vec![
            (
                vec![("KNOTREL_RATE_LIMIT", "10/s")],
                "KNOTREL_RATE_LIMIT requires KNOTREL_AUTH",
            ),
            (
                vec![("KNOTREL_AUTH", "none"), ("KNOTREL_AUDIT", "changes")],
                "KNOTREL_AUDIT requires KNOTREL_AUTH",
            ),
            (
                vec![gateway, ("KNOTREL_RATE_LIMIT_BURST", "5")],
                "KNOTREL_RATE_LIMIT_BURST requires KNOTREL_RATE_LIMIT",
            ),
            (
                vec![
                    gateway,
                    ("KNOTREL_RATE_LIMIT", "off"),
                    ("KNOTREL_RATE_LIMIT_BURST", "5"),
                ],
                "KNOTREL_RATE_LIMIT_BURST requires KNOTREL_RATE_LIMIT",
            ),
            (
                vec![gateway, ("KNOTREL_AUDIT", "Changes")],
                "KNOTREL_AUDIT must be",
            ),
        ];
        for (pairs, expected) in cases {
            let error = vars(&pairs).unwrap_err().to_string();
            assert!(error.contains(expected), "{pairs:?}: {error}");
        }
        for bad in [
            "",
            "0/s",
            "1000001/s",
            "10",
            "10/h",
            "10/sec",
            "+10/s",
            " 10/s",
            "10 /s",
            "1e3/s",
            "18446744073709551616/s",
        ] {
            let error = vars(&[gateway, ("KNOTREL_RATE_LIMIT", bad)])
                .unwrap_err()
                .to_string();
            assert!(
                error.starts_with("KNOTREL_RATE_LIMIT must be"),
                "{bad:?}: {error}"
            );
        }
        for bad in ["", "0", "1000001", "-1", "x", "18446744073709551616"] {
            let error = vars(&[
                gateway,
                ("KNOTREL_RATE_LIMIT", "10/s"),
                ("KNOTREL_RATE_LIMIT_BURST", bad),
            ])
            .unwrap_err()
            .to_string();
            assert!(
                error.starts_with("KNOTREL_RATE_LIMIT_BURST must be"),
                "{bad:?}: {error}"
            );
        }
    }

    #[test]
    fn console_legacy_aliases_are_ignored() {
        let config = ServerConfig::from_variables([
            ("KNOTREL_UPSTREAM".into(), "http://knotrel:8080".into()),
            ("KNOTREL_UPSTREAM_TIMEOUT".into(), "35s".into()),
        ])
        .unwrap();
        assert_eq!(config.engine(), EngineConfig::default());
    }

    #[test]
    fn unknown_server_like_names_still_fail() {
        for name in [
            "KNOTREL_UPSTREAM_URL",
            "KNOTREL_UPSTREAMS",
            "KNOTREL_CONSOLE",
            "KNOTREL_CONSOLEUPSTREAM",
            "KNOTREL_console_UPSTREAM",
            "KNOTREL_ADDRESS",
            "KNOTREL_MAX_NODE",
        ] {
            let error = ServerConfig::from_variables([(name.into(), "1".into())]).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(&format!("unknown setting: {name}")),
                "{name}: {error}"
            );
        }
    }

    /// The operator's credentials (`knotrel-server cluster`, #409 W4) are no
    /// server setting: a node given one refuses to start, so they stay off
    /// the nodes.
    #[test]
    fn operator_credentials_fail_a_server_startup() {
        for name in [
            "KNOTREL_OPERATOR_ETCD_USER",
            "KNOTREL_OPERATOR_ETCD_PASSWORD_FILE",
            "KNOTREL_OPERATOR_ETCD_CERT_FILE",
            "KNOTREL_OPERATOR_ETCD_KEY_FILE",
        ] {
            let error = ServerConfig::from_variables([(name.into(), "x".into())]).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(&format!("unknown setting: {name}")),
                "{name}: {error}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn non_unicode_console_values_are_ignored() {
        use std::os::unix::ffi::OsStringExt;
        assert!(
            ServerConfig::from_variables([(
                "KNOTREL_CONSOLE_SERVER_LABEL".into(),
                OsString::from_vec(vec![0xff])
            )])
            .is_ok()
        );
    }

    #[test]
    fn knotrel_mode_durable_needs_a_data_directory() {
        let error = ServerConfig::from_variables([("KNOTREL_MODE".into(), "durable".into())])
            .unwrap_err()
            .to_string();
        assert!(error.contains("KNOTREL_DATA_DIR"), "{error}");
        let error = ServerConfig::from_variables([("KNOTREL_MODE".into(), "bogus".into())])
            .unwrap_err()
            .to_string();
        assert!(error.contains("durable"), "{error}");
        let dir =
            std::env::temp_dir().join(format!("knotrel-config-durable-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = ServerConfig::from_variables([
            ("KNOTREL_MODE".into(), "durable".into()),
            ("KNOTREL_DATA_DIR".into(), dir.display().to_string().into()),
        ])
        .unwrap();
        assert!(config.durable_default_graph());
        assert_eq!(config.mode(), ServerMode::Standalone);
        drop(config);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn memory_budget_settings_parse_inherit_and_validate() {
        let vars = |pairs: &[(&str, &str)]| {
            ServerConfig::from_variables(
                pairs
                    .iter()
                    .map(|(name, value)| ((*name).into(), (*value).into()))
                    .collect::<Vec<(OsString, OsString)>>(),
            )
        };
        let off = vars(&[]).unwrap();
        assert_eq!(off.memory_budget(), None);
        assert_eq!(off.tenant_memory_budget(), None);
        assert_eq!(off.graph_memory_budget(), None);
        assert_eq!(off.max_concurrent_loads(), 2);
        assert_eq!(off.max_queued_loads(), 64);
        assert_eq!(off.residency_cooldown(), Duration::from_secs(30));
        assert_eq!(off.memory_watermarks(), (90, 80));
        assert!(off.residency_config().budgets().is_none());
        assert_eq!(
            off.residency_config().graph_overhead(),
            64 * 1024,
            "the approved fixed amount per graph"
        );

        // Inheritance: the tenant budget defaults to the global one and the
        // graph budget to the tenant one.
        let global = vars(&[("KNOTREL_MEMORY_BUDGET", "1000000")]).unwrap();
        assert_eq!(global.memory_budget(), Some(1_000_000));
        assert_eq!(global.tenant_memory_budget(), Some(1_000_000));
        assert_eq!(global.graph_memory_budget(), Some(1_000_000));
        let tenant = vars(&[
            ("KNOTREL_MEMORY_BUDGET", "1000000"),
            ("KNOTREL_TENANT_MEMORY_BUDGET", "5000"),
        ])
        .unwrap();
        assert_eq!(tenant.graph_memory_budget(), Some(5000));
        let all = vars(&[
            ("KNOTREL_MEMORY_BUDGET", "1000000"),
            ("KNOTREL_TENANT_MEMORY_BUDGET", "5000"),
            ("KNOTREL_GRAPH_MEMORY_BUDGET", "700"),
            ("KNOTREL_MAX_CONCURRENT_LOADS", "4"),
            ("KNOTREL_MAX_QUEUED_LOADS", "0"),
            ("KNOTREL_RESIDENCY_COOLDOWN_MS", "1500"),
            ("KNOTREL_MEMORY_HIGH_WATERMARK", "95"),
            ("KNOTREL_MEMORY_LOW_WATERMARK", "50"),
        ])
        .unwrap();
        assert_eq!(all.graph_memory_budget(), Some(700));
        assert_eq!((all.max_concurrent_loads(), all.max_queued_loads()), (4, 0));
        assert_eq!(all.residency_cooldown(), Duration::from_millis(1500));
        assert_eq!(all.memory_watermarks(), (95, 50));
        let runtime = all.residency_config();
        let budgets = runtime.budgets().unwrap();
        assert_eq!(
            (budgets.global(), budgets.tenant(), budgets.graph()),
            (1_000_000, 5000, 700)
        );
        assert_eq!(runtime.max_concurrent_loads(), 4);
        assert_eq!(runtime.max_queued_loads(), 0);
        assert_eq!(runtime.cooldown(), Duration::from_millis(1500));
        assert_eq!(runtime.watermarks(), (95, 50));

        // Every other setting needs the global budget.
        for name in [
            "KNOTREL_TENANT_MEMORY_BUDGET",
            "KNOTREL_GRAPH_MEMORY_BUDGET",
            "KNOTREL_MAX_CONCURRENT_LOADS",
            "KNOTREL_MAX_QUEUED_LOADS",
            "KNOTREL_RESIDENCY_COOLDOWN_MS",
            "KNOTREL_MEMORY_HIGH_WATERMARK",
            "KNOTREL_MEMORY_LOW_WATERMARK",
        ] {
            let error = vars(&[(name, "1")]).unwrap_err().to_string();
            assert_eq!(error, format!("{name} requires KNOTREL_MEMORY_BUDGET"));
        }
        for (pairs, needle) in [
            (
                vec![("KNOTREL_MEMORY_BUDGET", "0")],
                "KNOTREL_MEMORY_BUDGET",
            ),
            (
                vec![("KNOTREL_MEMORY_BUDGET", "1 GiB")],
                "KNOTREL_MEMORY_BUDGET",
            ),
            (
                vec![("KNOTREL_MEMORY_BUDGET", "-1")],
                "KNOTREL_MEMORY_BUDGET",
            ),
            (
                vec![("KNOTREL_MEMORY_BUDGET", "99999999999999999999999")],
                "out of range",
            ),
            (
                vec![
                    ("KNOTREL_MEMORY_BUDGET", "1"),
                    ("KNOTREL_TENANT_MEMORY_BUDGET", "0"),
                ],
                "KNOTREL_TENANT_MEMORY_BUDGET",
            ),
            (
                vec![
                    ("KNOTREL_MEMORY_BUDGET", "1"),
                    ("KNOTREL_GRAPH_MEMORY_BUDGET", "0"),
                ],
                "KNOTREL_GRAPH_MEMORY_BUDGET",
            ),
            (
                vec![
                    ("KNOTREL_MEMORY_BUDGET", "1"),
                    ("KNOTREL_MAX_CONCURRENT_LOADS", "0"),
                ],
                "KNOTREL_MAX_CONCURRENT_LOADS",
            ),
            (
                vec![
                    ("KNOTREL_MEMORY_BUDGET", "1"),
                    ("KNOTREL_MAX_CONCURRENT_LOADS", "65"),
                ],
                "KNOTREL_MAX_CONCURRENT_LOADS",
            ),
            (
                vec![
                    ("KNOTREL_MEMORY_BUDGET", "1"),
                    ("KNOTREL_MAX_QUEUED_LOADS", "4097"),
                ],
                "KNOTREL_MAX_QUEUED_LOADS",
            ),
            (
                vec![
                    ("KNOTREL_MEMORY_BUDGET", "1"),
                    ("KNOTREL_RESIDENCY_COOLDOWN_MS", "3600001"),
                ],
                "KNOTREL_RESIDENCY_COOLDOWN_MS",
            ),
            (
                vec![
                    ("KNOTREL_MEMORY_BUDGET", "1"),
                    ("KNOTREL_MEMORY_LOW_WATERMARK", "90"),
                ],
                "KNOTREL_MEMORY_HIGH_WATERMARK",
            ),
            (
                vec![
                    ("KNOTREL_MEMORY_BUDGET", "1"),
                    ("KNOTREL_MEMORY_HIGH_WATERMARK", "300"),
                ],
                "KNOTREL_MEMORY_HIGH_WATERMARK",
            ),
            (
                vec![
                    ("KNOTREL_MEMORY_BUDGET", "1"),
                    ("KNOTREL_MEMORY_LOW_WATERMARK", "0"),
                ],
                "KNOTREL_MEMORY_LOW_WATERMARK",
            ),
        ] {
            let error = vars(&pairs).unwrap_err().to_string();
            assert!(error.contains(needle), "{pairs:?}: {error}");
        }
    }

    #[test]
    fn wal_checkpoint_bytes_configuration_and_bounds() {
        let defaults = ServerConfig::default();
        assert_eq!(
            defaults.wal_checkpoint_bytes(),
            ServerConfig::DEFAULT_WAL_CHECKPOINT_BYTES
        );
        let cfg = ServerConfig::from_variables([(
            "KNOTREL_WAL_CHECKPOINT_BYTES".into(),
            "1048576".into(),
        )])
        .unwrap();
        assert_eq!(cfg.wal_checkpoint_bytes(), 1_048_576);
        let off =
            ServerConfig::from_variables([("KNOTREL_WAL_CHECKPOINT_BYTES".into(), "0".into())])
                .unwrap();
        assert_eq!(off.wal_checkpoint_bytes(), 0);
        for value in [
            "1048575",
            "1099511627777",
            "99999999999999999999999",
            "-1",
            "",
        ] {
            let error = ServerConfig::from_variables([(
                "KNOTREL_WAL_CHECKPOINT_BYTES".into(),
                value.into(),
            )])
            .unwrap_err()
            .to_string();
            assert!(
                error.contains("KNOTREL_WAL_CHECKPOINT_BYTES"),
                "{value}: {error}"
            );
        }
        assert!(
            defaults
                .with_wal_checkpoint_bytes(ServerConfig::MAX_WAL_CHECKPOINT_BYTES)
                .is_ok()
        );
    }

    #[test]
    fn additional_configuration_validation_and_getters() {
        // Unknown KNOTREL_ setting
        let err =
            ServerConfig::from_variables([("KNOTREL_FOOBAR".into(), "1".into())]).unwrap_err();
        assert!(err.to_string().contains("unknown setting: KNOTREL_FOOBAR"));

        // Malformed KNOTREL_ADDR
        let err = ServerConfig::from_variables([("KNOTREL_ADDR".into(), "not_an_ip".into())])
            .unwrap_err();
        assert!(err.to_string().contains("must be an IP socket address"));

        // KNOTREL_ENGINE=hdt and invalid
        let cfg = ServerConfig::from_variables([("KNOTREL_ENGINE".into(), "hdt".into())]).unwrap();
        assert_eq!(cfg.engine(), EngineConfig::Hdt);
        let err =
            ServerConfig::from_variables([("KNOTREL_ENGINE".into(), "unknown_engine".into())])
                .unwrap_err();
        assert!(err.to_string().contains("KNOTREL_ENGINE must be"));

        // KNOTREL_MODE
        let cfg = ServerConfig::from_variables([("KNOTREL_MODE".into(), "source_managed".into())])
            .unwrap();
        assert_eq!(cfg.mode(), ServerMode::SourceManaged);
        let cfg2 = ServerConfig::from_variables([("KNOTREL_MODE".into(), "source-managed".into())])
            .unwrap();
        assert_eq!(cfg2.mode(), ServerMode::SourceManaged);
        let err = ServerConfig::from_variables([("KNOTREL_MODE".into(), "invalid_mode".into())])
            .unwrap_err();
        assert!(err.to_string().contains("KNOTREL_MODE must be"));

        // KNOTREL_MAX_PENDING_JOBS non-numeric
        let err = ServerConfig::from_variables([("KNOTREL_MAX_PENDING_JOBS".into(), "abc".into())])
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("must be a positive decimal integer")
        );
        let err = ServerConfig::from_variables([("KNOTREL_MAX_PENDING_JOBS".into(), "".into())])
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("must be a positive decimal integer")
        );

        // KNOTREL_MAX_IMPORT_BODY_BYTES
        let cfg =
            ServerConfig::from_variables([("KNOTREL_MAX_IMPORT_BODY_BYTES".into(), "1024".into())])
                .unwrap();
        assert_eq!(cfg.max_import_body_bytes(), 1024);

        // with_max_import_body_bytes bounds
        let defaults = ServerConfig::default();
        assert!(defaults.clone().with_max_import_body_bytes(0).is_err());
        assert!(
            defaults
                .clone()
                .with_max_import_body_bytes(ServerConfig::MAX_IMPORT_BODY_LIMIT + 1)
                .is_err()
        );
        assert!(defaults.clone().with_max_import_body_bytes(1024).is_ok());

        // with_dedup_window_size bounds
        assert!(defaults.clone().with_dedup_window_size(0).is_err());
        assert!(
            defaults
                .clone()
                .with_dedup_window_size(ServerConfig::MAX_DEDUP_WINDOW_SIZE + 1)
                .is_err()
        );
        assert!(defaults.clone().with_dedup_window_size(100).is_ok());

        // KNOTREL_DEDUP_WINDOW_SIZE env
        let cfg = ServerConfig::from_variables([("KNOTREL_DEDUP_WINDOW_SIZE".into(), "50".into())])
            .unwrap();
        assert_eq!(cfg.dedup_window_size(), 50);

        // with_graph_limits and graph_limits
        let limits = knotrel_core::GraphLimits {
            max_nodes: Some(10),
            max_edges: Some(20),
        };
        let cfg = defaults.clone().with_graph_limits(limits);
        assert_eq!(cfg.graph_limits(), limits);

        // Getters
        assert_eq!(
            defaults.header_read_timeout(),
            ServerConfig::DEFAULT_HEADER_READ_TIMEOUT
        );
        assert_eq!(defaults.mode(), ServerMode::Standalone);
    }

    #[test]
    fn snapshot_dir_is_opened_last_and_only_in_source_managed_mode() {
        let dir = std::env::temp_dir().join(format!(
            "knotrel-config-snapshot-dir-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let variable = |mode: &str, extra: Option<(&str, &str)>| {
            let mut variables: Vec<(OsString, OsString)> = vec![
                ("KNOTREL_MODE".into(), mode.into()),
                ("KNOTREL_SNAPSHOT_DIR".into(), dir.clone().into_os_string()),
            ];
            variables.extend(extra.map(|(name, value)| (name.into(), value.into())));
            ServerConfig::from_variables(variables)
        };
        let error = variable("standalone", None).unwrap_err().to_string();
        assert!(error.starts_with("KNOTREL_SNAPSHOT_DIR requires KNOTREL_MODE=source_managed"));
        // Another invalid setting fails first: the directory is not created.
        let error = variable("source_managed", Some(("KNOTREL_MAX_NODES", "x")))
            .unwrap_err()
            .to_string();
        assert!(error.starts_with("KNOTREL_MAX_NODES"), "{error}");
        assert!(!dir.exists());

        let config = variable("source_managed", Some(("KNOTREL_MAX_NODES", "5"))).unwrap();
        assert_eq!(config.snapshot_dir(), Some(dir.as_path()));
        assert!(dir.is_dir());
        let error = variable("source-managed", None).unwrap_err().to_string();
        assert!(error.starts_with("KNOTREL_SNAPSHOT_DIR: "), "{error}");
        assert!(error.contains("locked"), "{error}");
        drop(config);
        assert!(ServerConfig::default().snapshot_dir().is_none());
        let error = ServerConfig::default()
            .with_mode(ServerMode::SourceManaged)
            .with_snapshot_dir("")
            .unwrap_err()
            .to_string();
        assert!(error.contains("nonempty"), "{error}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A fresh directory path for a test, removed first.
    fn data_dir_for(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "knotrel-config-data-dir-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn variables(pairs: &[(&str, &std::ffi::OsStr)]) -> Vec<(OsString, OsString)> {
        pairs
            .iter()
            .map(|(name, value)| (OsString::from(name), value.to_os_string()))
            .collect()
    }

    #[test]
    fn the_data_directory_and_graph_limit_are_read_from_the_environment() {
        let dir = data_dir_for("env");
        let config = ServerConfig::from_variables(variables(&[
            ("KNOTREL_DATA_DIR", dir.as_os_str()),
            ("KNOTREL_MAX_GRAPHS", "5".as_ref()),
        ]))
        .unwrap();
        assert_eq!(config.data_dir(), Some(dir.as_path()));
        assert_eq!(config.max_graphs(), 5);
        assert!(format!("{config:?}").contains("Persistence"));
        drop(config);

        let error =
            ServerConfig::from_variables(variables(&[("KNOTREL_MAX_GRAPHS", "0".as_ref())]))
                .unwrap_err()
                .to_string();
        assert!(error.contains("KNOTREL_MAX_GRAPHS"), "{error}");
        let error = ServerConfig::from_variables(variables(&[(
            "KNOTREL_MAX_GRAPHS",
            "18446744073709551616".as_ref(),
        )]));
        assert!(error.is_err());

        let error = ServerConfig::from_variables(variables(&[
            ("KNOTREL_MODE", "source_managed".as_ref()),
            ("KNOTREL_SNAPSHOT_DIR", dir.join("snapshots").as_os_str()),
            ("KNOTREL_DATA_DIR", dir.as_os_str()),
        ]))
        .unwrap_err()
        .to_string();
        assert!(error.contains("KNOTREL_DATA_DIR"), "{error}");
        assert!(ServerConfig::default().data_dir().is_none());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The catalog format version of every catalog file of `dir`.
    fn catalog_versions(dir: &std::path::Path) -> Vec<u16> {
        let mut files: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "knrc"))
            .collect();
        files.sort();
        files
            .iter()
            .map(|path| {
                let bytes = std::fs::read(path).unwrap();
                u16::from_le_bytes([bytes[8], bytes[9]])
            })
            .collect()
    }

    #[test]
    fn a_data_directory_of_this_format_opens_unchanged_with_or_without_the_upgrade() {
        let dir = data_dir_for("format-upgrade");
        // A directory with a published catalog, as 1.4 leaves it.
        drop(
            ServerConfig::from_variables(variables(&[("KNOTREL_DATA_DIR", dir.as_os_str())]))
                .unwrap(),
        );
        let mut catalog = knotrel_storage::catalog::Catalog::new();
        catalog.expire_creations(0);
        {
            use knotrel_storage::catalog::CatalogStore;
            let store = knotrel_storage::catalog::LocalCatalogStore::open(
                &dir,
                knotrel_storage::catalog::LocalCatalogOptions::default(),
            )
            .unwrap();
            store.publish(&catalog).unwrap();
        }
        assert_eq!(catalog_versions(&dir), [1]);
        for value in [None, Some("false"), Some("true")] {
            let mut pairs = vec![("KNOTREL_DATA_DIR", dir.as_os_str())];
            if let Some(value) = value {
                pairs.push(("KNOTREL_STORAGE_FORMAT_UPGRADE", value.as_ref()));
            }
            let config = ServerConfig::from_variables(variables(&pairs)).unwrap();
            assert_eq!(config.storage_format_upgrade(), value == Some("true"));
            drop(config);
            assert_eq!(catalog_versions(&dir), [1], "{value:?}");
            assert!(!dir.join("format-upgrade.knru").exists());
        }
        assert!(!ServerConfig::default().storage_format_upgrade());
        assert!(
            ServerConfig::default()
                .with_storage_format_upgrade(true)
                .storage_format_upgrade()
        );

        // A marker this release cannot finish refuses the directory.
        std::fs::write(dir.join("format-upgrade.knru"), b"KNRLUPGR").unwrap();
        let error =
            ServerConfig::from_variables(variables(&[("KNOTREL_DATA_DIR", dir.as_os_str())]))
                .unwrap_err()
                .to_string();
        assert!(
            error.starts_with("KNOTREL_DATA_DIR: cannot open"),
            "{error}"
        );
        assert!(error.contains("format upgrade marker"), "{error}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_storage_format_upgrade_setting_is_validated() {
        let error = ServerConfig::from_variables(variables(&[(
            "KNOTREL_STORAGE_FORMAT_UPGRADE",
            "true".as_ref(),
        )]))
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("KNOTREL_STORAGE_FORMAT_UPGRADE requires KNOTREL_DATA_DIR"),
            "{error}"
        );
        for value in ["on", "TRUE", "1", ""] {
            let error = ServerConfig::from_variables(variables(&[(
                "KNOTREL_STORAGE_FORMAT_UPGRADE",
                value.as_ref(),
            )]))
            .unwrap_err()
            .to_string();
            assert!(
                error.contains("KNOTREL_STORAGE_FORMAT_UPGRADE must be true or false"),
                "{value}: {error}"
            );
        }
        let config = ServerConfig::from_variables(variables(&[(
            "KNOTREL_STORAGE_FORMAT_UPGRADE",
            "false".as_ref(),
        )]))
        .unwrap();
        assert!(!config.storage_format_upgrade());
    }

    /// The variables of a valid cluster node, without the data directory.
    /// Test TLS credentials of the etcd client (`knotrel-cluster` fixtures):
    /// `with_cluster` loads them.
    pub(crate) const TEST_ETCD_CA: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../knotrel-cluster/tests/fixtures/tls/ca.pem"
    );
    /// See [`TEST_ETCD_CA`].
    pub(crate) const TEST_ETCD_CERT: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../knotrel-cluster/tests/fixtures/tls/client.pem"
    );
    /// See [`TEST_ETCD_CA`].
    pub(crate) const TEST_ETCD_KEY: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../knotrel-cluster/tests/fixtures/tls/client-key.pem"
    );

    fn cluster_variables() -> Vec<(&'static str, &'static str)> {
        vec![
            ("KNOTREL_CLUSTER", "true"),
            ("KNOTREL_STORAGE_FORMAT_UPGRADE", "true"),
            ("KNOTREL_CLUSTER_NODE_ID", "n1"),
            ("KNOTREL_CLUSTER_ADVERTISE_URL", "https://n1.example:8080/"),
            ("KNOTREL_CLUSTER_INTERNAL_LISTEN", "10.0.0.1:7000"),
            (
                "KNOTREL_CLUSTER_ETCD_ENDPOINTS",
                "https://etcd-0.internal:2379, https://etcd-1.internal:2379",
            ),
            ("KNOTREL_CLUSTER_ETCD_CA_FILE", TEST_ETCD_CA),
            ("KNOTREL_CLUSTER_ETCD_CERT_FILE", TEST_ETCD_CERT),
            ("KNOTREL_CLUSTER_ETCD_KEY_FILE", TEST_ETCD_KEY),
        ]
    }

    /// Loads `pairs` with a fresh data directory named `name`.
    fn load_cluster(
        name: &str,
        pairs: &[(&str, &str)],
    ) -> (Result<ServerConfig, ConfigError>, std::path::PathBuf) {
        let dir = data_dir_for(name);
        let mut all: Vec<(&str, &std::ffi::OsStr)> = pairs
            .iter()
            .map(|(key, value)| (*key, value.as_ref()))
            .collect();
        all.push(("KNOTREL_DATA_DIR", dir.as_os_str()));
        (ServerConfig::from_variables(variables(&all)), dir)
    }

    /// ADR 0054: the directory nodes share may be away when one starts.
    #[test]
    fn a_cluster_node_starts_without_its_backup_directory() {
        let file = data_dir_for("backup-away-file");
        std::fs::write(&file, b"x").unwrap();
        let away = file.join("backups");
        let mut pairs = cluster_variables();
        pairs.push(("KNOTREL_BACKUP_DIR", away.to_str().unwrap()));
        let (config, dir) = load_cluster("backup-away", &pairs);
        let config = config.unwrap();
        assert_eq!(config.backup_dir(), Some(away.as_path()));
        drop(config);
        std::fs::remove_dir_all(&dir).unwrap();
        // A wrong setting is still refused: this one is inside the data
        // directory and cannot be created either.
        let dir = data_dir_for("backup-away-inside");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("file"), b"x").unwrap();
        let error = ServerConfig::default()
            .with_data_dir(&dir)
            .unwrap()
            .backup_dir_resolved(
                std::fs::canonicalize(&dir).unwrap().join("file/sub"),
                Duration::from_secs(5),
                true,
            )
            .unwrap_err()
            .to_string();
        assert!(error.contains("overlaps"), "{error}");
        std::fs::remove_dir_all(&dir).unwrap();
        std::fs::remove_file(&file).unwrap();
    }

    #[test]
    fn cluster_mode_is_off_by_default_and_reads_every_setting_when_on() {
        assert!(ServerConfig::default().cluster().is_none());
        assert!(
            ServerConfig::from_variables([])
                .unwrap()
                .cluster()
                .is_none()
        );
        assert!(
            ServerConfig::from_variables(variables(&[("KNOTREL_CLUSTER", "false".as_ref())]))
                .unwrap()
                .cluster()
                .is_none()
        );

        let (config, dir) = load_cluster("cluster-on", &cluster_variables());
        let config = config.unwrap();
        let cluster = config.cluster().unwrap();
        assert_eq!(cluster.node_id(), "n1");
        assert_eq!(cluster.advertise_url(), "https://n1.example:8080");
        assert_eq!(
            cluster.internal_listen(),
            "10.0.0.1:7000".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(cluster.cutover_timeout(), Duration::from_secs(5));
        let etcd = cluster.etcd().unwrap();
        assert_eq!(
            etcd.endpoints,
            [
                "https://etcd-0.internal:2379",
                "https://etcd-1.internal:2379"
            ]
        );
        assert_eq!(etcd.ca_file, std::path::Path::new(TEST_ETCD_CA));
        assert_eq!(etcd.cert_file, std::path::Path::new(TEST_ETCD_CERT));
        assert_eq!(etcd.key_file, std::path::Path::new(TEST_ETCD_KEY));
        assert!(cluster.control_plane_link().is_some());
        assert_eq!(cluster.internal_advertise_url(), None);
        assert_eq!(cluster.tenant_max_graphs(), None);
        assert_eq!(cluster.anti_affinity(), AntiAffinity::None);
        drop(config);
        std::fs::remove_dir_all(&dir).unwrap();

        let mut pairs = cluster_variables();
        pairs.push(("KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS", "250"));
        pairs.push(("KNOTREL_CLUSTER_TENANT_MAX_GRAPHS", "500"));
        pairs.push(("KNOTREL_CLUSTER_ANTI_AFFINITY", "tenant"));
        pairs.push(("KNOTREL_CLUSTER_REPLICA_LAG_TIMEOUT_MS", "2000"));
        pairs.push(("KNOTREL_CLUSTER_REPLICA_MAX_LAG_RECORDS", "7"));
        pairs.push(("KNOTREL_CLUSTER_REPLICA_MAX_LAG_BYTES", "8"));
        pairs.push(("KNOTREL_CLUSTER_REPLICA_MAX_LAG_MS", "9"));
        pairs.push(("KNOTREL_CLUSTER_REPLICA_MAX_RETAINED_BYTES", "1048576"));
        pairs.push(("KNOTREL_CLUSTER_ZONE", "Rack_1.a-b"));
        pairs.push(("KNOTREL_CLUSTER_REPLICA_ZONES", "required"));
        pairs.push(("KNOTREL_CLUSTER_MAX_REPLICAS", "0"));
        pairs.push((
            "KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL",
            "http://10.0.0.9:7000/",
        ));
        let (config, dir) = load_cluster("cluster-cutover", &pairs);
        let mut refused = cluster_variables();
        refused.push((
            "KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL",
            "https://10.0.0.9:7443",
        ));
        let (https, https_dir) = load_cluster("cluster-internal-https", &refused);
        let message = https.unwrap_err().to_string();
        assert!(
            message.contains("KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL")
                && message.contains("http://")
                && message.contains("KNOTREL_CLUSTER_INTERNAL_TLS=off"),
            "{message}"
        );
        let _ = std::fs::remove_dir_all(&https_dir);
        assert_eq!(
            config
                .as_ref()
                .unwrap()
                .cluster()
                .unwrap()
                .internal_advertise_url(),
            Some("http://10.0.0.9:7000")
        );
        let cluster = config.unwrap().cluster().unwrap().clone();
        assert_eq!(cluster.cutover_timeout(), Duration::from_millis(250));
        assert_eq!(cluster.tenant_max_graphs(), Some(500));
        assert_eq!(cluster.anti_affinity(), AntiAffinity::Tenant);
        assert_eq!(cluster.anti_affinity().as_str(), "tenant");
        assert_eq!(AntiAffinity::None.as_str(), "none");
        let limits = ReplicationLimits {
            lag_timeout: Duration::from_secs(2),
            max_lag_records: 7,
            max_lag_bytes: 8,
            max_lag: Duration::from_millis(9),
            max_retained_bytes: 1 << 20,
        };
        assert_eq!(cluster.replication_limits(), limits);
        assert_eq!(cluster.zone(), Some("Rack_1.a-b"));
        assert_eq!(cluster.replica_zones(), ReplicaZones::Required);
        assert_eq!(cluster.max_replicas(), Some(0));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_zone_is_a_short_label() {
        let settings = |zone: &str| {
            let address = "10.0.0.1:7000".parse().unwrap();
            let settings = ClusterSettings::new("n1", "https://n1.example", address).unwrap();
            settings.with_zone(zone)
        };
        let longest = "z".repeat(63);
        assert_eq!(settings(&longest).unwrap().zone(), Some(&*longest));
        for zone in ["", "a b", "è", "a/b", &"z".repeat(64)] {
            let message = settings(zone).unwrap_err().to_string();
            assert!(message.contains("KNOTREL_CLUSTER_ZONE"), "{message}");
        }
    }

    #[test]
    fn replica_limits_out_of_range_are_refused() {
        for (name, value, range) in [
            ("LAG_TIMEOUT_MS", "1999", "at least 2000"),
            ("LAG_TIMEOUT_MS", "60001", "at most 60000"),
            ("MAX_LAG_RECORDS", "0", "at least 1"),
            ("MAX_LAG_BYTES", "0", "at least 1"),
            ("MAX_LAG_MS", "0", "at least 1"),
            ("MAX_LAG_MS", "3600001", "at most 3600000"),
            ("MAX_RETAINED_BYTES", "1048575", "at least 1048576"),
            ("ZONES", "other", "preferred or required"),
        ] {
            let name = format!("KNOTREL_CLUSTER_REPLICA_{name}");
            let mut pairs = cluster_variables();
            pairs.push((&name, value));
            let (config, dir) = load_cluster("cluster-replica-limits", &pairs);
            let message = config.unwrap_err().to_string();
            let _ = std::fs::remove_dir_all(&dir);
            assert!(
                message.contains(&name) && message.contains(range),
                "{message}"
            );
        }
    }

    #[test]
    fn etcd_authentication_is_off_by_default_and_needs_a_readable_password_file() {
        let (config, dir) = load_cluster("etcd-auth-default", &cluster_variables());
        let cluster = config.unwrap().cluster().unwrap().clone();
        assert_eq!(cluster.etcd_auth(), EtcdAuthMode::None);
        assert_eq!(cluster.etcd_password_file(), None);
        assert_eq!(
            cluster.control_plane_link().unwrap().etcd_auth,
            EtcdAuthMode::None
        );
        std::fs::remove_dir_all(&dir).unwrap();

        let password = data_dir_for("etcd-auth-password-file").with_extension("pw");
        std::fs::write(&password, "secret\n").unwrap();
        let empty = data_dir_for("etcd-auth-empty-file").with_extension("pw");
        std::fs::write(&empty, "\n").unwrap();
        let path = password.to_str().unwrap();
        for mode in ["password", "transition"] {
            let mut pairs = cluster_variables();
            pairs.push(("KNOTREL_CLUSTER_ETCD_AUTH", mode));
            pairs.push(("KNOTREL_CLUSTER_ETCD_PASSWORD_FILE", path));
            let (config, dir) = load_cluster(&format!("etcd-auth-{mode}"), &pairs);
            let cluster = config.unwrap().cluster().unwrap().clone();
            assert_eq!(cluster.etcd_auth().as_str(), mode);
            assert_eq!(EtcdAuthMode::parse(mode), Some(cluster.etcd_auth()));
            assert_eq!(cluster.etcd_password_file(), Some(password.as_path()));
            assert_eq!(
                cluster.control_plane_link().unwrap().etcd_auth,
                cluster.etcd_auth()
            );
            std::fs::remove_dir_all(&dir).unwrap();
        }

        let refusals: [(&[(&str, &str)], &str); 6] = [
            (
                &[("KNOTREL_CLUSTER_ETCD_AUTH", "token")],
                "KNOTREL_CLUSTER_ETCD_AUTH must be none, password or transition",
            ),
            (
                &[("KNOTREL_CLUSTER_ETCD_AUTH", "password")],
                "KNOTREL_CLUSTER_ETCD_AUTH=password needs KNOTREL_CLUSTER_ETCD_PASSWORD_FILE",
            ),
            (
                &[("KNOTREL_CLUSTER_ETCD_PASSWORD_FILE", path)],
                "KNOTREL_CLUSTER_ETCD_PASSWORD_FILE requires KNOTREL_CLUSTER_ETCD_AUTH",
            ),
            (
                &[
                    ("KNOTREL_CLUSTER_ETCD_AUTH", "transition"),
                    ("KNOTREL_CLUSTER_ETCD_PASSWORD_FILE", ""),
                ],
                "KNOTREL_CLUSTER_ETCD_PASSWORD_FILE must be a nonempty file path",
            ),
            (
                &[
                    ("KNOTREL_CLUSTER_ETCD_AUTH", "password"),
                    (
                        "KNOTREL_CLUSTER_ETCD_PASSWORD_FILE",
                        "/nonexistent/knotrel-pw",
                    ),
                ],
                "KNOTREL_CLUSTER_ETCD_PASSWORD_FILE: /nonexistent/knotrel-pw cannot be used",
            ),
            (
                &[
                    ("KNOTREL_CLUSTER_ETCD_AUTH", "password"),
                    (
                        "KNOTREL_CLUSTER_ETCD_PASSWORD_FILE",
                        empty.to_str().unwrap(),
                    ),
                ],
                "the file is empty",
            ),
        ];
        for (extra, expected) in refusals {
            let mut pairs = cluster_variables();
            pairs.extend_from_slice(extra);
            let (config, dir) = load_cluster("etcd-auth-refused", &pairs);
            let message = config.unwrap_err().to_string();
            assert!(message.contains(expected), "{message}");
            let _ = std::fs::remove_dir_all(&dir);
        }
        assert_eq!(EtcdAuthMode::parse("Password"), None);
        assert_eq!(EtcdAuthMode::default().as_str(), "none");
        for path in [password, empty] {
            std::fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn layout_two_settings_are_read_from_the_environment_and_checked() {
        let (config, dir) = load_cluster("layout2-default", &cluster_variables());
        let cluster = config.unwrap().cluster().unwrap().clone();
        assert_eq!(
            cluster.etcd_max_txn_ops(),
            knotrel_cluster::DEFAULT_MAX_TXN_OPS
        );
        assert_eq!(cluster.signing_key_file(), None);
        assert!(cluster.control_plane_link().unwrap().layout.is_some());
        std::fs::remove_dir_all(&dir).unwrap();

        let pkcs8 = knotrel_cluster::NodeSigningKey::generate_pkcs8().unwrap();
        let key = data_dir_for("layout2-key").with_extension("der");
        std::fs::write(&key, &pkcs8).unwrap();
        let garbage = data_dir_for("layout2-garbage").with_extension("der");
        std::fs::write(&garbage, "not a key").unwrap();
        let mut pairs = cluster_variables();
        pairs.push(("KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS", "1024"));
        pairs.push(("KNOTREL_CLUSTER_SIGNING_KEY_FILE", key.to_str().unwrap()));
        let (config, dir) = load_cluster("layout2-set", &pairs);
        let cluster = config.unwrap().cluster().unwrap().clone();
        assert_eq!(cluster.etcd_max_txn_ops(), 1024);
        assert_eq!(cluster.signing_key_file(), Some(key.as_path()));
        let layout = cluster
            .control_plane_link()
            .unwrap()
            .layout
            .clone()
            .unwrap();
        // Nothing is selected before the first request.
        assert_eq!(layout.state().version(), 0);
        assert_eq!(layout.state().margin(), None);
        assert!(format!("{layout:?}").contains("max_txn_ops: 1024"));
        std::fs::remove_dir_all(&dir).unwrap();

        let refusals: [(&str, &str, &str); 4] = [
            (
                "KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS",
                "4",
                "KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS",
            ),
            (
                "KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS",
                "many",
                "KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS",
            ),
            (
                "KNOTREL_CLUSTER_SIGNING_KEY_FILE",
                "/nonexistent/knotrel-key",
                "KNOTREL_CLUSTER_SIGNING_KEY_FILE",
            ),
            (
                "KNOTREL_CLUSTER_SIGNING_KEY_FILE",
                garbage.to_str().unwrap(),
                "KNOTREL_CLUSTER_SIGNING_KEY_FILE",
            ),
        ];
        for (name, value, expected) in refusals {
            let mut pairs = cluster_variables();
            pairs.push((name, value));
            let (config, dir) = load_cluster("layout2-refused", &pairs);
            let message = config.unwrap_err().to_string();
            assert!(message.contains(expected), "{name}={value}: {message}");
            let _ = std::fs::remove_dir_all(&dir);
        }
        // The builders check their values too.
        let settings = ClusterSettings::new(
            "n1",
            "https://n1.example:8080",
            "127.0.0.1:7000".parse().unwrap(),
        )
        .unwrap();
        assert!(settings.clone().with_etcd_max_txn_ops(7).is_err());
        assert!(settings.clone().with_signing_key_file("").is_err());
        let settings = settings.with_etcd_max_txn_ops(256).unwrap();
        assert_eq!(settings.etcd_max_txn_ops(), 256);
        for path in [key, garbage] {
            std::fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn internal_mutual_tls_is_read_from_the_environment_and_checked() {
        const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/internal-tls");
        let file = |name: &str| format!("{FIXTURES}/{name}.pem");
        let (ca, cert, key) = (file("ca"), file("n1"), file("n1-key"));
        let password = data_dir_for("internal-tls-password").with_extension("pw");
        std::fs::write(&password, "secret\n").unwrap();
        let password = password.to_str().unwrap().to_owned();
        let mutual = |extra: &[(&'static str, &str)]| -> Vec<(&'static str, String)> {
            let mut pairs: Vec<(&'static str, String)> = cluster_variables()
                .into_iter()
                .map(|(key, value)| (key, value.to_owned()))
                .collect();
            for (key, value) in [
                ("KNOTREL_CLUSTER_ETCD_AUTH", "password"),
                ("KNOTREL_CLUSTER_ETCD_PASSWORD_FILE", password.as_str()),
                ("KNOTREL_CLUSTER_INTERNAL_TLS", "mutual"),
                ("KNOTREL_CLUSTER_INTERNAL_CA_FILE", ca.as_str()),
                ("KNOTREL_CLUSTER_INTERNAL_CERT_FILE", cert.as_str()),
                ("KNOTREL_CLUSTER_INTERNAL_KEY_FILE", key.as_str()),
                (
                    "KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL",
                    "https://n1.knotrel.test:7000",
                ),
            ] {
                pairs.push((key, value.to_owned()));
            }
            for (key, value) in extra {
                pairs.retain(|(name, _)| name != key);
                if !value.is_empty() {
                    pairs.push((key, (*value).to_owned()));
                }
            }
            pairs
        };
        let load = |name: &str, pairs: &[(&'static str, String)]| {
            let pairs: Vec<(&str, &str)> = pairs
                .iter()
                .map(|(key, value)| (*key, value.as_str()))
                .collect();
            load_cluster(name, &pairs)
        };

        let (config, dir) = load("internal-tls-mutual", &mutual(&[]));
        let cluster = config.unwrap().cluster().unwrap().clone();
        assert_eq!(cluster.internal_tls(), InternalTlsMode::Mutual);
        assert_eq!(cluster.internal_tls().as_str(), "mutual");
        assert!(cluster.backup_discovery());
        std::fs::remove_dir_all(&dir).unwrap();

        // An empty value below removes the variable.
        let refusals: [(&[(&'static str, &str)], &str); 6] = [
            (
                &[("KNOTREL_CLUSTER_INTERNAL_TLS", "on")],
                "KNOTREL_CLUSTER_INTERNAL_TLS must be off or mutual",
            ),
            (
                &[("KNOTREL_CLUSTER_INTERNAL_CERT_FILE", "")],
                "KNOTREL_CLUSTER_INTERNAL_TLS=mutual needs KNOTREL_CLUSTER_INTERNAL_CERT_FILE",
            ),
            (
                &[
                    ("KNOTREL_CLUSTER_INTERNAL_TLS", "off"),
                    ("KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL", ""),
                ],
                "KNOTREL_CLUSTER_INTERNAL_CA_FILE requires KNOTREL_CLUSTER_INTERNAL_TLS=mutual",
            ),
            (
                &[
                    ("KNOTREL_CLUSTER_ETCD_AUTH", ""),
                    ("KNOTREL_CLUSTER_ETCD_PASSWORD_FILE", ""),
                ],
                "KNOTREL_CLUSTER_INTERNAL_TLS=mutual requires KNOTREL_CLUSTER_ETCD_AUTH=password",
            ),
            (
                &[(
                    "KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL",
                    "http://n1.knotrel.test:7000",
                )],
                "https://",
            ),
            (
                &[(
                    "KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL",
                    "https://n2.knotrel.test:7000",
                )],
                "not usable as this node's server certificate for n2.knotrel.test",
            ),
        ];
        for (extra, expected) in refusals {
            let (config, dir) = load("internal-tls-refused", &mutual(extra));
            let message = config.unwrap_err().to_string();
            assert!(message.contains(expected), "{expected}: {message}");
            let _ = std::fs::remove_dir_all(&dir);
        }
        assert_eq!(InternalTlsMode::parse("Mutual"), None);
        assert_eq!(InternalTlsMode::parse("off"), Some(InternalTlsMode::Off));
        assert_eq!(InternalTlsMode::default().as_str(), "off");
        std::fs::remove_file(password).unwrap();
    }

    #[test]
    fn cluster_settings_are_refused_without_cluster_mode() {
        for (key, value) in cluster_variables()
            .into_iter()
            .chain([
                ("KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS", "5000"),
                ("KNOTREL_CLUSTER_TENANT_MAX_GRAPHS", "10"),
                ("KNOTREL_CLUSTER_ANTI_AFFINITY", "tenant"),
                ("KNOTREL_CLUSTER_ETCD_AUTH", "password"),
                (
                    "KNOTREL_CLUSTER_ETCD_PASSWORD_FILE",
                    "/etc/knotrel/etcd-password",
                ),
            ])
            .filter(|(key, _)| key.starts_with("KNOTREL_CLUSTER_"))
        {
            for cluster in [None, Some("false")] {
                let mut pairs = vec![(key, value.as_ref())];
                if let Some(cluster) = cluster {
                    pairs.push(("KNOTREL_CLUSTER", cluster.as_ref()));
                }
                let error = ServerConfig::from_variables(variables(&pairs))
                    .unwrap_err()
                    .to_string();
                assert_eq!(error, format!("{key} requires KNOTREL_CLUSTER=true"));
            }
        }
        for value in ["on", "TRUE", "1", ""] {
            let error =
                ServerConfig::from_variables(variables(&[("KNOTREL_CLUSTER", value.as_ref())]))
                    .unwrap_err()
                    .to_string();
            assert_eq!(error, "KNOTREL_CLUSTER must be true or false", "{value:?}");
        }
    }

    #[test]
    fn cluster_mode_requires_its_prerequisites_and_every_setting() {
        // No data directory: refused before anything is opened.
        let pairs: Vec<(&str, &std::ffi::OsStr)> = cluster_variables()
            .into_iter()
            .filter(|(key, _)| *key != "KNOTREL_STORAGE_FORMAT_UPGRADE")
            .map(|(key, value)| (key, value.as_ref()))
            .collect();
        let error = ServerConfig::from_variables(variables(&pairs))
            .unwrap_err()
            .to_string();
        assert!(
            error.starts_with("KNOTREL_CLUSTER requires KNOTREL_DATA_DIR"),
            "{error}"
        );
        // Without the storage format opt-in.
        let pairs: Vec<_> = cluster_variables()
            .into_iter()
            .filter(|(key, _)| *key != "KNOTREL_STORAGE_FORMAT_UPGRADE")
            .collect();
        let (error, dir) = load_cluster("cluster-no-upgrade", &pairs);
        let error = error.unwrap_err().to_string();
        assert!(
            error.starts_with("KNOTREL_CLUSTER requires KNOTREL_STORAGE_FORMAT_UPGRADE=true"),
            "{error}"
        );
        assert!(!dir.exists(), "refused before the data directory is opened");
        // Each required setting.
        for missing in cluster_variables()
            .into_iter()
            .map(|(key, _)| key)
            .filter(|key| key.starts_with("KNOTREL_CLUSTER_"))
        {
            let pairs: Vec<_> = cluster_variables()
                .into_iter()
                .filter(|(key, _)| *key != missing)
                .collect();
            let (error, dir) = load_cluster("cluster-missing", &pairs);
            assert_eq!(
                error.unwrap_err().to_string(),
                format!("KNOTREL_CLUSTER=true needs {missing}")
            );
            assert!(!dir.exists());
        }
    }

    #[test]
    fn cluster_values_are_validated() {
        let refused = [
            (
                "KNOTREL_CLUSTER_NODE_ID",
                "n/1",
                "KNOTREL_CLUSTER_NODE_ID must be 1 to 64",
            ),
            (
                "KNOTREL_CLUSTER_NODE_ID",
                "",
                "KNOTREL_CLUSTER_NODE_ID must be 1 to 64",
            ),
            (
                "KNOTREL_CLUSTER_ADVERTISE_URL",
                "n1.example:8080",
                "KNOTREL_CLUSTER_ADVERTISE_URL must be",
            ),
            (
                "KNOTREL_CLUSTER_ADVERTISE_URL",
                "https://n1.example/v1",
                "KNOTREL_CLUSTER_ADVERTISE_URL must be",
            ),
            (
                "KNOTREL_CLUSTER_INTERNAL_LISTEN",
                "localhost:7000",
                "KNOTREL_CLUSTER_INTERNAL_LISTEN must be an IP socket address",
            ),
            (
                "KNOTREL_CLUSTER_INTERNAL_LISTEN",
                "127.0.0.1:8080",
                "KNOTREL_CLUSTER_INTERNAL_LISTEN must differ from KNOTREL_ADDR",
            ),
            (
                "KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL",
                "10.0.0.1:7000",
                "KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL must be",
            ),
            (
                "KNOTREL_CLUSTER_ETCD_ENDPOINTS",
                "http://etcd:2379",
                "KNOTREL_CLUSTER_ETCD_ENDPOINTS must list origins",
            ),
            (
                "KNOTREL_CLUSTER_ETCD_ENDPOINTS",
                "https://etcd:2379,",
                "KNOTREL_CLUSTER_ETCD_ENDPOINTS must list origins",
            ),
            (
                "KNOTREL_CLUSTER_ETCD_ENDPOINTS",
                "https://etcd:2379,https://etcd:2379/",
                "KNOTREL_CLUSTER_ETCD_ENDPOINTS lists https://etcd:2379 twice",
            ),
            (
                "KNOTREL_CLUSTER_ETCD_CA_FILE",
                "",
                "KNOTREL_CLUSTER_ETCD_CA_FILE must be a nonempty file path",
            ),
            (
                "KNOTREL_CLUSTER_ETCD_CERT_FILE",
                "",
                "KNOTREL_CLUSTER_ETCD_CERT_FILE must be a nonempty file path",
            ),
            (
                "KNOTREL_CLUSTER_ETCD_KEY_FILE",
                "",
                "KNOTREL_CLUSTER_ETCD_KEY_FILE must be a nonempty file path",
            ),
            (
                "KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS",
                "0",
                "KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS must be from 1 to 60000 milliseconds",
            ),
            (
                "KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS",
                "60001",
                "KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS must be from 1 to 60000 milliseconds",
            ),
            (
                "KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS",
                "99999999999999999999999",
                "KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS",
            ),
            (
                "KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS",
                "5s",
                "KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS",
            ),
            (
                "KNOTREL_CLUSTER_TENANT_MAX_GRAPHS",
                "0",
                "KNOTREL_CLUSTER_TENANT_MAX_GRAPHS must be at least 1",
            ),
            (
                "KNOTREL_CLUSTER_TENANT_MAX_GRAPHS",
                "ten",
                "KNOTREL_CLUSTER_TENANT_MAX_GRAPHS",
            ),
            (
                "KNOTREL_CLUSTER_ANTI_AFFINITY",
                "spread",
                "KNOTREL_CLUSTER_ANTI_AFFINITY must be none or tenant",
            ),
        ];
        for (key, value, expected) in refused {
            let pairs: Vec<_> = cluster_variables()
                .into_iter()
                .filter(|(other, _)| *other != key)
                .chain([(key, value)])
                .collect();
            let (error, dir) = load_cluster("cluster-invalid", &pairs);
            let error = error.unwrap_err().to_string();
            assert!(error.starts_with(expected), "{key}={value:?}: {error}");
            assert!(!dir.exists(), "{key}={value:?}");
        }
    }

    #[test]
    fn advertised_and_etcd_origins_are_parsed_strictly() {
        let origin = |value: &str| parse_origin(Setting::ClusterAdvertiseUrl, value, false);
        for (value, expected) in [
            ("http://n1:8080", "http://n1:8080"),
            ("https://n1.example", "https://n1.example"),
            ("https://n1.example/", "https://n1.example"),
            ("https://10.0.0.1:443", "https://10.0.0.1:443"),
            ("https://[::1]:8080/", "https://[::1]:8080"),
            ("https://[fe80::1]", "https://[fe80::1]"),
        ] {
            assert_eq!(origin(value).unwrap(), expected, "{value}");
        }
        for value in [
            "",
            "https://",
            "https:///",
            "ftp://n1",
            "HTTPS://n1",
            "https://user@n1",
            "https://n1//",
            "https://n1/path",
            "https://n1?x",
            "https://n1#x",
            "https://n1:",
            "https://n1:0",
            "https://n1:65536",
            "https://n1:80:80",
            "https://n 1",
            "https://ñ1",
            "https://[::1",
            "https://[not-v6]",
            "https://[::1]x",
            "https://:8080",
        ] {
            assert!(origin(value).is_err(), "{value:?}");
        }
        let long = format!("https://{}", "a".repeat(MAX_URL_BYTES));
        assert!(origin(&long).is_err());
        assert!(parse_origin(Setting::ClusterEtcdEndpoints, "http://etcd:2379", true).is_err());
        assert_eq!(
            parse_origin(Setting::ClusterEtcdEndpoints, "https://etcd:2379", true).unwrap(),
            "https://etcd:2379"
        );
    }

    #[test]
    fn embedded_callers_build_cluster_settings() {
        let listen: SocketAddr = "10.0.0.1:7000".parse().unwrap();
        let settings = ClusterSettings::new("n-1.a_b", "http://n1:8080", listen).unwrap();
        assert_eq!(
            settings.cutover_timeout(),
            ClusterSettings::DEFAULT_CUTOVER_TIMEOUT
        );
        assert!(settings.etcd().is_none());
        assert!(
            settings
                .clone()
                .with_cutover_timeout(Duration::from_micros(999))
                .is_err()
        );
        assert!(
            settings
                .clone()
                .with_cutover_timeout(ClusterSettings::MAX_CUTOVER_TIMEOUT)
                .is_ok()
        );
        let too_many = (0..=ClusterSettings::MAX_ETCD_ENDPOINTS)
            .map(|index| format!("https://etcd-{index}:2379"))
            .collect();
        let error = settings
            .clone()
            .with_etcd(too_many, "ca", "cert", "key")
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "KNOTREL_CLUSTER_ETCD_ENDPOINTS must list 1 to 16 endpoints"
        );
        assert!(
            settings
                .clone()
                .with_etcd(Vec::new(), "ca", "cert", "key")
                .is_err()
        );

        // `with_cluster` checks the same prerequisites as the environment.
        let error = ServerConfig::default()
            .with_cluster(settings.clone())
            .unwrap_err()
            .to_string();
        assert!(
            error.starts_with("KNOTREL_CLUSTER requires KNOTREL_DATA_DIR"),
            "{error}"
        );
        let dir = data_dir_for("cluster-embedded");
        let config = ServerConfig::default().with_data_dir(&dir).unwrap();
        let error = config
            .clone()
            .with_cluster(settings.clone())
            .unwrap_err()
            .to_string();
        assert!(
            error.starts_with("KNOTREL_CLUSTER requires KNOTREL_STORAGE_FORMAT_UPGRADE=true"),
            "{error}"
        );
        let config = config.with_storage_format_upgrade(true);
        let error = config
            .clone()
            .with_cluster(settings.clone())
            .unwrap_err()
            .to_string();
        assert!(
            error.starts_with("KNOTREL_CLUSTER requires an etcd control plane"),
            "{error}"
        );
        let unreadable = settings
            .clone()
            .with_etcd(vec!["https://etcd:2379".into()], "ca", "cert", "key")
            .unwrap();
        let error = config
            .clone()
            .with_cluster(unreadable)
            .unwrap_err()
            .to_string();
        assert!(
            error.starts_with(
                "KNOTREL_CLUSTER_ETCD_ENDPOINTS: the etcd TLS credentials cannot be loaded"
            ),
            "{error}"
        );
        let with_etcd = settings
            .with_etcd(
                vec!["https://etcd:2379".into()],
                TEST_ETCD_CA,
                TEST_ETCD_CERT,
                TEST_ETCD_KEY,
            )
            .unwrap();
        let same_address = ClusterSettings::new("n1", "http://n1:8080", config.address())
            .unwrap()
            .with_etcd(vec!["https://etcd:2379".into()], "ca", "cert", "key")
            .unwrap();
        assert!(config.clone().with_cluster(same_address).is_err());
        let config = config.with_cluster(with_etcd).unwrap();
        assert_eq!(config.cluster().unwrap().node_id(), "n-1.a_b");
        drop(config);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_backup_directory_is_read_from_the_environment() {
        let dir = data_dir_for("backup-env");
        let backups = dir.with_extension("backups");
        let config = ServerConfig::from_variables(variables(&[
            ("KNOTREL_DATA_DIR", dir.as_os_str()),
            ("KNOTREL_BACKUP_DIR", backups.as_os_str()),
        ]))
        .unwrap();
        let resolved = std::fs::canonicalize(&backups).unwrap();
        assert_eq!(config.backup_dir(), Some(resolved.as_path()));
        drop(config);
        // A path under a regular file cannot be created.
        let file = backups.join("file");
        std::fs::write(&file, b"x").unwrap();
        let error = ServerConfig::from_variables(variables(&[
            ("KNOTREL_DATA_DIR", dir.as_os_str()),
            ("KNOTREL_BACKUP_DIR", file.join("sub").as_os_str()),
        ]))
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("KNOTREL_BACKUP_DIR: cannot create"),
            "{error}"
        );
        std::fs::remove_dir_all(&dir).unwrap();
        std::fs::remove_dir_all(&backups).unwrap();
    }

    #[test]
    fn a_source_managed_server_keeps_default_snapshots_in_the_data_directory() {
        let dir = data_dir_for("managed");
        let config = ServerConfig::default()
            .with_mode(ServerMode::SourceManaged)
            .with_data_dir(&dir)
            .unwrap();
        assert!(dir.join("graphs/default/snapshots").is_dir());
        let error = config
            .with_snapshot_dir(dir.join("other"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("KNOTREL_DATA_DIR"), "{error}");
        std::fs::remove_dir_all(&dir).unwrap();

        // The default graph's snapshot directory cannot be opened.
        std::fs::create_dir_all(dir.join("graphs/default")).unwrap();
        std::fs::write(dir.join("graphs/default/snapshots"), b"").unwrap();
        let error = ServerConfig::default()
            .with_mode(ServerMode::SourceManaged)
            .with_data_dir(&dir)
            .unwrap_err()
            .to_string();
        assert!(error.contains("KNOTREL_DATA_DIR"), "{error}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
