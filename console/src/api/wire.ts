/**
 * Wire types derived from the generated OpenAPI definitions.
 *
 * `generated/openapi.ts` is produced from `docs/openapi.yaml` and only describes
 * shapes; it validates nothing at runtime. The decoders in `decode.ts` perform the
 * runtime checks and convert integers to exact decimal strings.
 */
import type { components } from './generated/openapi';

type Schemas = components['schemas'];

/** A single request body accepted by `POST /v1/operations`. */
export type Operation = Schemas['Operation'];

/** The `op` discriminator values of {@link Operation}. */
export type OperationName = Operation['op'];

/** Machine-readable server error codes. */
export type ErrorCode = Schemas['ErrorCode'];

/** Source-managed synchronization status. */
export type SyncStatus = Schemas['FeederSyncStatus'];

/** Every `/ready` status label, in both modes. */
export type ReadinessLabel =
  Schemas['ReadinessReadyResponse']['status'] | Schemas['ReadinessNotReadyResponse']['status'];

/** Connectivity engine names. */
export type EngineName = Schemas['ServerInfo']['engine'];

/** All known error codes, kept in sync with the OpenAPI enumeration by a unit test. */
export const ERROR_CODES = [
  'adoption_not_assigned',
  'adoption_refused',
  'authority_mismatch',
  'backup_corrupt',
  'backup_exists',
  'backup_in_progress',
  'backup_incomplete',
  'backup_not_found',
  'backup_unsupported',
  'backup_unsupported_version',
  'backups_disabled',
  'barrier_not_reached',
  'barrier_position_mismatch',
  'busy',
  'cluster_discovery_disabled',
  'cluster_node_not_found',
  'cluster_unavailable',
  'commit_unconfirmed',
  'conflicting_duplicate',
  'copy_corrupt',
  'desynchronized',
  'direct_mutation_disabled',
  'durability_failed',
  'edge_limit_exceeded',
  'event_failed',
  'fenced_feeder_session',
  'forbidden',
  'generation_exhausted',
  'graph_already_initialized',
  'graph_desynchronized',
  'graph_id_taken',
  'graph_load_failed',
  'graph_moving',
  'graph_not_found',
  'graph_not_owned',
  'graph_owner_unavailable',
  'graph_quota_exceeded',
  'graph_replicated',
  'graph_too_large',
  'graph_unavailable',
  'graph_uninitialized',
  'idempotency_key_reused',
  'idempotency_window_full',
  'import_in_progress',
  'import_stalled',
  'inspection_disabled',
  'inspection_unsupported',
  'invalid_batch_size',
  'invalid_cursor',
  'invalid_edge',
  'invalid_graph_id',
  'invalid_instance_id',
  'invalid_lease_duration',
  'invalid_node',
  'invalid_request',
  'lease_expired',
  'loading',
  'memory_budget_exceeded',
  'memory_busy',
  'mode_conflict',
  'move_refused',
  'node_limit_exceeded',
  'nothing_to_back_up',
  'out_of_order_sequence',
  'payload_too_large',
  'persistence_unavailable',
  'precondition_failed',
  'promotion_not_assigned',
  'promotion_refused',
  'rate_limited',
  'release_refused',
  'replication_lagging',
  'replication_no_placement',
  'replication_requires_mutual_tls',
  'replication_unavailable',
  'replication_unsupported',
  'request_timeout',
  'self_loop',
  'sequence_exhausted',
  'session_required',
  'shutting_down',
  'snapshot_failed',
  'snapshot_in_progress',
  'snapshots_disabled',
  'source_epoch_mismatch',
  'source_mismatch',
  'source_predecessor_mismatch',
  'stale_generation',
  'stale_instance_id',
  'superseded_barrier',
  'too_many_connections',
  'topology_lifecycle_disabled',
  'unauthenticated',
  'unavailable',
  'uninitialized',
  'unknown_edge',
  'unknown_node',
  'unverifiable_duplicate',
  'wrong_node',
] as const satisfies readonly ErrorCode[];

/** Every synchronization status value. */
export const SYNC_STATUSES = [
  'uninitialized',
  'loading',
  'catching_up',
  'ready',
  'stale',
  'desynchronized',
] as const satisfies readonly SyncStatus[];

/** Every readiness label. */
export const READINESS_LABELS = [
  'ready',
  'starting',
  'draining',
  'unavailable',
  ...SYNC_STATUSES.filter((s) => s !== 'ready'),
] as const satisfies readonly ReadinessLabel[];

/** Every engine name. */
export const ENGINES = [
  'compact-bfs',
  'ett',
  'hdt',
  'cluster-forest',
] as const satisfies readonly EngineName[];

/** Lifecycle status of a graph resource (experimental, new in 1.3). */
export type GraphStatus = Schemas['GraphResource']['status'];

/** Every graph resource status. */
export const GRAPH_STATUSES = [
  'loading',
  'active',
  'failed',
  'deleting',
] as const satisfies readonly GraphStatus[];

/** Operating mode recorded on a graph resource. */
export type GraphMode = NonNullable<Schemas['GraphResource']['mode']>;

/** Every graph resource mode. */
export const GRAPH_MODES = [
  'standalone',
  'source_managed',
  'durable',
] as const satisfies readonly GraphMode[];

/** Authority recorded on a graph resource (experimental, new in 1.4). */
export type GraphAuthority = Schemas['GraphResource']['authority'];

/** Every graph resource authority. */
export const GRAPH_AUTHORITIES = [
  'direct',
  'external',
  'knotrel',
] as const satisfies readonly GraphAuthority[];

/** Persistence recorded on a graph resource (experimental, new in 1.4). */
export type GraphPersistence = Schemas['GraphResource']['persistence'];

/** Every graph resource persistence. */
export const GRAPH_PERSISTENCES = [
  'none',
  'snapshot',
  'wal',
] as const satisfies readonly GraphPersistence[];
