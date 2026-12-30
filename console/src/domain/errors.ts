/**
 * Operator-facing explanations for server error codes and request failures.
 *
 * The `Record<ErrorCode, string>` type makes the compiler reject a missing code
 * whenever the OpenAPI enumeration (and therefore the generated type) changes.
 */
import type { Failure } from '../api/endpoints';
import type { OwnerHint, ServerError } from '../api/decode';
import { isKnownErrorCode } from '../api/decode';
import type { ErrorCode } from '../api/wire';

const EXPLANATIONS: Record<ErrorCode, string> = {
  adoption_not_assigned:
    'The operator has not assigned this adoption to the node yet (control-plane layout 2): assign it with the operator tool, then retry. Nothing was changed.',
  adoption_refused:
    "The adoption of the lost owner's graph was refused; the message says why. Nothing was changed.",
  authority_mismatch:
    'This graph keeps its own durable log (knotrel/wal) and takes no feeder: send writes to the graph directly.',
  backup_corrupt:
    'The backup is damaged (a file is missing, truncated or altered). Nothing was restored; use another backup.',
  backup_exists: 'A backup with this ID already exists; choose another ID.',
  backup_in_progress: 'Another backup of this graph is running; retry after it completes.',
  backup_incomplete:
    'The backup never completed (it has no manifest). Nothing was restored; use another backup.',
  backup_not_found: 'No such backup is visible to this identity.',
  backup_unsupported: 'This graph or backup cannot be backed up or restored by this server.',
  backup_unsupported_version:
    'The backup holds a file format this server version cannot read; restore it with a newer server.',
  backups_disabled:
    'The server has no backup directory (KNOTREL_BACKUP_DIR); backups are disabled.',
  barrier_not_reached: 'The feeder barrier was ahead of the applied stream.',
  barrier_position_mismatch: 'The feeder barrier source position did not match.',
  busy: 'The server admission queue was full. The request was not admitted; retry later.',
  cluster_discovery_disabled:
    "Listing backups across the cluster needs internal mutual TLS between nodes, which is not active. List each node's backups on that node instead.",
  cluster_node_not_found: 'No such cluster node is registered. Nothing was changed.',
  cluster_unavailable:
    'This node cannot read the cluster catalog right now. Nothing was changed; retry later, on this or another node.',
  commit_unconfirmed:
    'The cluster node lost ownership of the graph while committing: the change may or may not be applied. For a durable graph, retry with the same idempotency key.',
  conflicting_duplicate: 'A redelivered feeder event conflicted with history.',
  copy_corrupt:
    'The quarantined copy is damaged, so no graph was made from it. Nothing was created or changed.',
  desynchronized: 'The graph is desynchronized from its source; a full rebuild is required.',
  direct_mutation_disabled:
    'The server is source-managed: topology changes must go through the authoritative source and its feeder.',
  durability_failed:
    'The server could not make the write durable, so it was not acknowledged and the graph has failed; check the data disk and restart the server.',
  edge_limit_exceeded: 'The configured edge ceiling would be exceeded. Nothing was changed.',
  event_failed: 'A feeder event failed.',
  fenced_feeder_session: 'A newer feeder session holds the lease.',
  forbidden:
    'Your gateway identity is not allowed to do this: it lacks the role this request needs (graph resources also need a tenant). Nothing was changed; ask the gateway administrator for the role.',
  generation_exhausted: 'The generation counter is exhausted; restart the server.',
  graph_already_initialized: 'The graph already has a published baseline.',
  graph_desynchronized: 'The graph is desynchronized; only a replacement import can recover it.',
  graph_id_taken:
    "A graph already holds the backup's identifier; restore under a new identifier or delete that graph first.",
  graph_load_failed:
    'The graph could not be loaded from disk. It stays unloaded and the next request tries again; check the data directory and the server log.',
  graph_moving: 'The graph is moving to another cluster node. Nothing was changed; retry shortly.',
  graph_not_found: 'No such graph is visible to this identity.',
  graph_not_owned:
    'Another cluster node owns this graph. Nothing was changed here; send the request to the owner named in the answer.',
  graph_owner_unavailable:
    'No cluster node can answer for this graph right now. Nothing was changed by this node; retry later.',
  graph_quota_exceeded: "The tenant's graph quota is reached; delete a graph first.",
  graph_replicated:
    'A graph with replicas takes no import and no replace. Nothing was changed; turn its replication off first.',
  graph_too_large:
    'The graph alone would exceed a memory budget (KNOTREL_MEMORY_BUDGET and its tenant and graph budgets). Nothing was changed; raise the budget or use a smaller graph.',
  graph_unavailable: 'The graph has failed and refuses all work; delete and recreate it.',
  graph_uninitialized: 'No baseline has been imported yet.',
  idempotency_key_reused: 'This idempotency key was already used for a different request.',
  idempotency_window_full:
    'The tenant already holds the maximum number of remembered idempotency keys; retry later or without a new key.',
  import_in_progress: 'An import is in progress; retry after it completes.',
  import_stalled: 'The import body stopped arriving; nothing was changed. Send it again.',
  inspection_disabled:
    'The data browser needs the inspection routes: server 0.8 or later with KNOTREL_INSPECTION=true.',
  inspection_unsupported:
    'This engine keeps no per-node adjacency (ett, hdt, or cluster-forest without lifecycle): incident and edge listing need compact-bfs or lifecycle.',
  invalid_batch_size: 'The batch size is outside the accepted range.',
  invalid_cursor: 'The listing position is no longer valid; restart the listing.',
  invalid_edge: 'The edge is invalid.',
  invalid_graph_id: 'Only the graph ID "default" is supported.',
  invalid_instance_id: 'The instance ID header is missing or invalid.',
  invalid_lease_duration: 'The feeder lease duration is outside the accepted range.',
  invalid_node: 'The node is invalid.',
  invalid_request: 'The server rejected the request shape or a node ID.',
  lease_expired: 'The feeder lease expired.',
  loading: 'A baseline is loading.',
  memory_budget_exceeded:
    "The graph's or the tenant's memory budget has no room for this growth. Nothing was applied and reads still work; delete data or graphs, or raise the budget.",
  memory_busy: 'The server memory budget has no room right now. Nothing was applied; retry later.',
  mode_conflict: 'The endpoint is not available in the current server mode.',
  move_refused:
    'The move, or its withdrawal, was refused; the message says why. Nothing was changed.',
  node_limit_exceeded: 'The configured node ceiling would be exceeded. Nothing was changed.',
  nothing_to_back_up: 'The graph has no published snapshot yet; take a snapshot first.',
  out_of_order_sequence: 'A feeder delivery sequence arrived out of order.',
  payload_too_large: 'The request body exceeded the server limit.',
  persistence_unavailable: 'The server has no data directory, or cannot persist this graph kind.',
  precondition_failed: 'The replacement precondition (If-Match) did not match.',
  promotion_not_assigned:
    'The operator has not assigned this promotion to the node yet: assign it with the operator tool, then retry. Nothing was changed.',
  promotion_refused:
    'The replica cannot be made the owner of its graph; the message says why. Nothing was changed.',
  rate_limited:
    'The request rate limit of this identity (KNOTREL_RATE_LIMIT) was reached; nothing was done. Retry after the time the server indicated.',
  release_refused:
    'No graph can be made from this copy; the message says why. Nothing was created or changed.',
  replication_lagging:
    'The replicas of this graph are too far behind. Nothing was applied; retry later.',
  replication_no_placement:
    'The replicas of this graph have no place; the message says why. Nothing was changed.',
  replication_requires_mutual_tls:
    'Replication needs internal mutual TLS between the nodes. Nothing was changed.',
  replication_unavailable:
    'Too few nodes of this replicated graph are in sync. Nothing was applied; retry later.',
  replication_unsupported:
    'This server or its cluster cannot replicate a graph; the message says why. Nothing was changed.',
  request_timeout:
    'The server time limit expired. The effect is unknown: an admitted worker may still apply the change.',
  self_loop: 'Self-loops are not allowed: source and target must differ.',
  sequence_exhausted: 'The feeder delivery sequence is exhausted.',
  session_required: 'A feeder session is required.',
  shutting_down: 'The server is draining for shutdown and refused the request.',
  snapshot_failed: 'The snapshot failed; earlier snapshots are unchanged.',
  snapshot_in_progress: 'Another snapshot is being taken; retry later.',
  snapshots_disabled: 'Snapshots are disabled: the server has no snapshot directory.',
  source_epoch_mismatch: 'The source epoch changed; a rebuild is required.',
  source_mismatch: 'The source identity did not match.',
  source_predecessor_mismatch: 'The feeder predecessor position did not match.',
  stale_generation: 'The request referred to an older generation.',
  stale_instance_id: 'The request referred to a previous server instance.',
  superseded_barrier: 'A newer barrier superseded this one.',
  too_many_connections:
    'The server connection limit (KNOTREL_MAX_CONNECTIONS) was reached and the connection was closed before the request was read; retry later.',
  topology_lifecycle_disabled:
    'Node and edge lifecycle support is disabled on this server (KNOTREL_TOPOLOGY_LIFECYCLE).',
  unauthenticated:
    'The server requires a gateway-verified identity (KNOTREL_AUTH=gateway-identity) and this request carried none, or an invalid one. Open the console through the authenticating gateway, which must set the X-Knotrel-Auth-* headers on every request it forwards.',
  unavailable: 'The graph worker is unavailable; the server must be restarted.',
  uninitialized: 'The server is not initialized.',
  unknown_edge: 'The edge is not registered.',
  unknown_node: 'The node is not registered.',
  unverifiable_duplicate: 'A redelivered feeder event can no longer be verified.',
  wrong_node:
    'On control-plane layout 2 only another node can make this change; the message names it. Nothing was changed.',
};

/** Returns the explanation of a server error, including undocumented codes. */
export function explainServerError(error: ServerError): string {
  return isKnownErrorCode(error.code)
    ? EXPLANATIONS[error.code]
    : `Undocumented error code "${error.code}"; this console may be older than the server.`;
}

/** Authentication outcome of a failure: 401 `unauthenticated` or 403 `forbidden`. */
export type AuthProblem = 'unauthenticated' | 'forbidden';

/** Returns the authentication problem a failure reports, if any. */
export function authProblem(failure: Failure): AuthProblem | undefined {
  if (failure.kind !== 'server-error') return undefined;
  if (failure.status === 401 && failure.error.code === 'unauthenticated') return 'unauthenticated';
  if (failure.status === 403 && failure.error.code === 'forbidden') return 'forbidden';
  return undefined;
}

/** A displayable summary of a failure. */
export interface FailureSummary {
  /** Short heading. */
  title: string;
  /** Plain-text explanation. */
  detail: string;
  /** Server-provided message, if any; render as text only. */
  serverMessage?: string;
  /** Error code, if any. */
  code?: string;
  /** The graph's owner, from a 421 `graph_not_owned` answer in cluster mode. */
  owner?: OwnerHint;
}

/** Summarizes any request failure for display. */
export function summarizeFailure(failure: Failure): FailureSummary {
  switch (failure.kind) {
    case 'console-unreachable':
      return {
        title: 'Console host unreachable',
        detail:
          'The browser could not reach the web server hosting the console. Check that it is still running.',
      };
    case 'server-unreachable':
      return {
        title: 'Knotrel server unreachable',
        detail:
          failure.delivered === 'no'
            ? 'The gateway could not connect to the configured server. The request was not delivered.'
            : 'The connection to the server failed after the request may have been sent.',
      };
    case 'timeout':
      return {
        title: 'No response in time',
        detail:
          failure.where === 'client'
            ? 'The browser stopped waiting for a response.'
            : 'The gateway stopped waiting for the server.',
      };
    case 'server-error':
      return {
        title:
          authProblem(failure) === 'unauthenticated'
            ? 'Not authenticated (401)'
            : authProblem(failure) === 'forbidden'
              ? 'Not allowed (403)'
              : `Server error ${failure.status}`,
        detail: explainServerError(failure.error),
        serverMessage: failure.error.message,
        code: failure.error.code,
        ...(failure.error.owner === undefined ? {} : { owner: failure.error.owner }),
      };
    case 'gateway-rejected':
      return {
        title: 'Rejected by the console gateway',
        detail: 'The gateway refused to forward this request.',
        serverMessage: failure.message,
      };
    case 'http':
      return {
        title: `HTTP ${failure.status}`,
        detail:
          failure.status === 404
            ? 'The endpoint is not available through this console host.'
            : 'The response had no error body.',
      };
    case 'incompatible':
      return {
        title: 'Incompatible response',
        detail: `The response does not match the documented API contract (${failure.reason}).`,
      };
    case 'aborted':
      return { title: 'Cancelled', detail: 'The request was superseded by a newer one.' };
  }
}
