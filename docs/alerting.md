# Alerting (M6.4)

**Status:** Released in v0.4.0. Rules:
[`examples/observability/prometheus-alerts.yml`](../examples/observability/prometheus-alerts.yml).

These rules turn the opt-in metrics of the
[observability contract](observability-contract.md) into alerts for the
failures an operator must act on: worker failure, saturation, repeated
errors, feeder loss, desynchronization and source gaps, slow bootstrap and
readiness flapping. They need `KNOTREL_METRICS_ENABLED=true` and a Prometheus
that scrapes `GET /metrics` (unauthenticated: keep it inside the trust
boundary described in the [deployment runbook](deployment.md)).

Thresholds and durations are starting points, not service-level objectives.
Tune them to the source's replay speed, the request mix and the paging
policy. Every series is per process and resets on restart; a restart itself
is visible as a reset of the counters and as `starting`/`uninitialized`
readiness.

To find the request behind an alert, search the structured logs
(`LOG_FORMAT=json`) for the messages named below; each line carries the
`request_id` of the request that produced it
([contract section 17](observability-contract.md#17-m63-structured-logs-released-in-v040)).

## Rules

| Alert | Severity | Condition | Mode |
| --- | --- | --- | --- |
| `KnotrelServiceUnavailable` | critical | `knotrel_service_unavailable == 1` | both |
| `KnotrelQueueSaturated` | warning | one admission lane (except `import`) above 80% of its permits for 5 min, per `lane` | both |
| `KnotrelRequestsRejectedBusy` | warning | any `busy` rejection rate on a lane for 5 min, per `lane` and scrape target | both |
| `KnotrelHighServerErrorRatio` | warning | over 5% of completed requests are 5xx for 10 min | both |
| `KnotrelFeederLost` | critical | lease remaining below zero for 30 s | source-managed |
| `KnotrelDesynchronized` | critical | readiness state `desynchronized` | source-managed |
| `KnotrelSourceGapDeclared` | warning | a declared gap in the last 15 min | source-managed |
| `KnotrelSlowBootstrap` | warning | `uninitialized`, `loading` or `catching_up` for 15 min | source-managed |
| `KnotrelReadinessFlapping` | warning | more than 4 changes of the `ready` state in 15 min | source-managed |
| `KnotrelRepeatedFeederRejections` | warning | more than 10 rejections with one code per 10 min, sustained 10 min | source-managed |

Source-managed series are absent in standalone mode, so those rules never
fire there.

### KnotrelServiceUnavailable

A worker panicked and the service marked itself unavailable; every graph
request returns 503 `unavailable` until the process restarts. `/ready`
reports `unavailable`. Logs: `graph worker thread failed` (or the import or
feeder variant). Restart the process; in source-managed mode the feeder must
then rebuild (import and catch up) per the deployment runbook. Report the
crash: panic payloads are not logged, so keep the process's stderr.

### KnotrelQueueSaturated

Admitted work on one admission lane (queued plus running) stays near that
lane's permit limit; the alert's `lane` label says which
([contract section 21](observability-contract.md#21-per-lane-admission-metrics-v100)).
The expression divides `knotrel_graph_jobs_outstanding` by
`knotrel_graph_job_capacity` with the same label set, so each lane's
numerator meets only its own capacity; the ratio never exceeds 1 and is 1
only when the lane's next request would be refused. Keep that matching if you
adapt the rule: aggregate both sides `by (lane)` (plus your target labels),
never one side alone. The `import` lane has a single permit and is full for
the whole duration of every import, so it is excluded; watch
`KnotrelSlowBootstrap` and `knotrel_import_duration_seconds` instead.

- `shared`: queries, stats and inspection (every graph job in standalone
  mode) stay near `KNOTREL_MAX_PENDING_JOBS`. Callers see rising latency and
  soon `busy`. Check `knotrel_graph_lock_wait_seconds` and
  `knotrel_graph_job_execution_seconds` by `kind` to tell contention from
  expensive work (large batches, `compact-bfs` queries on big graphs, imports
  holding the graph lock). Reduce load, batch differently, or raise
  `KNOTREL_MAX_PENDING_JOBS` only if latency allows.
- `feeder_data`: the feeder keeps `KNOTREL_FEEDER_RESERVED_JOBS` events,
  barrier or gap requests in flight. Expected briefly during catch-up with a
  pipelining feeder; sustained, it means feeder jobs wait on the graph lock
  (check the `feeder_events` kind) and the feeder is being throttled. Lower
  the feeder's concurrency or raise `KNOTREL_FEEDER_RESERVED_JOBS`.
- `feeder_control`: two session or heartbeat requests stay in flight; a
  heartbeat waiting this long risks lease expiry. Check lock wait for the
  `feeder_heartbeat` and `feeder_session` kinds and for competing feeders.

### KnotrelRequestsRejectedBusy

Requests are refused because the admission permits of the lane in the
alert's `lane` label are exhausted (`shared`, `feeder_data` or
`feeder_control`; the import lane's refusals are `import_capacity`). Logs:
`request capacity exhausted; rejecting with 503 busy`, with the same `lane`
field. Same diagnosis as saturation of that lane. Clients and feeders should
back off and retry; state changes of rejected requests did not happen.

### KnotrelHighServerErrorRatio

More than 5% of completed requests end in 5xx. Break down
`knotrel_requests_rejected_total` by `reason` and
`knotrel_requests_outcome_uncertain_total` by `cause`: `busy` points to
saturation, `request_timeout` to slow jobs (their outcome is uncertain:
clients must reconcile), `shutting_down` to a drain, `unavailable` to a
worker failure. Cancelled requests are excluded from the ratio.

### KnotrelFeederLost

The feeder lease expired: no feeder heartbeat or call renewed it, so the
graph is `stale` and `/ready` returns 503. Logs: `feeder lease expired;
readiness is stale` and `synchronization state changed` to `stale`. Check
the feeder process and its connectivity, then restart the feeder. A heartbeat
alone does not restore `ready`: recovery needs a new session epoch plus a
synchronized barrier, or a restart and rebuild
([deployment runbook](deployment.md#probes-and-states)). Queries keep
returning answers from the stale graph.

### KnotrelDesynchronized

The graph no longer matches its source: a declared gap, an epoch change, a
predecessor mismatch or a conflicting duplicate. `knotrel_desynchronizations_total`
by `cause` says which. Logs: `synchronization state changed` to
`desynchronized` (warn), with the request ID of the feeder call. The feeder
must publish a replacement import; events are rejected with
`graph_desynchronized` until then.

### KnotrelSourceGapDeclared

The feeder declared that it cannot deliver a contiguous history (log
retention, lost messages). Logs: `feeder declared unrecoverable source gap`
with the sanitized `reason`. Expect `KnotrelDesynchronized` too. Fix source
retention if gaps recur.

### KnotrelSlowBootstrap

The server has not become ready within 15 minutes of starting, importing or
replacing the graph. `uninitialized`: no import arrived (feeder down or not
configured). `loading`: an import is being received or built; check
`knotrel_import_duration_seconds` by `phase`. `catching_up`: the feeder is
replaying events but has not reached a synchronized barrier; compare
`knotrel_catchup_duration_seconds` with past catch-ups and check
`knotrel_feeder_events_total`. Raise the duration if your source legitimately
needs longer.

### KnotrelReadinessFlapping

Readiness enters and leaves `ready` repeatedly: typically a lease close to
the heartbeat interval (lease expiries and renewals), repeated session
takeovers, or repeated replacement imports. Logs: `synchronization state
changed` lines show the transitions and their jobs. Lengthen the lease
relative to the heartbeat interval, or fix the competing feeders.

### KnotrelRepeatedFeederRejections

One rejection code dominates for 10 minutes. Logs: `feeder request rejected`
with `code`. `fenced_feeder_session` or `lease_expired`: two feeders compete
or a feeder lost its lease. `out_of_order_sequence` or
`source_predecessor_mismatch`: the feeder resends from the wrong position.
`event_failed`: the source emits events that violate graph rules or limits.
The integration contract's retry table gives the expected feeder reaction.

## Cluster mode

**New in 1.8, experimental.** Rules:
[`examples/observability/prometheus-alerts-cluster.yml`](../examples/observability/prometheus-alerts-cluster.yml).
Load them next to the rules above, which apply to every node of a cluster
too. They use the cluster metrics of
[contract section 27](observability-contract.md#27-cluster-metrics-experimental-new-in-18),
which exist only with `KNOTREL_CLUSTER=true`, so these rules never fire on
a single-node server. Every series describes one node: an alert names the
node through your scrape target labels.

The thresholds fit the default node lease of 10 seconds, renewed every
3 seconds, and the 5 second etcd request timeout. A node that cannot renew
its lease for about 9 seconds stops serving its graphs, and another node
may claim them about 10 seconds after its last renewal
([cluster deployment](cluster-deployment.md)).

| Alert | Severity | Condition |
| --- | --- | --- |
| `KnotrelClusterLeaseInvalid` | critical | the node holds no valid lease for 1 min |
| `KnotrelClusterLeaseLost` | warning | the node's lease expired in the last 15 min |
| `KnotrelClusterLeaseRenewalFailing` | warning | 3 or more failed renewals in 5 min |
| `KnotrelClusterLeaseRenewalSlow` | warning | 99th percentile of successful renewals above 1 s for 10 min |
| `KnotrelClusterEtcdErrors` | warning | over 5% of the node's etcd requests fail for 10 min |
| `KnotrelClusterEtcdSlow` | warning | 99th percentile of the node's etcd requests (watches excluded) above 500 ms for 10 min |
| `KnotrelClusterClaimErrors` | warning | a claim failed because etcd was unreachable or did not answer, in the last 10 min |
| `KnotrelClusterEtcdAuthFenced` | critical | etcd authentication was turned off without a rollback record: the node serves and writes nothing |
| `KnotrelClusterEtcdAuthRefused` | critical | a probe found the node's etcd user name and password refused, in the last 5 min |
| `KnotrelClusterEtcdStaleTokens` | warning | more than 10 refused tokens in 10 min, for 10 min |
| `KnotrelClusterRegistrationRefused` | warning | the control plane refused the node's registration, in the last 10 min |
| `KnotrelClusterTransitionOutcomeUnknown` | warning | a control-plane change other than a lease loss got no answer, in the last 15 min |
| `KnotrelClusterNodeExcluded` | warning | the operator excluded the node from the cluster |
| `KnotrelClusterInternalTlsRefusals` | warning | the node refused a peer on the internal listener or as a client, in the last 10 min, per `reason` |
| `KnotrelClusterInternalTlsReloadFailed` | warning | changed internal TLS files did not load, in the last hour |
| `KnotrelClusterNodeNearlyFull` | warning | under 10% of the node's graph slots (`KNOTREL_MAX_GRAPHS`) are free for 15 min |
| `KnotrelClusterNoRoom` | warning | a new graph found no node with room, in the last 10 min |
| `KnotrelClusterDrainStuck` | warning | a drained node keeps finding no node for some of its graphs, for 10 min |
| `KnotrelClusterMoveFailed` | warning | a requested move to the node failed, in the last 15 min |
| `KnotrelClusterReservationStale` | warning | room on the node has been reserved for over 1 hour, for 10 min |
| `KnotrelClusterQuarantinedCopies` | warning | the node has kept a quarantined copy for 1 hour |
| `KnotrelClusterReplicatedWritesRefused` | critical | a replicated graph of the node takes no writes, for 2 min |
| `KnotrelClusterReplicasBehind` | warning | a replica of one of the node's graphs is not in sync, for 15 min |
| `KnotrelClusterAcknowledgedWritesLost` | critical | the node found writes that a promotion left out, since it started |

The three `EtcdAuth` and `EtcdStaleTokens` rules apply only to nodes with
etcd authentication
([cluster deployment](cluster-deployment.md#etcd-authentication)); their
series stay at zero otherwise. The two `InternalTls` rules apply only with
`KNOTREL_CLUSTER_INTERNAL_TLS=mutual`
([cluster deployment](cluster-deployment.md)), and `NodeExcluded` only on
control-plane layout 2. The last nine, on room, moves and replicas, need
Knotrel 1.9.

### KnotrelClusterLeaseInvalid

The node has no valid lease: it answers 503 `graph_owner_unavailable` for
the created graphs it owns (its default graph keeps serving), and they stay
unavailable until it joins again or another node takes them over. Expected for a few seconds while a node
starts or after a loss; the alert waits a minute. Check the node's logs for
`lease renewal failed` and `not joining the cluster`, then its connectivity
to etcd and the etcd members' health. A node that cannot join because its
data directory belongs to another etcd cluster logs `not joining the
cluster` with the reason. After a graceful shutdown the node has left the
cluster and reports `0` until it stops.

### KnotrelClusterLeaseLost

The node found its lease expired and dropped every claim; it joined again
with a new lease and claimed its graphs again, unless another node took
them over in the meantime. Logs: `node lease expired; claims dropped`. The
usual causes are a network partition from etcd, an overloaded etcd, or a
process paused longer than the lease (long garbage collection in a sidecar,
a frozen virtual machine, CPU throttling). Look at
`KnotrelClusterLeaseRenewalFailing` and `KnotrelClusterEtcdSlow` around the
same time. Requests to the affected graphs were answered 503 while the
lease was invalid; clients retry them.

### KnotrelClusterLeaseRenewalFailing

Renewals keep failing: two in a row can be absorbed, but the lease expires
if they fail for about 9 seconds. Logs: `lease renewal failed` with the
error. `knotrel_cluster_etcd_requests_total{rpc="lease_keepalive"}` by
`outcome` says why: `not_sent` means no etcd endpoint accepts a connection
(network, DNS, certificates, etcd down), `no_answer` that etcd is too slow
or partitioned, `error` that etcd refused the request. Fix the path to
etcd before the lease expires.

### KnotrelClusterLeaseRenewalSlow

Renewals succeed but slowly. A renewal is a single small etcd request, so a
slow one means etcd or the network is slow: check the etcd members' disk
latency (etcd needs fast `fsync`), their leader changes and the network.
The lease deadline is counted from when the renewal was sent, so slow
renewals do not lose the lease by themselves, but they leave less room
before a missed renewal does.

### KnotrelClusterEtcdErrors

More than 5% of the node's requests to etcd fail. Each attempt counts: a
read that one member could not serve and another answered leaves one
failed attempt, so this alert also fires while one member is down, cut off
or without a leader and the node's reads move to the others, although they
succeed. Break `knotrel_cluster_etcd_requests_total` down by `rpc` and `outcome`:
`not_sent` points to connectivity or to every connection staying busy
(a very slow etcd), `no_answer` to timeouts (on `range` and `txn` reads,
often one member that stopped answering), `error` to refusals that etcd
explains in the node's logs, such as "permission denied" (check the node's
certificate and etcd's access rules) or "request timed out" (an overloaded
etcd). A burst of `error` on `lease_keepalive` right after a loss is
expected: the old lease is gone.

### KnotrelClusterEtcdSlow

The node's etcd requests are slow. Watches are excluded: one stays open for
as long as it lasts. Break `knotrel_cluster_etcd_request_duration_seconds`
down by `rpc`: slow `txn` requests point to etcd's disk or to contention on
the catalog, slow `lease_keepalive` requests to etcd's leader or to the
network. Creations, moves and claims slow down with them, and a request
that reaches the 5 second timeout fails. A read attempt that gets no answer
from one member ends after a third of the timeout and is counted with that
time before the read moves to another member.

### KnotrelClusterClaimErrors

A claim failed because etcd was unreachable or did not answer. A claim
with an unknown outcome is resolved by the next attempt, which accepts
either epoch. Until a claim succeeds, the graph is unavailable on this
node: right after joining, its graphs come back one by one as their claims
succeed. Refused claims (`outcome="conflict"`) are not alerted: they are
part of moves and takeovers. Check etcd as for
`KnotrelClusterEtcdErrors`.

### KnotrelClusterEtcdAuthFenced

etcd authentication was turned off while no rollback record was set: the
node treats it as an attack or a mistake and stops at once. It serves none
of its created graphs, sends nothing to etcd but authentication probes,
`/ready` answers 503, and its lease expires with its claims. Logs: an error
and the audit event `etcd_auth_disabled` with the outcome `refused`. Every
node of the cluster detects the disable within 10 seconds, so expect this
alert from all of them. If the disable was a mistake, turn authentication on again: each
node joins again through the normal claim path within a probe interval. If
it was intended, follow the rollback procedure, which sets the record first
([cluster deployment](cluster-deployment.md#etcd-authentication)). If
nobody turned it off, treat the etcd root credentials as compromised.

### KnotrelClusterEtcdAuthRefused

etcd refuses the user name and password of this node, both the password
file's and the last one etcd accepted. The node keeps working while its
current token lasts, but it cannot get a new one. Logs: an error naming
`KNOTREL_CLUSTER_ETCD_PASSWORD_FILE` and the audit event `etcd_auth_refused`,
written once per streak. Check the password file and the node's etcd user
(`etcdctl user get`): a rotation that changed etcd's password before the
file's, a deleted user, or the wrong file. A revoked node is expected to
raise this alert.

### KnotrelClusterEtcdStaleTokens

etcd keeps refusing tokens the node holds, and the node authenticates again
and retries each refused request once. A few are normal after an etcd
restart or a change of users and roles. Sustained, they usually mean the
etcd members do not share the same token signing key (JWT tokens), or that
users and roles change continuously. Compare with
`knotrel_cluster_etcd_authentications_total` by `outcome`: refused
re-authentications point to a password problem instead.

### KnotrelClusterRegistrationRefused

The node could not register itself under its lease, so it cannot serve its
graphs. Look at the `register` audit events of the node (`reason`): "already
registered" means another live process uses the same node identifier, and
"permission denied" that etcd's roles do not let this node's user write its
own registration; both point to a misconfiguration or to a node acting as
another. etcd being unreachable during a join counts too, with the error as
reason: then the etcd alerts fire as well.

### KnotrelClusterTransitionOutcomeUnknown

A change the node sent to etcd (a claim, a creation, a deletion, a move
step) got no answer and may or may not have been applied. The node's next
attempt, or its next read of the catalog, settles it, so a single one needs
no action.
Many of them point to an etcd that is slow or partitioned: check the etcd
alerts. The audit events with the outcome `lost` name the graph and the
step.

### KnotrelClusterNodeExcluded

An operator revoked this node's right to write to etcd with
`knotrel-server cluster exclude`. The node serves none of its graphs, `/ready`
answers 503, and it does not join again until it is admitted and restarted
([cluster operations](cluster-operations.md#commands)). Expected while the
node is being replaced: silence the alert or stop the node. If nobody
excluded it, treat the operator's etcd credentials as compromised.

### KnotrelClusterInternalTlsRefusals

This node refused another node, or something else on the internal network,
because of its certificate or its TLS setting. Moves between the two nodes
fail meanwhile. Start from `reason`:

- `mixed_settings`: one node runs with internal TLS and the other without.
  Expected only while you turn it on or off.
- `invalid_certificate`, `wrong_host`, `wildcard`, `other_node`: the peer's
  certificate is expired, from another CA, or issued for the wrong host.
- `not_registered`: the peer holds no live registration, because it lost its
  lease or was revoked.
- `contested_host`: two registrations name the same host.
- `no_certificate`, `handshake`: often a program that is not a Knotrel node,
  such as a health check or a port scan.

When the listener refuses a request because of its certificate, the audit
event `internal_peer_refused` names the node the peer claimed to be.

### KnotrelClusterInternalTlsReloadFailed

The internal TLS files changed, but the new ones do not load: usually the
certificate and the key do not match, or a file was read half written. The
node keeps its previous certificate and logs a warning. Fix the files before
that certificate expires; the node reads them again within 30 seconds. The
alert clears one hour after the last failure.

### KnotrelClusterNodeNearlyFull

`KNOTREL_MAX_GRAPHS` bounds the persisted graphs of a node, and quarantined
and foreign copies hold a slot too: `knotrel_cluster_graph_slots` by `state`
says which take the room. Remove copies you no longer need, move graphs to
another node, raise the limit if the node's disk and memory allow it, or add a
node. New graphs go to the other nodes meanwhile, except on control-plane
layout 2, where the node that receives a creation keeps the graph.

### KnotrelClusterNoRoom

No node had a free slot, or enough memory under its budget, for a new graph, so
the node that received the creation answered it by its own limits, usually with
a refusal. Compare
`knotrel_cluster_graph_slots` and `knotrel_memory_accounted_bytes` with its
budget on every node, then add room as above. Nodes being drained take no
graph. The outcome `tenant_quota` does not fire this alert: nodes have room, but
the tenant reached `KNOTREL_TENANT_MAX_GRAPHS` on each. On control-plane
layout 2 the alert speaks of the node alone.

### KnotrelClusterDrainStuck

The drained node still owns graphs, and no other node takes them. By `outcome`
of `knotrel_cluster_placements_total{operation="drain"}`: `no_room`, add a node
or room; `tenant_quota`, raise `KNOTREL_TENANT_MAX_GRAPHS` on the others;
`fallback`, the other nodes kept refusing: see
`knotrel_cluster_reservation_refusals_total` by `reason`; `error`, check the etcd
alerts. Do not stop the node until its graphs have moved: they are unavailable
while it is down. Graphs that cannot move at all (`standalone`), and graphs whose
requested move failed, do not fire this alert: check `GET /v1/cluster/graphs`
before you stop the node.

### KnotrelClusterMoveFailed

The graph stayed with its owner and keeps being served. The failed request keeps
the reason (`GET /v1/cluster/graphs/{graph_id}`), and the destination logs
`a requested move failed` with the graph. `copy_failed` usually means that the
destination cannot reach the owner's internal listener; `refused`, that the
destination has no room for the tenant or keeps an earlier copy of the graph;
`aborted`, that the owner's writes did not stop in time. Remove the cause, then
request the move again; a drain does so on its own once the failed request is
withdrawn.

### KnotrelClusterReservationStale

A creation placed on this node, or a move to it, has not ended for over an hour,
and its room stays reserved. During a drain of many or large graphs this is
expected: moves are carried out one at a time. Otherwise look in the node's log
for the graphs it is taking, and read each with
`GET /v1/cluster/graphs/{graph_id}`: withdraw a pending `move_request` nobody
needs, and delete a graph that stays `loading`
(`GET /v1/cluster/graphs` shows the state of every graph). The age uses the
clocks of two nodes: check their time synchronization if it makes no sense.

### KnotrelClusterQuarantinedCopies

The node keeps a copy of a graph that another node owns now, or that the catalog
no longer lists. It is not served and nothing deletes it. After a move the source
removes its copy on its own, so one that stays for an hour needs a decision:
list them with `GET /v1/cluster/copies`, check that the graph is served elsewhere,
then remove the copy, or release it as a new graph
([when a node is lost](cluster-deployment.md#when-a-node-is-lost)). Until then it
holds one of the node's graph slots.

### KnotrelClusterReplicatedWritesRefused

Too few copies of the graph are in sync, or at `ack` `leader` its replicas are too
far behind. Reads go on. `GET /v1/cluster/graphs/{graph_id}` shows which replica
is missing: bring its node back, or look in that node's log for
`the replica cannot follow its leader`. To take writes without replicas, turn
replication off: the graph then has a single copy.

### KnotrelClusterReplicasBehind

The graph may still take writes, but one more loss can stop them or leave no copy
to go on with. A large graph that has just been replicated, or a node that
restarted, needs time to catch up. Otherwise treat it as the alert above.

### KnotrelClusterAcknowledgedWritesLost

Another node was made the owner of the graph while this one was away, and this
node has writes that the new owner lacks. They are kept apart and never applied
again. The node's log names the graph, their number and the file. Compare them
with what your clients wrote, and write again what is missing
([making a replica the owner](http-api.md#making-a-replica-the-owner)). The alert
ends when the node restarts.

## Not alerted

- **Feeder inactivity.** `knotrel_feeder_last_applied_age_seconds` grows when
  the source is idle; it is not lag (contract section 2). Alert on it only if
  your source is known to produce events continuously, with a threshold above
  its quietest period.
- **Lag.** No lag metric exists (contract section 9).
- **Memory and process health.** Use the platform's process or container
  metrics.

## Verification

`tests/metrics.rs` (`alert_rules_reference_only_exported_series`) checks that
every metric name and every exact label value used in the rules file exists
in the exposition of a source-managed server, so a renamed metric or label
breaks the build. `lanes::alert_expressions_divide_and_count_by_lane` parses
the `KnotrelQueueSaturated` expression, evaluates it against a real
exposition with one-to-one matching on identical label sets (each lane's
numerator paired with its own capacity) and checks that
`KnotrelRequestsRejectedBusy` keeps `lane` and the target labels (`sum without (reason)`); the per-lane tests
evaluate it while lanes fill. The file is not validated with `promtool` in CI; validate
it with `promtool check rules` before loading it.

`cluster/node_tests/metrics.rs`
(`cluster_alert_rules_reference_only_exported_series`) checks the cluster
rules file the same way against the exposition of a cluster node: every
metric name and every exact label value it uses exists. It is not
validated with `promtool` in CI either.
