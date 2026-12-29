# Threat model

**Status:** accepted by the maintainer on 2026-11-23 with the conditions of
[section 10](#10-maintainer-acceptance-2026-11-23), for the v1.0.0-rc security
gate (readiness criterion 7, [v1.0 readiness](releases/v1.0-readiness.md)).
The reporting channel (G4, O7) was enabled and verified on 2026-11-23. DNS
rebinding (O1) is an explicit residual risk, not resolved.
Written 2026-11-22 against `main` at `580af3f` (v0.9.0 plus documentation);
refreshed 2026-11-23 against `main` at `e13b3cc` for the frozen 1.0 contract
([v1.0 backlog](releases/v1.0-backlog.md) item N16): input byte limits and
body-read classification (T1.3), feeder admission lanes, `busy`,
`too_many_connections` and per-lane metrics (T1.5, T1.6, T1.10), the drain gate
(T1.16), non-UTF-8 inspection paths (T1.17) and the console variable namespace
(T3.10). It describes the supported
exposure only and promises nothing beyond the evidence cited; every cited test
exists at the refresh commit.

This document states what Knotrel protects, from whom, where the trust
boundaries are, which threats apply at each boundary, and, for every
mitigation, the test or CI check that validates it. Gaps are listed with their
status and a proposed fix; none is closed by this document alone.

## 1. Scope and supported exposure

Knotrel has **no authentication, authorization or TLS of its own**
([trust model](http-api.md#trust-model)). The supported exposures for 1.0 are:

| Exposure | Supported | Who is trusted |
| --- | --- | --- |
| **E1 Loopback**: server on `127.0.0.1`/`[::1]` (the default), clients on the same host | Yes | Every process and user on the host that can open a loopback connection |
| **E2 Trusted network**: non-loopback bind with `KNOTREL_ALLOW_NON_LOOPBACK=true`, reachable only from a network whose every host is trusted (for example a private container network) | Yes | Every host on that network, with full read/write access |
| **E3 Behind a gateway**: server on loopback (or on a network only the gateway reaches); a gateway terminates TLS and authenticates and authorizes every request ([deployment guide](deployment.md#gateway-with-tls-and-authentication), [`examples/gateway/`](../examples/gateway/compose.yaml)) | Yes | The gateway and the identities it admits, per route class |
| **E4 Untrusted exposure**: any client that is not trusted can reach the Knotrel listener directly (public internet, shared network) | **No** | — |

Native authentication is not part of 1.0; E4 stays unsupported. Opting in to a
non-loopback bind is an operator acknowledgement, not a hardening step.

**Since v1.3.0 (experimental): gateway-verified identity**
(`KNOTREL_AUTH=gateway-identity`, [ADR 0017](architecture/0017-authentication-and-trust-boundary.md)).
It refines E3: Knotrel authorizes each request by role from an identity the
gateway verified and forwards in `X-Knotrel-Auth-*` headers (boundary B7).
Its two trust conditions are requirements, and **E4 stays unsupported with
it**. Off by default, so E1–E3 behave as in 1.0.

**Since v1.4 (experimental): rate limits, audit output and abuse tests**
(#185, M8.4–M8.5). With gateway-verified identity, `KNOTREL_RATE_LIMIT` gives
each identity a request budget (T1.18, T7.13) and `KNOTREL_AUDIT` records who
changed or was refused what (T7.12); abuse tests cover unauthorized
replacement and progress claims, feeder failover and stale ownership,
malformed inputs, authenticated resource bounds, and cross-graph and
cross-tenant access on every per-graph route (T7.8, T7.9, T7.14, T7.15). Direct
exposure of the listener (E4) stays unsupported in every configuration.
Clients that are not trusted are supported **only through a gateway (E3)
meeting every condition of the
[supported deployment for untrusted clients](deployment.md#supported-deployment-for-untrusted-clients)**,
whose residual limit is unbounded CPU and graph-lock time per request (G2).

**M8 acceptance (#185):** no untrusted exposure is supported without
matching authentication, authorization and abuse tests. The only supported
configuration for untrusted clients is the one above. It has authentication
at the gateway with the identity forwarded to Knotrel (M8.2: standard
mechanisms such as TLS, mTLS or OIDC at the gateway, no custom cryptography in
Knotrel), authorization by role for reads, direct mutations, source events,
import and replacement, and session control (M8.3, ADR 0017), rate limits,
bounds and audit (M8.4), and the abuse tests of T7.8, T7.9 and T7.12–T7.15
(M8.5). Native authentication in Knotrel (static tokens, JWT) and native
TLS/mTLS (#223) are later options, not requirements of this disposition.

**Since v1.5 (experimental): cluster mode** (`KNOTREL_CLUSTER=true`, off by
default). Several nodes share an etcd cluster, and nodes exchange the data of
moving graphs over an internal listener. Its boundaries, threats and
deployment conditions are in [section 11](#11-cluster-mode-experimental-new-in-15);
E4 stays unsupported.

Out of scope: the security of the authoritative source itself, of the
operator's identity provider, of the container runtime and host, and of
third-party feeders other than the reference PostgreSQL feeder. Side channels
and physical access are not considered.

## 2. Assets

| ID | Asset | Why it matters |
| --- | --- | --- |
| A1 | **Graph integrity**: nodes, edges, lifecycle flags, generation and revision | Wrong connectivity answers propagate to every consumer |
| A2 | **Synchronization integrity**: feeder session, epoch, lease, delivery sequence, source frontier, deduplication window | A takeover or a desynchronization makes the graph diverge silently from the source |
| A3 | **Availability**: the graph lock, admission lanes, connections, memory and CPU | Knotrel is an accelerator on a query path; stalls and crashes are the main operational risk |
| A4 | **Graph confidentiality**: topology and node IDs, readable through queries, inspection, stats and metrics | Topology can be sensitive (for example network or grid layout) |
| A5 | **Credentials around Knotrel**: gateway credentials, TLS keys, the PostgreSQL feeder role's password | Knotrel holds none itself; the deployment around it does |
| A6 | **Release artifacts**: binaries, crates, console archive and image | A tampered artifact compromises every deployment |

Knotrel stores nothing on disk ([state and lifetime](http-api.md#state-and-lifetime)):
a restart loses A1/A2 by design and is recovered by a rebuild from the source.

## 3. Actors

| Actor | Trust | Normal capabilities |
| --- | --- | --- |
| **Operator** (human or automation) | Trusted inside the boundary | Configures and starts the server; in standalone mode mutates the graph; reads everything |
| **Query client** (application) | Trusted inside the boundary | Queries; in standalone mode also mutates |
| **Feeder** (the reference PostgreSQL feeder or another) | Trusted inside the boundary | Owns the feeder session; imports and streams events in source-managed mode |
| **Console user** | Trusted, authenticated by the gateway (E3) or the single local user (E1) | Reads; in standalone mode mutates through the console's allowlisted routes |
| **Gateway** | Trusted component | Terminates TLS, authenticates, authorizes per route class, forwards |
| **PostgreSQL** (reference source) | Trusted authority for the graph content | Supplies snapshots and the logical replication stream |
| **Misbehaving insider**: a buggy or compromised client inside the boundary | Inside the boundary, not malicious by assumption, but considered for availability and for blast radius | Anything the boundary grants |
| **Web attacker**: a page the operator's browser visits | Untrusted | Can make the browser send requests to loopback and private addresses |
| **Network attacker** outside the boundary | Untrusted | Can reach the gateway's listener (E3) but not Knotrel directly |
| **Supply-chain attacker** | Untrusted | Targets dependencies, CI or release artifacts |

## 4. Trust boundaries and data flows

```text
                         untrusted                 |            trusted boundary
                                                   |
 browser (console user) --TLS--> [ gateway ] ------+--> console (127.0.0.1) --> Knotrel (127.0.0.1)
 query client --------------TLS--> [ gateway ] ----+--------------------------> Knotrel
 feeder -------------------TLS--> [ gateway ] -----+--------------------------> Knotrel /v1/feeder/*
                                                   |
                          PostgreSQL <--replication-- reference feeder  (same trusted network, no TLS)
```

| ID | Boundary | Crossing | Controls |
| --- | --- | --- | --- |
| B1 | **Network → Knotrel listener** | Every HTTP request | Loopback default and explicit opt-in for other binds; request bounds; no authentication |
| B2 | **Gateway** (E3) | Client → gateway → Knotrel or console | TLS 1.2/1.3, HTTP Basic (example) or the organization's identity provider, route classes per credential |
| B3 | **Console container** | Browser → console → Knotrel | Fixed upstream, route allowlist (graph resources read-only), `Host`/`Origin`/`Sec-Fetch-Site` checks, CSP, no credential forwarding; no identity header reaches Knotrel unless `KNOTREL_CONSOLE_FORWARD_GATEWAY_IDENTITY=on`, which relays exactly the three identity headers (B7) |
| B4 | **Feeder routes** | Feeder → `/v1/feeder/*` | Mode check, instance ID, session/epoch fencing, lease; separate gateway credential (E3) |
| B5 | **PostgreSQL → reference feeder** | Snapshot and logical replication | Least-privilege role, password from a file, slot retention bounds |
| B6 | **Build and release** | Source → CI → artifacts | Locked dependencies, advisory checks, pinned actions, checksums, signed tags |
| B7 | **Identity headers** (opt-in, new in 1.3) | Gateway → Knotrel (directly or through the console), `X-Knotrel-Auth-*` | Gateway overwrites the headers on every request, the console location included; only trusted peers reach the listener, and only the gateway reaches the console listener; strict header parsing (duplicates, unknown reserved names and malformed values refused); optional peer allowlist; roles per action |

## 5. Threats and mitigations per boundary

Each mitigation names its validation. "Doc only" means the mitigation is a
documented operator duty with no automated check. Gaps are cross-referenced
to section 6 (`G#`) and section 7 (`N#`).

### B1 — Network to the Knotrel listener

| ID | Threat (STRIDE) | Mitigation | Validation |
| --- | --- | --- | --- |
| T1.1 | Accidental exposure on a non-loopback address (S, T, I) | Default bind `127.0.0.1:8080`; a non-loopback `KNOTREL_ADDR` fails startup unless `KNOTREL_ALLOW_NON_LOOPBACK=true`; a warning is logged when set | `security.rs::non_loopback_listener_requires_a_separate_constructor`; `startup.rs::invalid_environment_exits_promptly_with_the_setting_name` (includes `KNOTREL_ADDR=0.0.0.0:0` without the opt-in) |
| T1.2 | Any reachable client reads and mutates the graph (S, T, I, E) | **None in Knotrel by design** by default: restricted to E1–E3; E3 adds authentication at the gateway; with the opt-in gateway-verified identity, Knotrel also authorizes each route by role (B7) | Gateway smoke test (B2); E1/E2 are a deployment duty (doc only, [trust model](http-api.md#trust-model)) |
| T1.3 | Oversized bodies or fields exhaust memory before parsing, or grow per-event state (D) | 1 MiB body limit on every route except import, enforced before parsing; import bounded by `KNOTREL_MAX_IMPORT_BODY_BYTES` (default 64 MiB, at most 512 MiB) and admitted (one permit) before its body is consumed: a declared `Content-Length` above the limit gets 413 before any body byte is read, and a body (chunked included) that grows past it while received gets 413 too. Only the limit answers 413: a body that cannot be read to its end for another reason (client abort, malformed chunked encoding, receive error) gets 400 `invalid_request` with a fixed message on every route, and an import that fails so releases its permit. Strings kept per event or per generation are bounded in bytes: every source position (event `source_position` and `prev_source_position`, import `source_position`, `barrier_source_position`) 1 to 256 bytes, `event_id` at most 64 bytes; other values get 422 `invalid_request` with nothing applied The bulk import (new in 1.8) has no body limit: its body is parsed line by line as it arrives (a line is at most 1024 bytes), one import at a time, and what it keeps is bounded by the graph limits and reserved in the memory budgets before it grows; a pause longer than `KNOTREL_IMPORT_STALL_TIMEOUT_MS` ends it | `security.rs::request_size_bounds_are_enforced_before_parsing_on_every_engine`; `bulk_import.rs::a_refused_import_leaves_the_graph_empty_and_usable`, `an_import_over_a_memory_budget_changes_nothing`; `bulk_import_process.rs::a_body_that_stops_is_refused_and_gives_the_permit_back`; `http.rs::oversized_bodies_are_rejected_before_mutation`; `import.rs::test_1_admission_before_body_consumption_and_ceiling_at_one`, `test_17_import_over_limit_is_413_declared_or_streamed`, `test_18_malformed_chunked_import_is_400_not_413`, `test_19_client_abort_mid_body_is_not_413_and_releases_the_permit`, `test_20_json_routes_classify_body_read_failures_the_same_way`, `test_21_chunked_import_with_trailers_is_read_to_its_end`; `input_limits.rs::import_source_position_is_one_to_256_bytes`, `event_source_positions_are_one_to_256_bytes`, `event_id_is_at_most_64_bytes`, `barrier_source_position_is_one_to_256_bytes` |
| T1.4 | Graph growth without bound (D) | Default `KNOTREL_MAX_NODES=100000`, `KNOTREL_MAX_EDGES=500000` on every engine; `unlimited` is an explicit opt-out; rejections do not mutate | `security.rs::configured_servers_default_to_finite_graph_limits_on_every_engine`, `node_limit_boundary_is_exact_and_rejections_do_not_mutate`, `edge_limit_boundary_is_exact_and_unlimited_is_an_explicit_opt_out`, `batches_cannot_exceed_limits_and_report_per_operation_rejections`; `http.rs::graph_limits_apply_to_batches_and_concurrent_requests` |
| T1.5 | Slow or idle connections hold resources (slowloris) (D) | Header read / keep-alive timeout (5 s), request timeout (30 s) covering body receipt, connection limit (`KNOTREL_MAX_CONNECTIONS`, default 1024): the accept loop writes a static 503 `too_many_connections` to an extra connection, before reading any request, and closes it | `lifecycle.rs::silent_and_partial_header_connections_time_out`, `idle_keep_alive_connection_times_out`, `request_timeout_bounds_a_stalled_body`, `connection_limit_rejects_extra_connections_and_recovers` (asserts the exact `too_many_connections` body) |
| T1.6 | Work flooding the graph worker, or queries starving the feeder (D) | Admission lanes, each with its own permits: shared `KNOTREL_MAX_PENDING_JOBS` (32) for queries and direct operations; in source-managed mode a feeder data lane (`KNOTREL_FEEDER_RESERVED_JOBS`, default 4: events, barrier, gap) and a feeder control lane (2 permits: session, heartbeat) that queries never use; one import permit. An exhausted lane answers 503 `busy` on every route of that lane before any graph work; `503 import_in_progress` only from `/v1/feeder/import` while another import holds the permit, and a running import refuses no lane | `http.rs::invalid_admission_limits_are_rejected_before_router_construction`; `feeder_admission.rs::exhausted_data_lane_answers_busy_on_events_barrier_and_gap`, `exhausted_control_lane_answers_busy_on_session_and_heartbeat`, `concurrent_import_is_import_in_progress_and_refuses_no_lane`; `events.rs::test_26_queries_cannot_refuse_feeder_events_and_feeder_capacity_is_checked_first` ([feeder admission](integrations/feeder-admission-design.md)); **not a CPU or lock-time bound** → G2 |
| T1.7 | Lock-holding requests delay every mutation, feeder event and import (D) | Read-write lock (queries share it); batch ceiling 1024; inspection pages bounded by a scan budget | Inspection: `inspection.rs::invalid_parameters_are_rejected_before_admission` and [inspection costs](console-inspection-costs.md); per-request worst-case lock time **not measured** → G2 |
| T1.8 | Import memory amplification (D) | Streaming import parse; one import at a time; deployment sizing for `old graph + import body + new graph` | Measured in the v0.6.0 qualification ([topology lifecycle, resource model](topology-lifecycle.md)); `import.rs::test_16_replaced_graph_released_after_lock_inside_worker` → G1 |
| T1.9 | Information disclosure through errors and logs (I) | Error messages never quote a string taken from the current request (identifiers, positions, epochs, `If-Match` values, operation, field or parameter names), parser positions or internal paths. They are not free of client data: they may contain numbers from the request (node IDs, sequences, generations, byte lengths) and server state, including values a feeder supplied earlier (applied position, `source_id`, `source_epoch`, retained `event_id`); logs never contain bodies, node IDs, query strings or parser messages; since 1.4 a route with path parameters (`/v1/nodes/{node}`) is logged with its template (before, its raw path, sanitized, so a node ID could reach the request log) | `abuse_logs.rs::audit_events_record_verified_actors_and_never_leak_secrets` (markers in bodies, headers, path parameters and query strings on every route class); `security.rs::client_errors_are_stable_and_do_not_leak_internals_or_payloads`, `schema_violations_never_echo_client_supplied_names_or_values`, `feeder_errors_never_echo_client_supplied_strings`, `inspection_errors_never_echo_client_supplied_names`; `logs.rs::logs_correlate_requests_and_never_expose_payloads` |
| T1.10 | Metric label cardinality explosion (D), or admission pressure on one lane hidden in an aggregate (D, detection) | Only bounded labels; route templates, not raw paths; metrics off by default. Admission metrics are labelled by lane from 1.0.0: `knotrel_requests_rejected_total{reason,lane}` (`lane` one of the four lanes or `none`), `knotrel_graph_jobs_outstanding{lane}` and `knotrel_graph_job_capacity{lane}`, a fixed series set, so an operator sees feeder-lane exhaustion separately from query load | `metrics.rs::exposition_is_valid_and_uses_only_bounded_labels` (every `lane` value enumerated), `capacity_help_describes_the_admission_permit_limit`, `feeder_admission_rejection_answers_busy_and_counts_busy`, `import_permit_rejection_is_counted_as_import_capacity`, `every_registered_route_is_labelled_with_its_template`, `series_count_is_constant_under_sustained_churn`, `metrics_route_is_absent_when_disabled` |
| T1.11 | Cross-site request forgery from a web page against a loopback server (T) | Mutating routes require a JSON media type (a cross-site form cannot send one without a CORS preflight, which Knotrel never grants); feeder routes also require the `X-Knotrel-Instance-Id` header | `http.rs::content_type_requires_a_json_media_type_before_mutation`; the absence of CORS headers is not asserted by a test → N1 |
| T1.12 | DNS rebinding: a web page rebinds its name to `127.0.0.1` and becomes same-origin with the server (S, T, I) | **None in the server**: Knotrel does not check `Host`. The console container and the gateway check `Host` only for requests that pass through them, so they protect nothing while the browser can reach the listener directly. The protection is deployment: the listener must not be reachable from any context where untrusted web content runs ([trust model](http-api.md#trust-model)) | Gateway example: "Knotrel not reachable from the host" and "from another container" (T2.1); otherwise doc only → N1 |
| T1.13 | Memory-unsafe code (T, E) | `unsafe_code = "forbid"` in the workspace lints | Workspace lints (Clippy in CI) |
| T1.14 | Uncertain outcome after a timeout is mistaken for "not applied" (T) | Documented: a timed-out mutation's outcome is unknown; mutations are idempotent; the console never retries mutations | `lifecycle.rs::http_request_timeout_leaves_worker_active_and_shutdown_waits_for_it`; console `test/ui/workbench.test.tsx` ("marks a timed-out mutating batch as uncertain and never retries") |
| T1.15 | **Any reachable worker panic becomes permanent unavailability** (D). The graph worker sets `graph.failed` before running a job and clears it only when the job returns; after a panic every later request gets 503 `unavailable` and `/ready` reports `unavailable` until the process is restarted and rebuilt from the source ([probes](http-api.md#probes)). This fail-stop is deliberate (integrity over availability: a graph left half-mutated by a panic is never served), but it turns any panic reachable from request input into a denial of service that outlasts the request, for queries, mutations and feeder events alike | Fail-stop is tested; the absence of input-reachable panics is **not**: no audit of `unwrap`/`expect`/`unreachable!` sites on request paths and no fuzz or property test of arbitrary feeder envelopes against each synchronization state. Defect D1 (T4.6) is a concrete instance | Fail-stop: `lifecycle.rs::worker_panic_after_caller_cancellation_marks_ready_unavailable`, `bootstrap.rs::test_17_caller_cancellation_and_worker_panic_preserve_lifecycle`, `service.rs` unit test `panicked_writer_rejects_queued_and_future_work`; absence of reachable panics: open → N7 |
| T1.16 | New work admitted while draining, or a drain answered inconsistently (D) | While draining, only `GET` and `HEAD` on `/health`, `/ready` and `/metrics` (when metrics are enabled) are answered; every other method on those paths, every other route and unknown routes get 503 `shutting_down` with `Connection: close`. The gate checks the method and the path (B8, knotrel/knotrel#123): before the fix a wrong method on a probe path got 405 | `lifecycle.rs::draining_rejects_non_read_methods_on_probe_and_metrics_paths`; `metrics.rs::scrape_is_served_while_draining`, `disabled_metrics_path_is_not_a_probe_while_draining`, `shutdown_rejection_is_counted_once_and_probes_are_not` |
| T1.17 | A malformed path reaches a framework error path and bypasses the documented error envelope and gating (I) | An inspection path segment that is not valid UTF-8 (`/v1/nodes/%FF`, `/v1/nodes/{node}/edges`) gets the JSON envelope: 409 `inspection_disabled` when inspection is off, otherwise 422 `invalid_request`, instead of the framework's plain-text 400 that quoted the parameter name (B11, knotrel/knotrel#123) | `inspection.rs::non_utf8_node_paths_get_the_json_error_envelope`; `security.rs::inspection_errors_never_echo_client_supplied_names` |
| T1.18 | **Request flooding by an authenticated identity** that stays under the concurrency limits: every request is authenticated, parsed and logged (D) | Since 1.4, with gateway identity: `KNOTREL_RATE_LIMIT` per `(tenant, subject)` (GCRA token bucket), checked after authentication and **before the body is read and before admission**; 429 `rate_limited` with `Retry-After`; probes, metrics and feeder routes exempt (the feeder is bounded by its fence and reserved lanes); refused without a verified identity. Not a bound on each request's cost (G2) | `tests/abuse.rs::throttled_requests_get_429_with_retry_after_before_the_body_is_read`, `probes_metrics_and_feeder_routes_are_never_limited`, `budgets_are_isolated_between_identities_and_tenants`, `a_rate_limit_requires_a_verified_identity`; `abuse.rs` unit tests `burst_then_steady_rate_with_exact_retry_after`, `per_minute_rates_are_exact_and_retry_after_counts_seconds`, `identities_and_tenants_are_isolated` |
| T8.20 | **Client traffic read or changed on the network**, or a client sent to a false server, where no gateway terminates TLS (S, T, I) | `KNOTREL_TLS=server` (experimental, new in 1.9, off by default, [ADR 0036](architecture/0036-client-listener-tls.md)): TLS 1.2 or 1.3 only, no plain listener beside it, a server certificate that clients can verify, files re-read every 30 seconds. It identifies no client, so E1 to E4 keep their meaning, and gateway identity fails startup together with it. Residual: the reference feeder cannot use it (N2), and the console does not verify the server's certificate | `tests/tls.rs`; `configuration.rs::listener_tls_needs_its_files_and_refuses_gateway_identity`; `listener_tls.rs::a_reload_applies_what_loads_and_keeps_the_rest` |

### B2 — Gateway (E3)

Validated by [`examples/gateway/smoke-test.sh`](../examples/gateway/smoke-test.sh),
run by the `gateway` CI workflow (`.github/workflows/gateway.yml`) on every
change to the server, the container images or the example.

| ID | Threat | Mitigation | Validation (smoke-test check) |
| --- | --- | --- | --- |
| T2.1 | Bypassing the gateway to reach Knotrel directly (S, E) | Knotrel binds `127.0.0.1:9080` (`KNOTREL_ALLOW_NON_LOOPBACK=false`) in a namespace shared only with the console and the gateway; only 8443 is published | "Knotrel not reachable from the host"; "Knotrel not reachable from another container on the network"; "console not reachable from another container on the network" |
| T2.2 | Eavesdropping or tampering on the wire (I, T) | TLS 1.2/1.3 only; plain HTTP refused; HSTS | "TLS 1.2 accepted", "TLS 1.3 accepted", "gateway allows only TLS 1.2 and 1.3", "plain HTTP on the TLS port refused" |
| T2.3 | Unauthenticated access (S) | HTTP Basic on every location, probes included | "no credentials refused", "wrong password refused", "console UI refused without credentials" |
| T2.4 | A query client or console user takes over the feeder session, or a feeder mutates through the operator API (E) | Separate credential files: operators for `/v1/*` except feeder routes, `/metrics` and the console; feeders for `/v1/feeder/*`; probes for either | "operator cannot use feeder routes", "feeder cannot use the operator API", "feeder credentials reach the feeder routes", "feeder can read readiness" |
| T2.5 | Key compromise via the gateway container (I) | The local CA key is deleted after signing and never mounted; files mounted read-only; containers read-only, all capabilities dropped, `no-new-privileges` | "CA key not present in the gateway"; Compose settings reviewed, not tested |
| T2.6 | Credential leakage in process listings or logs (I) | Smoke test passes credentials to curl in files; Knotrel never logs headers | Smoke-test design; `logs.rs` (no payloads) |
| T2.7 | Request flooding through an authenticated or unauthenticated client (D) | Gateway body limits (1 MiB, 64 MiB for feeder routes) and read timeout; since 1.4 the example enables Knotrel's rate limit per identity (`KNOTREL_RATE_LIMIT=6000/min`, T1.18); **no rate or connection limiting at the example's gateway**, so traffic that does not authenticate is bounded only by the gateway's timeouts and Knotrel's connection limit | Gateway smoke test: "Knotrel reports its rate limit"; gateway-side limits not tested → N3 |
| T2.8 | Weak authentication in production (S) | The example states that HTTP Basic with static files is an example, not a recommendation | Doc only ([deployment guide](deployment.md#gateway-with-tls-and-authentication)) |

### B7 — Identity headers (opt-in, new in 1.3)

Applies only with `KNOTREL_AUTH=gateway-identity`
([authentication](http-api.md#authentication-opt-in),
[deployment requirements](deployment.md#gateway-verified-identity)). Knotrel
trusts `X-Knotrel-Auth-Subject`, `X-Knotrel-Auth-Tenant` and
`X-Knotrel-Auth-Roles` as set by the gateway. Two trust conditions are
deployment requirements: (1) the gateway overwrites or strips every identity
header on every forwarded request; (2) only trusted peers (the gateway) reach
the listener. With `KNOTREL_CONSOLE_FORWARD_GATEWAY_IDENTITY=on` (off by
default) the console container relays exactly the three headers to
Knotrel (since v1.3.0, [#226](https://github.com/knotrel/knotrel/issues/226)),
so both conditions extend to it: (1) the gateway overwrites the headers on
the console location too; (2) only the gateway reaches the console listener.

| ID | Threat | Mitigation | Validation |
| --- | --- | --- | --- |
| T7.1 | **Forged identity header**: a client sends its own `X-Knotrel-Auth-*` values through the gateway to gain a role, a subject or a tenant (S, E) | Condition 1 (the gateway overwrites the three headers on every location; example: `identity-headers.conf`). In Knotrel: a header sent twice (a gateway that appends instead of overwriting), any other header with the reserved prefix, a malformed value or an unknown role (`cluster-admin` included, without cluster mode) answers 401 (fail closed); each role grants one action only | Gateway smoke test: "client identity headers overwritten (read / mutate / probe / metrics)", "other reserved identity header fails closed in Knotrel"; `tests/auth.rs::missing_or_forged_identity_is_unauthenticated_on_every_route`, `each_role_grants_exactly_its_action`, `cluster_admin_is_an_unknown_role_without_cluster_mode`; `auth.rs` unit test `rejects_malformed_identities` |
| T7.2 | **Gateway bypass**: a process connects to the listener directly and sends any identity (S, E) | Condition 2 (loopback in a namespace shared only with the gateway, or a network policy). Optional defense in depth: `KNOTREL_AUTH_TRUSTED_PEERS`, checked against the TCP peer address (never a forwarding header); a router without a peer address fails closed | Gateway smoke test (T2.1 checks: Knotrel unreachable from the host and from other containers); `tests/auth.rs::peer_allowlist_uses_the_connection_peer`; `auth.rs` unit tests `peer_allowlist_fails_closed`, `peer_ranges_parse_strictly`. The allowlist adds nothing on loopback in a shared namespace (every peer is `127.0.0.1`): doc only there |
| T7.3 | Identity headers trusted while the operator did not enable the extension (S) | Off by default: no middleware is installed, the headers are never read, responses are unchanged | `tests/auth.rs::identity_headers_are_ignored_while_the_extension_is_off`; gateway smoke test, second phase: "identity headers ignored without the extension" |
| T7.4 | Wrong role or tenant performs an action: a reader mutates, a query client takes over the feeder session, a tenant reaches another tenant's graph (E) | Role per action (`read`, `mutate`, `feeder-control`, `feeder-data`, `import`, …); the `mutate` check covers the whole batch before admission, so a mixed batch is refused with nothing applied; authorization precedes mode and validation errors; tenant match for tenant-owned graphs | `tests/auth.rs::each_role_grants_exactly_its_action`, `mixed_batch_from_a_read_only_identity_applies_nothing`, `authorization_comes_before_mode_and_validation_errors`, `tenant_scoping_through_a_custom_authorizer`; gateway smoke test "feeder identity has no read role in Knotrel". HTTP-level tenant scoping of graph resources: T7.8–T7.10 |
| T7.5 | Credential or identity leakage through errors or logs (I) | 401/403/429 bodies carry fixed messages; logs record a reason category, never a subject, tenant, role, header value or peer address; `Principal`'s `Debug` output is redacted; successful requests do not log the subject. **Deliberate exception since 1.4:** with `KNOTREL_AUDIT` on, audit events (target `knotrel::audit`) record the verified subject and tenant, and no other log line does | `tests/auth_logs.rs::refusals_never_echo_credentials_in_responses_or_logs`; `auth.rs` unit test `debug_output_redacts_identity` |
| T7.6 | Request body or admission spent on an unauthenticated request (D) | Authentication and the route's role are checked from the headers before the body is read and before admission | `tests/auth.rs::import_is_refused_before_its_body_is_read` |
| T7.7 | Misconfigured gateway trusted silently (S) | The startup log (warning) states both trust conditions when the extension is enabled | `tests/auth_logs.rs` (startup warning asserted) |
| T7.8 | **Forged tenant scope** on graph resources and per-graph routes (`/v1/graphs`, `/v1/graphs/{graph_id}/...`, #155): a client claims another tenant through a body field, metadata, the `tenant` parameter or a client tenant header (S, E) | The owning tenant comes only from the authenticated principal; unknown body members are refused (422), metadata is descriptive, the `tenant` parameter is honored only for `tenant-admin` (403 otherwise; 422 without authentication), and identity headers are ignored while the extension is off; a principal without a tenant is refused (403) | `tests/graphs.rs::tenants_are_isolated_and_enumeration_reveals_nothing`, `identity_headers_are_ignored_without_authentication`, `roles_are_checked_before_lookup`; `tests/graph_data.rs::tenants_are_isolated_on_the_data_routes`, `roles_are_checked_on_the_tenant_before_lookup`, `tenant_administrators_select_the_graphs_tenant`; `tests/graph_feeder.rs::feeder_roles_and_tenants_are_checked_before_lookup`, `the_body_graph_id_must_name_the_graph_in_the_path`; `tests/abuse.rs::another_tenant_on_every_per_graph_route_sees_an_unknown_graph` (all 13 per-graph routes, replayed and newer feeder epochs, `tenant` selection refused, nothing applied, the owner's session neither fenced nor taken over), `a_feeder_session_is_bound_to_its_graph`; `tests/graphs_logs.rs` (refusals and changes logged without subject or tenant) |
| T7.9 | **Graph enumeration** across tenants: probing identifiers or listing to learn which graphs exist (I) | Lookups happen only in the resolved tenant's scope, on the resource, the per-graph data and the per-graph feeder routes alike; another tenant's, a deleting, an unknown and a malformed ID answer the same 404 `graph_not_found` with the same body; the role is checked before the lookup, so a 403 does not depend on existence; lists show the resolved tenant only; IDs are random UUID v4 | `tests/graphs.rs::tenants_are_isolated_and_enumeration_reveals_nothing`, `roles_are_checked_before_lookup`; `tests/graph_data.rs::request_checks_match_the_single_graph_routes` (identical 404 on every data route for unknown, malformed, `default` and deleted IDs); `tests/abuse.rs::another_tenant_on_every_per_graph_route_sees_an_unknown_graph` (another tenant's graph and an unknown ID answer byte-identical bodies on every data and feeder route); `knotrel-runtime` `tests/graph_records.rs::pages_are_scoped_ordered_and_complete` |
| T7.10 | **Graph exhaustion** by one tenant (or by an unauthenticated local client) creating graphs until memory runs out (D) | Per-tenant graph quota `KNOTREL_TENANT_MAX_GRAPHS` (default 16), which also counts the local tenant's graphs (only the default graph is exempt) and graphs still draining; idempotency keys bounded per tenant and in time; bodies at most 1 MiB. Records and metadata are bounded (16 entries, 4 KiB). On the per-graph data and feeder routes (new in 1.4), a tenant's jobs over all its graphs are bounded by `KNOTREL_TENANT_MAX_PENDING_JOBS` (503 `busy`, counted as `tenant_quota`) and `KNOTREL_TENANT_MAX_EXECUTING_JOBS`, and a worker panic fails only its graph (409 `graph_unavailable`; the default graph and other graphs keep serving). Untrusted exposure stays unsupported | `tests/graphs.rs::the_graph_quota_applies_to_the_local_tenant`; `knotrel-runtime` `tests/tenant_quotas.rs::only_the_default_graph_is_exempt`; `graphs.rs` unit test `idempotency_is_bounded_per_tenant_and_in_time`; `service::per_graph_tests` (tenant quota refusal, per-graph fail-stop) |
| T7.11 | **Identity forged through the console**: a client sends `X-Knotrel-Auth-*` values to the console, which relays them to Knotrel (S, E) | Relay off by default (`KNOTREL_CONSOLE_FORWARD_GATEWAY_IDENTITY`): a default console sends no identity header. With the relay on: condition 1 on the console location (the example's console location includes `identity-headers.conf`); condition 2 for the console listener (example: `KNOTREL_CONSOLE_LISTEN=127.0.0.1:8080` in the namespace shared only with the gateway). The console relays only Subject, Tenant and Roles and drops every other reserved header; it forwards only its allowlisted routes, so even a forged identity cannot reach feeder routes or graph changes through it. **Residual:** nginx joins a repeated header into one comma-separated value, so behind a gateway that appends instead of overwriting, Knotrel's duplicate refusal does not apply on the console path (condition 1 excludes it) | smoke-container: "identity: exactly Subject, Tenant and Roles forwarded; other X-Knotrel-Auth-* headers dropped"; smoke-container: "default console relays no identity"; gateway smoke test: "upstream gets the gateway's identity (forged client values)", "(duplicated client values)", "console: client identity headers overwritten", "console drops other reserved identity headers", "console not reachable from another container on the network" |
| T7.12 | **Repudiation**: no record of which identity changed the graph, claimed feeder progress or was refused (R) | Since 1.4: `KNOTREL_AUDIT=changes` writes one event per change-class request, allowed or refused (import and feeder progress included), and per refusal (401, 403, 429), with the verified actor, action, graph, outcome and status; a failed request whose method can write is recorded too, so another tenant's attempt on a per-graph route (404 before the mutation is parsed) is not lost; `all` adds reads. A 401 is never attributed to the subject the client claimed. Audit needs a verified identity. Log output, not tamper-evident: retention and integrity belong to the log pipeline | `tests/abuse_logs.rs::audit_events_record_verified_actors_and_never_leak_secrets` (allowed mutation, refused mutation, refused import, 401 without attribution, 429, level `all`, a per-graph mutation and another tenant's 404 attempt, no secret in any line); gateway smoke test "audit records the operator's mutation", "audit never names a forged subject" |
| T7.13 | **Rate-limiter state exhaustion**: many identities grow the limiter's table without bound, or crowd out other tenants (D) | At most 10 000 identities tracked; tracked identities keep their own budget and are never evicted while their bucket is not full; an entry is reclaimable once its bucket would be full again (lossless); a new identity at a full table gets 429 with `Retry-After` until an entry is reclaimable, refusals at a full table cost `O(1)`. **Residual:** the cap is global, so one tenant's many active identities can delay the first request of another tenant's new identity by at most `burst / rate` | `tests/abuse.rs::a_full_identity_table_serves_tracked_identities_and_refuses_new_ones` (10 000 identities); `abuse.rs` unit tests `a_full_table_keeps_serving_tracked_identities_and_refuses_new_ones` (saturation, recovery, tenants), `a_refused_new_identity_is_answered_without_a_sweep_until_the_floor` |
| T7.14 | **Unauthorized replacement or progress claims, and feeder failover**: a principal without the right role imports, sends events, declares a gap or barrier, renews or takes over the session; or a session survives a change of feeder identity and grants its new holder more than its roles (T, E) | Each feeder action needs its own role, checked before the body is read; owning a session grants no role (`feeder-control` takes over but cannot send data or import); a successor must be authorized for the graph's tenant and the action; after a takeover the old session or epoch is fenced (409) whoever presents it; an expired lease is refused under authentication too. Session state stays in the feeder protocol (T4.1). On the per-graph routes a session belongs to one graph: another graph's session ID is unknown there, and opening or taking over the same ID on another graph does not fence it; another tenant cannot reach, renew or take over it (404) | `tests/abuse.rs::unauthorized_replacement_is_refused_and_changes_nothing`, `unauthorized_progress_claims_are_refused_and_change_nothing`, `feeder_failover_across_identities_fences_the_old_session`, `a_successor_must_be_authorized_for_the_graphs_tenant`; `tests/abuse_lease.rs::an_expired_lease_is_refused_under_authentication`; `tests/abuse.rs::a_feeder_session_is_bound_to_its_graph`, `another_tenant_on_every_per_graph_route_sees_an_unknown_graph` |
| T7.15 | **Malformed inputs or oversized work from an authenticated principal**: authentication must not bypass or reorder the bounds of B1 (D, T) | The body limit, batch ceiling and per-tenant graph quota apply to authenticated tenant principals with a rate limit on; a seeded corpus of more than 2 000 malformed requests (truncated JSON, bytes that are not UTF-8, control characters, wrong or missing media types, 100 000-deep nesting, huge numbers, wrong types) on every JSON route, the same on the per-graph data and feeder routes, and malformed paths, parameters and graph IDs all get a 4xx error envelope with nothing applied and readiness unchanged; one rate-limit budget covers every graph of an identity | `tests/abuse.rs::resource_bounds_hold_with_authentication_and_rate_limits_on`, `malformed_inputs_are_refused_without_effect_on_every_route`, `malformed_inputs_on_the_per_graph_routes_change_nothing` (fixed seeds), `one_budget_covers_every_graph_and_per_graph_feeder_routes_are_exempt` |

### B3 — Console container

Validated by [`console/scripts/smoke-container.sh`](../console/scripts/smoke-container.sh),
run in the `console` workflow and before each console release
(`.github/workflows/console.yml`, `console-release.yml`), and by the console
unit and browser tests (`npm run check`, `npm run test:e2e`). The container's
forwarding rules are a security surface; changing them follows
[AGENTS.md](../AGENTS.md) (update `docs/console.md`, `console/deploy/nginx-gateway.conf`
and the smoke script together).

| ID | Threat | Mitigation | Validation |
| --- | --- | --- | --- |
| T3.1 | Console used as an open proxy to arbitrary upstreams (S, E) | Upstream fixed by `KNOTREL_CONSOLE_UPSTREAM`; credentials in it are refused; startup fails without it | smoke-container: "credentials in KNOTREL_CONSOLE_UPSTREAM accepted" / "missing KNOTREL_CONSOLE_UPSTREAM accepted" must fail |
| T3.2 | Feeder takeover through the console (E) | Route allowlist; feeder routes never forwarded | smoke-container: "feeder route hidden" (404), "unknown node subpath rejected", "non-numeric node path rejected", "method check" |
| T3.3 | DNS rebinding (S) | Only accepted `Host` names are served (421 otherwise) | smoke-container: "Host check" |
| T3.4 | Cross-site request forgery (T) | `Origin` must match; `Sec-Fetch-Site` must be `same-origin` or absent | smoke-container: "Origin check", "Sec-Fetch-Site check" |
| T3.5 | Script injection through server-provided text (T, E) | Server text is rendered as text; ESLint forbids `dangerouslySetInnerHTML` and `innerHTML`; strict CSP (`script-src 'self'`, `frame-ancestors 'none'`) | `npm run lint` (`console/eslint.config.js`); CSP headers in `console/container/knotrel/security-headers.conf` are **not asserted** by a test → N4 |
| T3.6 | Precision loss on IDs, revisions or counts leads to wrong mutations (T) | Lossless JSON parsing; IDs never converted to `number` | Console unit tests and smoke-container "API forwarding with exact IDs" (a full batch with ID `18446744073709551615`) |
| T3.7 | Credential forwarding to Knotrel (I) | No client header is forwarded except `Content-Type` and the three identity headers (`proxy_pass_request_headers off`), so `Cookie`, `Authorization` and forwarding headers never reach Knotrel; `Set-Cookie` hidden | Console container configuration; the identity allowlist is asserted (T3.11), the rest is not (low risk: Knotrel ignores and never logs headers) |
| T3.8 | Oversized requests through the console (D) | 64 KiB body limit (1 MiB for batches) | smoke-container: "body limit", "full batch accepted" |
| T3.9 | Static archive deployed with an unsafe hand-written gateway (S, E) | `console/deploy/nginx-gateway.conf` mirrors the container's allowlist (graph resources `GET` only), CSP and stripping (`proxy_pass_request_headers off`), sets the identity headers from its own authentication only, and states that TLS and access control are required | Packaged and checksummed by `package-static.mjs --verify`; **not syntax- or behavior-tested** → N4 |
| T3.10 | A console setting changes the server's behavior through a shared environment file, or a console deployment stops the server (T, D) | Console variables are named `KNOTREL_CONSOLE_*` (legacy `KNOTREL_UPSTREAM` and `KNOTREL_UPSTREAM_TIMEOUT` remain deprecated aliases for 1.x; an alias that disagrees with the new name refuses to start the console). The server reserves that namespace and the two legacy names as console-owned and **ignores them silently**: it reads no value from them, so a console variable cannot change server behavior, whatever its value (non-Unicode values included). Every other unknown `KNOTREL_*` name still fails server startup. Trust implication: the console namespace carries no server configuration; a setting meant for the server but spelled with the console prefix is ignored rather than refused | `configuration.rs` unit tests `console_variables_are_ignored`, `console_legacy_aliases_are_ignored` (near-miss names such as `KNOTREL_CONSOLE` and `KNOTREL_CONSOLEUPSTREAM` still fail), `non_unicode_console_values_are_ignored`; console side: `console/scripts/test-entrypoint.sh` (alias resolution) and the deprecated-alias cases in `smoke-container.sh` |
| T3.11 | Identity headers through the console (S, E; with `KNOTREL_AUTH=gateway-identity`) | Off by default: no `X-Knotrel-Auth-*` header reaches Knotrel (identity headers set empty, others dropped). With `KNOTREL_CONSOLE_FORWARD_GATEWAY_IDENTITY=on`, exactly `X-Knotrel-Auth-Subject`, `-Tenant` and `-Roles` are relayed; every other reserved header is dropped; the console never sets an identity. It relies on B7's conditions for the gateway in front of it (T7.11) | smoke-container, against a server with `KNOTREL_AUTH=gateway-identity`: 401 without identity, 200 with subject and roles, 403 when the roles lack `read`, graph list 403 without and 200 with a tenant, 200 with extra `X-Knotrel-Auth-Groups`/`-Debug` headers (Knotrel would answer 401 had they arrived); default console: 401 even with a complete identity, and a header-echo upstream receives no `X-Knotrel-Auth-*` header (forged and duplicated values included); relay on: the echo receives exactly Subject, Tenant and Roles |
| T3.12 | Graph resources changed or deleted through the console (T, E) | Only `GET /v1/graphs` and `GET /v1/graphs/{graph_id}` are forwarded; `POST`, `PATCH`, `DELETE` and paths below a graph are refused by the gateway | smoke-container: "graph resources: GET list and GET one forwarded; POST, PATCH, DELETE and subpaths refused" (the graph is read back unchanged) |

### B4 — Feeder routes

| ID | Threat | Mitigation | Validation |
| --- | --- | --- | --- |
| T4.1 | Stale feeder overwrites newer state after a takeover or lease expiry (T) | Session/epoch fencing, lease on the monotonic clock, instance ID on every request, `If-Match` replacement preconditions | `import.rs::test_3_exact_ownership_fencing_both_directions`, `test_9_session_takeover_and_lease_expiry_before_publication`, `test_14_strict_replacement_preconditions_negative_cases`; `events.rs::test_13_session_takeover_and_lease_expiry_before_execution`, `test_24_whole_request_fencing_rejections_apply_nothing`; `bootstrap.rs::test_14_session_retries_and_takeovers_cannot_bypass_synchronization_recovery`, `test_20_delayed_barrier_fenced_across_lease_expiry`; `e2e_rebuild.rs::test_15_lost_ack_combined_with_competing_ownership_takeover`; PostgreSQL integration tests (`postgres-feeder` workflow, PostgreSQL 15–19) |
| T4.2 | **Hostile client inside the boundary takes over the feeder session** (S, E) | **None in Knotrel by design**: fencing protects against stale feeders, not against a hostile client. Any client that can reach `/v1/feeder/session` (the instance ID is public through `GET /v1/info`) can take over. Mitigated only by the boundary: in E3 by a separate feeder credential at the gateway | Gateway smoke test T2.4; console smoke test T3.2 → G3 |
| T4.3 | Direct mutations bypass the source in source-managed mode (T) | Mutations refused with 409 `direct_mutation_disabled`; reads and inspection allowed | `batch.rs::test_05_source_managed_mode_rejects_mutating_batches_allows_query_only`; `inspection.rs::source_managed_reads_are_available_without_mutation` |
| T4.4 | Replayed or reordered events corrupt state (T) | Delivery sequence with predecessor check and bounded exact deduplication | `events.rs` and `bootstrap.rs` sequence tests; [integration contract §5–§7](integration-contract.md) |
| T4.5 | Feeder routes used in standalone mode (E) | 409 mode conflict | Gateway smoke test ("feeder credentials reach the feeder routes", 409 from Knotrel) |
| T4.6 | **Defect D1, found by the R3 soak: a feeder event with `delivery_sequence: 0` right after an import panics the graph worker** (D). After an import and before the first event of the generation is applied (`applied_delivery_sequence == 0`), `check_sequence` returns `DedupLookup::Future` for sequence 0 and the duplicate branch reaches `DedupLookup::Future => unreachable!()` in `crates/knotrel-server/src/service.rs`. By T1.15 the server then answers 503 `unavailable` to every request until it is restarted and rebuilt. Any client able to register a feeder session (in E3: any holder of the feeder credential) can make the server permanently unavailable with one request | **Fixed** in knotrel/knotrel#104 (merged on `main` as `0fe35f6`): sequence 0 is classified as evicted in every state and rejected with 409 `unverifiable_duplicate` without state mutation; no feeder input reaches an `unreachable!()` arm in `apply_events` | `events.rs::test_29` (sequence 0 after `create_only` and `replace` imports, server stays ready, later events accepted) and `soak.rs::regression_d1_sequence_zero_at_generation_start`; the soak sends sequence 0 in every state → N6 (closed) |

### B5 — PostgreSQL and the reference feeder

| ID | Threat | Mitigation | Validation |
| --- | --- | --- | --- |
| T5.1 | Over-privileged feeder role used to modify the source (E) | Role with `LOGIN REPLICATION` and `SELECT` on the two tables only ([`sql/roles.sql`](../integrations/postgres-feeder/sql/roles.sql)) | PostgreSQL integration tests run as an equivalent role created inline (`integrations/postgres-feeder/tests/common/mod.rs`; `postgres-feeder` workflow); `roles.sql` itself is not executed by a test |
| T5.2 | Password exposure on the command line or in images (I) | `KNOTREL_PG_PASSWORD_FILE` preferred; never a command-line argument; Compose secrets; generated secrets ignored by git | Code review of `integrations/postgres-feeder/src/config.rs`; no automated test; doc ([reference feeder](../integrations/postgres-feeder/README.md)) |
| T5.3 | WAL retention exhausts the source's disk (D) | `max_slot_wal_keep_size` required (unbounded retention refused unless explicitly allowed); slot checks and cleanup | `integrations/postgres-feeder/tests/history.rs::unbounded_retention_is_refused` and the other feeder integration tests |
| T5.4 | Eavesdropping on PostgreSQL traffic or the feeder's HTTP traffic (I, T) | **No TLS**: the feeder connects to PostgreSQL with TLS disabled and its HTTP client is built without TLS support; supported only on a trusted network | Open → N2 |
| T5.5 | A compromised container on the reference Compose network controls Knotrel (E) | The reference example is E2: every service on its private network is trusted, and only the console is published, on loopback | Doc only (`examples/postgres-feeder/compose.yaml` header) |

### B6 — Build and release

| ID | Threat | Mitigation | Validation |
| --- | --- | --- | --- |
| T6.1 | Vulnerable or malicious dependency (T, E) | Committed `Cargo.lock` and `package-lock.json`; exact npm versions; `cargo deny` (advisories; the feeder also licenses, bans, sources); `npm audit --audit-level=high` | `vulnerabilities` workflow (every push, PR and weekly); `postgres-feeder` workflow; `console` workflow |
| T6.2 | Compromised CI action (T) | Actions pinned by commit SHA; `permissions: contents: read` by default | Workflow files; reviewed, not tested |
| T6.3 | Tampered release artifacts (T) | `SHA256SUMS` over the whole bundle, build provenance receipts, signed tags, console archive reproducible on three platforms, SBOM workflow | `release` workflow (inventory and checksum validation), `console` workflow (`reproducibility` job), `sbom` workflow; the release binary's reproducibility is a separate rc gate (criterion 6) |
| T6.4 | Base image drift (T) | Container base images pinned by digest | Compose and Dockerfiles; reviewed, not tested |

## 6. Concrete security gaps from the readiness assessment

The four gaps listed in [v1.0 readiness](releases/v1.0-readiness.md#concrete-security-gaps-within-the-trust-model):

### G1 — Import memory amplification

**Status: mitigated and documented; sizing guide completed 2026-11-23 (O4).**

- Evidence: v0.6.0 replaced the import parse with a streaming parse; a
  100,000-node import peaked at 31–33 MiB (create) and 50 MiB (replace, old
  graph still live) against 111–130 MiB in v0.5.0
  ([deployment guide](deployment.md), resource bullets;
  [resource model](topology-lifecycle.md)). Only one import runs at a time and
  it is admitted before its body is read (`import.rs::test_1_…`). The deployment
  guide says to size memory for `old graph + import body + new graph`, as the
  gate requires.
- Remaining: a body that fails the streaming parse is parsed again by the former
  parser with the v0.5.0 working set (documented in the resource model), so a
  malformed 64 MiB import can still reach the old amplification once. Request
  bodies on the other routes are buffered before admission, bounded by
  `KNOTREL_MAX_CONNECTIONS × 1 MiB` (up to 1 GiB by default;
  [admission](http-api.md#admission-and-cancellation)); the deployment
  guide's memory sizing does not mention this term.
- **Done (documentation):** the memory sizing in
  [`docs/deployment.md`](deployment.md) now lists every term — steady graph,
  compaction, replace import, the import body reserved in full when declared
  (backlog DV4), the malformed-import second parse, and
  `KNOTREL_MAX_CONNECTIONS × 1 MiB` of buffered bodies (1 GiB by default) —
  with a worked example for a 512 MiB container that lowers
  `KNOTREL_MAX_CONNECTIONS` to 128. Optional code proposal, 1.x: drop the
  second parse for bodies above a size threshold.

### G2 — Lock-holding work per request

**Status: open (documented qualitatively, not measured).** Since 1.4 it is
the stated residual limit of the
[supported deployment for untrusted clients](deployment.md#supported-deployment-for-untrusted-clients):
the rate limit (T1.18) bounds how many requests an identity sends, not what
each one costs.

- Evidence: the costs are documented — a `connected` is an `O(V + E)` BFS,
  a batch has at most 1024 operations, query-only requests share the lock but
  delay mutations, feeder events and imports
  ([concurrency and order](http-api.md#concurrency-and-order)); compaction is an
  `O(V log V + E)` rebuild and catalog growth an `O(V)` rebuild under the lock
  ([topology lifecycle](topology-lifecycle.md)); a timed-out request does not
  stop its worker ([timeouts](http-api.md#timeouts-and-connection-bound)).
- Missing: the per-request **worst-case lock time** for the supported envelope
  (for example a 1024-`connected` batch and a compaction at the default limits
  of 100,000 nodes and 500,000 edges) and a decision on a configurable batch
  ceiling.
- **Proposed fix:** measure both as part of the declared supported envelope
  (criterion 4, rc) with declared criteria, publish them in
  `docs/http-api.md` and the deployment guide; propose an additive setting
  (for example `KNOTREL_MAX_BATCH_OPERATIONS`, default 1024, lower values
  allowed) as a maintainer decision. Both are server work outside this
  document.

### G3 — Feeder takeover is unauthenticated by design

**Status: met for documentation by this document (T4.2); mitigated in E3 and
validated.**

- Session fencing protects against stale feeders, not against a hostile
  client inside the boundary. Any client that can reach the feeder routes can
  take over (the instance ID is public). The deployment guide states that a
  second feeder takes over the session; this document states explicitly that
  this is not an authentication mechanism.
- Validation of the mitigation: in E3, feeder routes require a separate
  credential (gateway smoke test, T2.4); the console never forwards them
  (console smoke test, T3.2).
- **Proposed follow-up (documentation):** one sentence in
  [integration contract §4](integration-contract.md) and the
  [trust model](http-api.md#trust-model) linking here.
- **Since v1.3.0:** with `KNOTREL_AUTH=gateway-identity`
  the feeder routes need the `feeder-control`, `feeder-data` or `import`
  role in Knotrel itself (T7.4), in addition to the gateway's routing; without
  the extension the mitigation is unchanged.

### G4 — `SECURITY.md` is stale

**Status: closed. Document fixed (knotrel/knotrel#106); reporting channel
enabled by the maintainer and verified on 2026-11-23.**

- [`SECURITY.md`](../SECURITY.md) now lists the supported versions by policy
  (latest minor release line; 0.9.x today, 1.0.x after 1.0.0), names GitHub
  Private Vulnerability Reporting as the only channel (the unaddressed email
  option is removed), and links this document.
- **Maintainer decision (2026-11-22):** GitHub Private Vulnerability
  Reporting is the security channel, to be enabled and verified before the rc.
- **rc gate closed (2026-11-23):** it was disabled on `knotrel/knotrel`
  (GitHub API `"enabled": false` on 2026-11-22 and 2026-11-23). The maintainer
  enabled it on 2026-11-23. Verified the same day: `GET
  /repos/knotrel/knotrel/private-vulnerability-reporting` returns
  `{"enabled":true}`, and the public Security page (fetched without signing
  in) shows **Report a vulnerability**. The channel published in
  `SECURITY.md` works.

## 7. Further findings of this review

Found while mapping mitigations to validations. None changes server behavior
here; each is a proposal.

| ID | Finding | Severity within the trust model | Proposed fix |
| --- | --- | --- | --- |
| N1 | **DNS rebinding against a directly reachable listener (E1, E2).** Knotrel accepts any `Host`, so a web page in a browser that can reach the listener (on the same host as a loopback listener, or on the trusted network) can rebind its name to the listener's address and read and mutate the graph, including taking over the feeder session after reading the instance ID from `/v1/info`. The console container (T3.3) and the gateway check `Host` only for requests that pass through them; they do not protect a listener the browser can still reach directly. CSRF without rebinding is blocked by the JSON content-type check (T1.11) | Medium: E1 is the default exposure and trusts processes, not web pages | **Explicit residual risk for 1.0, not resolved** (section 8). Documented in the [trust model](http-api.md#trust-model), wording approved 2026-11-23: the protection requires that the listener is not reachable from any context where untrusted web content runs; using the console or a gateway is not by itself a mitigation. 1.x code proposal: an optional `Host` allowlist in the server (for example `KNOTREL_ALLOWED_HOSTS`, default loopback names and the bind address; 421 otherwise), additive, with a security test |
| N2 | **Reference feeder has no TLS** to PostgreSQL (`NoTls`, `TlsConfig::disabled()`) or to Knotrel (`reqwest` without a TLS feature), so it cannot be used through the gateway example and sends the PostgreSQL password and graph data in clear text | Low for the documented local reference setup; blocks E3 for the reference feeder | Code proposal for the feeder: `sslmode` (`require`/`verify-full`) with a CA file for PostgreSQL; a rustls feature and a credential file for the Knotrel URL; extend the gateway smoke test with the reference feeder |
| N3 | **Gateway example has no rate or connection limiting**, although the trust model lists rate limiting among the gateway's duties | Low (authenticated clients only) | Add `limit_req`/`limit_conn` per credential to `examples/gateway/nginx.conf` with a smoke-test check, or state the omission in the deployment guide |
| N4 | **Unvalidated security configuration:** `console/deploy/nginx-gateway.conf` (static archive) is packaged but never run or syntax-checked; the console container's CSP and `nosniff` headers are not asserted by `smoke-container.sh`; the absence of CORS headers on Knotrel is not asserted | Low | Add `nginx -t` and an allowlist check for the archive config in the `console` workflow; header assertions in `smoke-container.sh`; a CORS-preflight assertion in `security.rs` |
| N5 | **Trust-model wording is narrower than the 1.0 exposure:** `docs/http-api.md` said "a single trusted local client" while E2 and E3 are supported | Documentation | **Done:** the trust model lists E1–E3, states that every client that can reach the listener is trusted and that web pages are not, and gives the DNS-rebinding condition (N1) |
| N6 | **Defect D1 (T4.6), found by the R3 soak:** a feeder event with `delivery_sequence: 0` before the first event of a generation panics the graph worker and leaves the server permanently unavailable | High for availability: one request from a registered feeder; in E3 limited to feeder-credential holders | **Closed:** fixed in knotrel/knotrel#104 with regression tests that pass in CI. To list in the rc release notes |
| N7 | **Fail-stop amplifies every reachable panic (T1.15).** Fail-stop itself is intended, but nothing shows that request input cannot reach a panic; D1 shows it can | Medium: depends on finding such inputs; D1 is one | Audit of panic sites on request and worker paths (replace input-reachable ones with request errors); a property or fuzz test sending arbitrary feeder envelopes and operations in every synchronization state and asserting no `unavailable`; keep the soak's reference-model check. Optional maintainer decision: let a successful replace import clear the failed state instead of requiring a restart (behavior change, needs its own review) |

## 8. Residual risks accepted by the trust model

- Any client inside the boundary has full read access and, per mode, write and
  feeder access (no per-client authorization in Knotrel), unless the opt-in
  gateway-verified identity is enabled (B7, new in 1.3); that mode in turn
  relies on its two trust conditions.
- CPU per request is not bounded beyond the batch ceiling, graph limits and
  admission; a timed-out request keeps its worker; there are no write
  timeouts or slow-reader protection ([non-guarantees](http-api.md#non-guarantees)).
- A worker panic is fail-stop: the server stays unavailable until restarted
  and rebuilt (T1.15); this is accepted, input-reachable panics are not (N7).
- Process RSS has no hard bound (allocator retention); a container memory
  limit is the operator's control.
- The graph and its synchronization state are lost on restart; integrity after
  a restart depends on a rebuild from the authoritative source.
- Feeder session takeover is not authenticated (G3, T4.2); it is mitigated
  only by the boundary (a separate feeder credential at the gateway in E3).
- **DNS rebinding (O1, N1) is an explicit residual risk, not resolved.**
  Knotrel does not validate `Host`, so untrusted web content in a browser that
  can reach the listener can read and mutate the graph and take over the
  feeder session. The console container and the gateway do not protect a
  listener the browser can reach directly. The only protection in 1.0 is
  deployment: the listener is not reachable from any context where untrusted
  web content runs.

## 9. Maintenance

Update this document with any change to: routes, modes or the trust model;
the console's forwarding rules; the gateway example; resource bounds; the
reference feeder's connections; the release pipeline; cluster mode's
listeners, control-plane access, hints and deployment conditions. Each new mitigation names
its validation; a mitigation without one is listed as "doc only" or as a gap.

## 10. Maintainer acceptance (2026-11-23)

Recorded from the maintainer's decision; it changes no code.

**R1–R6 accepted** as the architectural limits of 1.0, **within the declared
deployment perimeter** (E1–E3, section 1). R1–R5 are the five limits of
section 8; R6 is the unauthenticated feeder takeover (G3). This acceptance
**does not cover concrete vulnerabilities reachable from input**: a panic, a
bypass of a documented bound or any other input-reachable defect is a defect
to fix, not an accepted risk (as D1 was, T4.6).

| ID | Item | Disposition | Explicit limitation | Tracked activity |
| --- | --- | --- | --- | --- |
| O1 | DNS rebinding (N1, T1.12) | **Explicit residual risk, not resolved.** The earlier wording was not accepted; the revised wording in the [trust model](http-api.md#trust-model) and in N1 was approved on 2026-11-23: the protection requires that the listener is not reachable from any context where untrusted web content runs, or that the backend validates `Host` itself, which Knotrel 1.0 does not. The console and the gateway do not protect a listener directly reachable from the browser | A browser that can reach the listener is an open exposure in 1.0 | Backlog TM-O1: 1.x optional `Host` allowlist in the server |
| O2 | No audit of input-reachable panics (N7, T1.15) | Deferred to 1.x with a tracked activity | **The soak does not replace an audit**: it shows the absence of panics only for the inputs it generates | Backlog TM-O2: panic-site audit of request and worker paths, property or fuzz test of feeder envelopes in every synchronization state |
| O3 | Lock-holding work per request not measured (G2) | Deferred to 1.x with a tracked activity | **The request timeout does not bound the work that continues in the worker**: a timed-out request keeps its worker and the graph lock until the job ends | Backlog TM-O3: measure the worst-case lock time in the supported envelope; decide on a configurable batch ceiling |
| O4 | Memory sizing term missing (G1) | **Done** (section 6, G1): sizing guide completed in `docs/deployment.md` | Figures are one graph shape and an upper-bound sum, not a guarantee | — |
| O5 | Reference feeder without TLS (N2) | Deferred to 1.x with a tracked activity | The reference feeder is supported only on a trusted network and cannot be used through the gateway (E3) | Backlog TM-O5: `sslmode` and CA file for PostgreSQL, rustls and a credential file for Knotrel, gateway smoke test with the feeder |
| O6 | Gateway example without rate or connection limits; unvalidated security configuration (N3, N4) | Deferred to 1.x with a tracked activity | The example is not a production gateway; the static-archive nginx configuration, the console's CSP and `nosniff` headers and the absence of CORS headers on Knotrel are not asserted by tests | Backlog TM-O6: `limit_req`/`limit_conn` in the example with a smoke check; `nginx -t` of the archive configuration; header and CORS-preflight assertions |
| O7 | Private Vulnerability Reporting disabled (G4) | **rc gate closed**: enabled by the maintainer and verified on 2026-11-23 (API `"enabled": true`; **Report a vulnerability** on the public Security page) | — | Backlog TM-O7: verify after activation (`"enabled": true` from the API and **Report a vulnerability** on the Security tab) |

## 11. Cluster mode (experimental, new in 1.5)

Added on 2026-12-07 for cluster mode
([ADR 0024](architecture/0024-whole-graph-distribution.md) to
[ADR 0032](architecture/0032-cluster-code-in-the-published-binary.md),
[#161](https://github.com/knotrel/knotrel/issues/161)). Cluster mode is off by
default (`KNOTREL_CLUSTER=false`): without it the server opens no connection
to etcd and binds no internal listener, and sections 1 to 10 apply unchanged.
How to deploy it is in the
[cluster deployment guide](cluster-deployment.md).

### Scope and exposure

A cluster is a set of nodes, each a `knotrel-server` process with its own
data directory, that share an etcd cluster. Each created graph has one owner
node at a time; nodes never forward requests, and a node that does not own a
graph answers 421 `graph_not_owned` with the owner's client URL (an owner
hint). The client listener of every node keeps exposures E1 to E3; E4 stays
unsupported. A cluster deployment is supported only under the five conditions
of [ADR 0029](architecture/0029-migration-transport-trust-boundary.md):
reachability of the internal listener by cluster nodes only, peer
authentication, confidentiality and integrity between nodes, a protected
control plane, and bounded clock rates. A deployment that does not meet them
is unsupported, like E4.

### Assets added by cluster mode

| ID | Asset | Why it matters |
| --- | --- | --- |
| A7 | **Ownership**: the catalog entry, owner and epoch of each created graph, and each node's lease and claims | Two nodes serving one graph would lose confirmed writes or give diverging answers |
| A8 | **Graph data in transit**: checkpoints, log records and snapshots of a moving graph | The full content of a graph crosses the network during a move |
| A9 | **The cluster catalog in etcd**: graph records, tenant counts, creation keys, reservations, node registrations and client URLs | Every node trusts it for routing, quotas and deletion |
| A10 | **Transfer tokens**: a random 256-bit secret per move | Together with the move's epoch and destination, it is the only credential the internal listener checks with `KNOTREL_CLUSTER_INTERNAL_TLS=off`; with `mutual` it is a second factor next to the destination's certificate |
| A11 | **etcd client credentials**: each node's client key and certificate, and with etcd authentication (new in 1.8) its etcd password file and token | Without etcd authentication, whoever holds an accepted certificate can read and write the whole catalog. With it, the certificate alone grants nothing but lease keep-alives; the password or a current token grants that node's roles: read the catalog, write everything but other nodes' registrations and the operator records |
| A12 | **Internal certificates** (new in 1.8): each node's internal TLS key and certificate, and the internal CA that signs them | With `KNOTREL_CLUSTER_INTERNAL_TLS=mutual`, a node's key is what lets it act as that node on the internal listener, as client and as server, for as long as a live registration names its host; a CA that issues a node's host to another party lets that party act as the node ([ADR 0033](architecture/0033-node-identity-and-certificate-binding.md)) |

### Actors added by cluster mode

| Actor | Trust | Normal capabilities |
| --- | --- | --- |
| **Cluster node** | Trusted component, authenticated to etcd by its client certificate and to other nodes by the infrastructure (conditions 2 and 3) | Serves the graphs it owns; reads and writes the catalog; copies moving graphs over the internal listener |
| **etcd cluster** | Trusted authority for ownership and the catalog | Stores the catalog, grants and expires leases, orders every ownership change |
| **Compromised node**: a node whose process, host or etcd credentials an attacker controls | Inside the boundary, considered for blast radius | Anything its etcd certificate and network position allow |

### Trust boundaries

| ID | Boundary | Crossing | Controls |
| --- | --- | --- | --- |
| B8 | **Internal listener** (`KNOTREL_CLUSTER_INTERNAL_LISTEN`) | Node → node: the data of planned moves; plain HTTP with `KNOTREL_CLUSTER_INTERNAL_TLS=off`, TLS 1.3 with client certificates with `mutual` (new in 1.8) | Separate socket that serves no client route and is never named in a hint or in `GET /v1/info`; each request must present the move's epoch, destination and transfer token, checked against the catalog before anything is read; format checksums. With `off`, conditions 1 to 3 in the infrastructure. With `mutual`, condition 1 in the infrastructure, and Knotrel authenticates both ends against their live registrations and encrypts the channel ([ADR 0034](architecture/0034-internal-listener-mutual-tls.md)) |
| B9 | **etcd** | Node → etcd, `/v3` JSON API over TLS | TLS 1.2/1.3 with a client certificate per node, `https://` endpoints only; leases, compare-and-set transactions on revisions; condition 4 in the infrastructure. Optional etcd authentication (new in 1.8, `KNOTREL_CLUSTER_ETCD_AUTH`): one etcd user per node with a password file, a token on every request, and roles that keep node registrations and operator records (`/knotrel/admin/`) apart ([ADR 0035](architecture/0035-per-node-etcd-authentication.md)) |
| B10 | **Owner hints** | Node → client: 421 with an owner URL; client → another node | Hints only after authentication, the role check and the tenant-scoped lookup; the URL is the owner's configured client URL, read from its registration, never from a request; clients follow at most three hints with stop rules |

### Threats and mitigations

| ID | Threat (STRIDE) | Mitigation | Validation |
| --- | --- | --- | --- |
| T8.1 | **Unauthorized peer on the internal listener** reads a graph's checkpoint, log or snapshot, or triggers a cutover (I, T, D) | Condition 1 (only nodes reach the listener). With `off`, condition 2 (peer authentication) in the infrastructure. With `mutual` (new in 1.8), a connection without a client certificate signed by the internal CA fails its handshake, and every request's certificate must identify the destination it names: valid for the host of that node's live registration, no wildcard, valid for no other live registration's host (ADR 0033 decision 3); anything else answers 403 `transfer_refused` before the graph is read and writes the audit event `internal_peer_refused`. In both modes: every request must name a move recorded in the catalog for that graph, with its epoch, destination and token; anything else answers 403 `transfer_refused` before the graph is read; the listener exists only in cluster mode | `listener_tests.rs::requests_must_present_the_migration`, `a_server_without_cluster_mode_has_no_transfers`; `transfer_tests.rs::the_source_refuses_requests_that_do_not_match_the_migration`; `knotrel-cluster` `memory/tests.rs::transfers_are_accepted_only_for_the_open_migration_its_destination_epoch_and_token`; with `mutual`: `mtls_tests.rs::the_listener_serves_only_the_destination_it_names`, `revocation_outcomes_reach_the_internal_listener`, `identity.rs` tests; condition 1, and condition 2 with `off`: doc only |
| T8.2 | **Eavesdropping or tampering between nodes**: with `off`, graph data and the transfer token travel in clear HTTP (I, T) | With `off`, condition 3 (mesh mutual TLS or an encrypted overlay). With `mutual` (new in 1.8), TLS 1.3 only with the AEAD suites of rustls's `ring` provider, no early data, and no plain-HTTP fallback on either side: a `mutual` node never connects to an `http://` internal URL and never accepts a plain connection, and a move between nodes with different settings is refused before it is recorded. In both modes: the checksums of the checkpoint, snapshot and log formats detect accidental corruption; the destination verifies the final position before the commit | Storage format checksum tests (`knotrel-storage` `format.rs`, `wal/segment.rs::cut_or_damaged_frames_are_torn`, `structurally_invalid_bodies_are_corrupt`); `transfer_tests.rs::a_final_position_the_source_never_reached_is_refused`; with `mutual`: `mtls_tests.rs::a_planned_move_runs_over_mutual_tls`, `the_client_talks_only_to_the_node_it_means`, `moves_between_nodes_with_different_settings_are_refused`, `mutual_tls_is_checked_at_startup`; condition 3 with `off`: doc only |
| T8.3 | **Token disclosure** through logs or error bodies (I) | The token is 256 random bits, kept in etcd; its `Debug` form is redacted, and a refusal names a missing or invalid header, never its value | `knotrel-cluster` `tests.rs::tokens_round_trip_through_hex_and_stay_redacted` |
| T8.4 | **Two owners**: a paused, partitioned or restarted node keeps serving a graph that another node now owns (T) | Every claim creates a new epoch and requires that no earlier claim remains; claims are bound to the node lease; a node serves only while it holds the claim and its local lease deadline (time the renewal was sent + 10 s − 1 s drift margin) has not passed, checked at admission, under the write lock and before every answer; a change applied when the deadline passes before its answer answers 503 `commit_unconfirmed`; a returning node whose copy the catalog no longer names at its epoch quarantines it; commit and abort of a move exclude each other | `knotrel-runtime` `fence.rs::a_deadline_passing_before_the_lock_applies_nothing`, `a_read_whose_deadline_passes_is_not_served`, `a_write_synced_before_the_deadline_and_answered_after_it_is_unconfirmed`; `cluster.rs::a_lost_lease_stops_serving_with_no_effect`, `a_deadline_passing_during_a_request_has_no_confirmed_effect`; `knotrel-cluster` `memory/tests.rs::a_claim_while_an_old_claim_lives_is_refused_even_for_the_same_node`, `a_late_commit_after_an_abort_and_a_new_move_is_refused`; `adoption_tests.rs::a_recorded_epoch_is_claimed_or_refused_by_the_catalog`; condition 5 (clock rate): doc only |
| T8.5 | **A no-effect answer that did apply**: a client resends a write after 421 or 503 and it applies twice (T) | 421 `graph_not_owned`, 503 `graph_moving` and 503 `graph_owner_unavailable` are given only before admission or under the write lock before anything is applied; a possible commit answers 503 `commit_unconfirmed` (unknown outcome); the idempotency window of a durable graph moves with it | `node_tests/contract.rs::a_no_effect_answer_changes_nothing_on_any_node`, `a_retry_with_the_same_key_settles_an_unconfirmed_commit` |
| T8.6 | **Hint as an existence oracle**: a principal learns that a graph of another tenant exists, or where it lives (I) | The hint comes after authentication, the role check and the lookup in the caller's tenant scope; a graph outside it answers 404 `graph_not_found` on every node; an unknown graph answers 404 on every node | `cluster.rs::requests_for_graphs_not_served_here_are_answered_from_the_catalog` (unknown graph); `node_tests/tenant_scope.rs::another_tenants_graph_is_not_found_on_every_node_for_every_route` (another tenant's graph, every per-graph route, owner and other nodes; C1, resolved) |
| T8.7 | **Hint redirection**: a client is sent to an endpoint that is not a cluster node and hands it its request and credentials (S, I) | The hint URL is the owner's `KNOTREL_CLUSTER_ADVERTISE_URL`, validated at startup (origin only, no user information, path, query or fragment), stored under the owner's registration and never taken from a request; the internal listener is never named. Clients accept only known node origins and never follow `https://` to `http://` ([following owner hints](cluster-deployment.md#following-owner-hints)) | `configuration.rs::advertised_and_etcd_origins_are_parsed_strictly`; `node_tests/contract.rs::a_client_following_the_owner_hint_reaches_the_owner`; client-side allowlist: doc only |
| T8.8 | **Hint loops** between nodes with diverging views of the catalog (D) | Clients follow at most three hints and stop on a hint that names the node that gave it, or the same node as the previous hint with an epoch not higher | Doc only (client rule) |
| T8.9 | **Unauthorized access to etcd**: a client without an accepted certificate reads or rewrites the catalog (S, T, I) | etcd endpoints must be `https://`; Knotrel presents a client certificate and verifies etcd's server certificate against `KNOTREL_CLUSTER_ETCD_CA_FILE`; etcd is dedicated, runs with `--client-cert-auth`, and its client CA signs only Knotrel node certificates (condition 4, as amended on 2026-12-07). With etcd authentication (new in 1.8) a certificate is no longer enough: each request also needs the node's token, obtained with its password | `knotrel-cluster` `etcd/transport.rs::endpoints_need_https_a_host_and_a_port`; `scripts/start-test-etcd.sh` asserts that etcd refuses a request without a client certificate (`cluster-etcd.yml`); `tests/etcd_auth.rs` (etcd authentication against etcd 3.5 and 3.6); certificate issuance: doc only |
| T8.10 | **Compromised node** (E, T, I, D) | Without etcd authentication, none beyond the boundary: a node's etcd certificate grants read and write access to the whole catalog (C2), so a compromised node can rewrite owners and epochs, read every transfer token and request any moving graph's data, delete catalog entries, and point hints at any URL it registers. With etcd authentication (new in 1.8) it can no longer register as another node, revoke another node's lease, or write operator records (T8.18), and the operator can revoke it alone ([revoking a node](cluster-deployment.md#revoking-a-node)); on layout 1 it can still do everything else listed here (T8.19). On [control-plane layout 2](cluster-deployment.md#control-plane-layout-2) (experimental, new in 1.8, [ADR 0037](architecture/0037-per-node-write-isolation.md)) it writes only its own keys: it cannot change the owner, epoch, entry, claim or move of a graph it does not own, nor make itself a move destination or an adoption candidate, and the operator excludes it with `knotrel-server cluster exclude` ([excluding a node](cluster-deployment.md#excluding-a-node)); the residuals are in T8.19. It cannot read graphs other nodes own outside a move | `knotrel-cluster` `tests/etcd_auth.rs::per_node_roles_allow_every_node_operation_and_isolate_registrations`, `revoking_a_node_refuses_its_writes_and_root_ends_its_lease`; layout 2: the model gate of #409 ([evidence](design/layout2-model-gate.md)) and `etcd/layout2/tests.rs::lifecycle_handover_and_isolation`, `exclusion_then_adoption`, `the_write_role_check_finds_a_revoked_role_and_writes_nothing`; otherwise doc only; blast radius is the cluster on layout 1 |
| T8.11 | **Compromised, replaced or rolled-back etcd** (T, D) | A node records etcd's cluster ID in its data directory at its first join, and refuses to start or join when its endpoints reach another cluster (a wrong endpoint, a rebuilt or wiped etcd), so it never claims, adopts or deletes against another cluster's catalog. Within its own cluster a node trusts the catalog it reads, but never deletes data because an entry is missing: a copy the catalog no longer lists, gives to another node or records under another epoch is quarantined, kept on disk and never served (C3, resolved). Only a deletion recorded in the catalog deletes a local copy, so a compromised etcd can still delete data by recording deletions, and a restored snapshot, which may keep its cluster ID, rolls back ownership. Never start nodes on a restored etcd ([cluster deployment guide](cluster-deployment.md#etcd)). A data directory moves to another etcd cluster only by the operator's rebuild (new in 1.9, [ADR 0053](architecture/0053-rebuilding-the-catalog-and-releasing-copies.md)): `cluster rebuild-catalog` writes only to an empty etcd, from every node's inventory, and chooses a copy by itself only when no other can be newer; `cluster repin` refuses another cluster, an unfinished rebuild, and a directory that changed since its inventory. **Residual:** an inventory is believed as the node wrote it, its checksum protects against damage and not against forgery, so a compromised node can claim any graph; the operator leaves such a node out. The release of a quarantined copy (new in 1.9, `cluster-admin` only, audited as `copy_release`) never brings back an old identifier: it makes a new graph, so old content cannot replace a newer owner's or a deleted graph. It can make the content of a deleted graph readable again to its own tenant; delete the quarantined copy to rule that out | `adoption_tests.rs::a_node_never_joins_another_etcd_cluster`, `only_a_deletion_record_deletes_a_local_copy`, `a_copy_the_catalog_gave_away_is_quarantined_for_good`, `the_startup_check_records_the_cluster_or_waits_for_it`, `a_cluster_id_that_cannot_be_recorded_stops_the_node`; the rebuild: `knotrel-cluster` `rebuild_tests.rs` (the choice of copy, 100,000 random histories), `etcd/layout2/tests/upgrade/rebuild.rs` (interruption before every write, every refusal), `layout2_etcd_tests.rs::layout2_a_lost_etcd_is_rebuilt_from_the_nodes_inventories`, `cluster/rebuild/tests.rs`; the release: `cluster/copies/release_tests.rs`; compromised etcd or node: doc only |
| T8.12 | **Loss of etcd** makes every created graph unavailable (D) | Each node stops serving its created graphs once its lease deadline passes and answers 503 `graph_owner_unavailable`, with nothing applied; the default graph keeps serving; nodes claim their graphs again when etcd returns. Run three or five etcd members | `cluster.rs::a_lost_lease_stops_serving_with_no_effect`; etcd availability: doc only |
| T8.13 | **Cluster code reachable without cluster mode** (E, D) | Without `KNOTREL_CLUSTER=true` every `KNOTREL_CLUSTER_*` variable fails startup, no etcd connection is opened and no internal listener is bound | `configuration.rs::cluster_settings_are_refused_without_cluster_mode`; `published_binary.rs::the_published_binary_serves_without_etcd`; `listener_tests.rs::a_server_without_cluster_mode_has_no_transfers` |
| T8.15 | **Impersonating a node on the internal listener with a certificate**: a certificate for several nodes, a wildcard certificate, a common-name-only certificate, another node's certificate, an expired or untrusted one, or one for a host that two registrations name, used to act as a node as client or as server (S, I) | With `mutual`: the binding rule of ADR 0033 decision 3, checked by both sides on every request; startup refuses a node's own certificate that has a wildcard, lacks a key usage or is not valid for its own host; when two live registrations name one host, the older keeps it and the newer is refused. The rule is only as strong as the registrations, so `mutual` requires etcd authentication (T8.18). Closed only by the PKI: a CA that issues a node's host to another party, and IP address reuse (the deployment condition that the internal CA signs only Knotrel node certificates) | `identity.rs` tests (the ADR 0033 table, the older registration keeps a shared host); `mtls_tests.rs::the_listener_serves_only_the_destination_it_names`, `the_client_talks_only_to_the_node_it_means`; `tls.rs::startup_refuses_a_certificate_that_breaks_the_issuance_rules`; the PKI: doc only |
| T8.16 | **etcd authentication turned off unexpectedly**, by an operator mistake or by someone holding etcd's root credentials, silently drops every authorization check (S, T, E) | A node in `password` mode, or in `transition` mode once it has signed in, sends a request without a token every 5 seconds; an answer means authentication is off. Unless the last rollback record it read while authentication was on says `rollback` (only root can write `/knotrel/admin/`), it stops serving and writing to etcd at once, its lease keep-alives included, reports `/ready` 503 `unavailable`, logs an error and the audit event `etcd_auth_disabled`, within 10 seconds of etcd's change while etcd is reachable; it joins again through the normal claim path once authentication is on. A `password` node refuses to start with authentication off. A record found while authentication is off is never trusted | `cluster/node_tests/auth.rs::an_unexpected_disable_stops_the_node_within_the_bound_at_every_phase` (every phase of the check interval, controlled clock), `a_rollback_record_read_while_on_lets_the_node_continue`, `the_node_joins_again_through_the_claim_path_once_authentication_is_on`, `a_password_node_refuses_to_start_with_authentication_off`; `cluster/etcd_auth_tests.rs` (20 disables at random offsets against etcd, limit 11 s); `knotrel-cluster` `tests/etcd_auth.rs::a_rolling_enablement_moves_nodes_from_none_through_transition_to_password` |
| T8.17 | **A revoked or rotated certificate stays usable** after a node is revoked or its certificate renewed (S, I) | No certificate revocation list (ADR 0033 decision 6): a node is accepted only while a live registration names its host, re-checked on every request, also on an open connection, so a revoked lease or a deleted registration refuses the node at its next request. Each connection carries one request, at most 30 seconds. Certificate files are re-read every 30 seconds; files that do not load keep the previous ones, log a warning and count in `knotrel_cluster_internal_tls_reloads_total{result="failure"}`. Residual: a node that only lost its lease registers again while its etcd user exists, and is accepted again (the "stop service" outcome is temporary by design); a stolen key works for as long as its node is registered and the certificate is valid. The time from revocation to the last answer is not measured end to end against etcd | `mtls_tests.rs::revocation_outcomes_reach_the_internal_listener`, `a_rotated_certificate_applies_to_new_connections`; `tls.rs::a_reload_applies_what_loads_and_keeps_the_rest`; end-to-end revocation time against etcd: not measured |
| T8.18 | **A node acting as another in the control plane**: registering in its place, so that hints and transfers name the impostor, or revoking its lease to end its membership and claims (S, D) | With etcd authentication, each node's user can write only its own registration (`knotrel-node-<id>`); etcd checks every operation of a transaction, the branch it does not execute included, and revoking a lease needs write access to every key attached to it. No node can write `/knotrel/admin/` | `knotrel-cluster` `tests/etcd_auth.rs::per_node_roles_allow_every_node_operation_and_isolate_registrations` (every node operation runs under these roles; registering as another node and revoking its lease are refused) |
| T8.19 | **What per-node roles do not cover** (T, D; residual) | On layout 1, every node can write the claims, catalog entries, moves and transfer tokens of any graph. On layout 2 (new in 1.8) it cannot, and what remains is listed in [ADR 0037](architecture/0037-per-node-write-isolation.md) decision 6 and [ADR 0045](architecture/0045-signed-handover-receipts.md) decision 8: for the graphs it owns, the node still decides their content and can make them contested by signing two receipts at one epoch; it reads every key; it can bind its own keys to another node's lease only while that lease has no key attached, because etcd refuses a put with a lease unless the writer may write every key already attached to it (a node's lease holds its registration from the start, so in practice only a lease between its grant and its first write is exposed; a bound key makes that node's graceful revocation fall back to expiry); and it can fill etcd's storage quota under its own prefix (watch etcd's quota alarm). On both layouts etcd does not authorize lease keep-alives, so a compromised node can keep any lease alive, which delays expiry and failover but never creates a second owner. Only root revoking the lease ends it ([revoking a node](cluster-deployment.md#revoking-a-node)). Control-plane audit events (`knotrel::audit::cluster`) record what honest nodes do, not what a compromised node does | `knotrel-cluster` `tests/etcd_auth.rs::revoking_a_node_refuses_its_writes_and_root_ends_its_lease` (keep-alives of a revoked node succeed until root revokes the lease). Binding to a lease that already holds keys was refused with `permission denied` on etcd 3.5.21 and 3.6.5 (the node's user put a key under its own prefix with a serving node's lease, which held that node's keys), in the development checks of the [layout 2 qualification](https://github.com/knotrel/knotrel-benchmarks/blob/6d3f404bbebd19cd16a432e5652361caffbda596/results/v1.8.0-layout2-qualification/TOOLS.md#l5-a-compromised-nodes-credentials) tools; a lease with no key attached was not tested. Otherwise doc only |
| T8.22 | **The steps a layout-2 source writes for its destination** (`POST /internal/v1/transfers/{graph_id}/begin`, `commit`, `abort`, `clear`; new in 1.8, layout 2 only), used by a party that is not the move's destination (S, T, I, D) | `begin` opens a migration record only for a **pending move request the source recorded as the graph's owner** that names the destination the request claims, at the current epoch; a node cannot make itself a destination, and a withdrawn request opens nothing. `commit` and `abort` are written only for the **open migration's token**, so a late or replayed step of an older move, even between the same two nodes at the same epoch, is refused; a different token never replaces an open record. `clear` removes only a record whose move ended (aborted, or committed and claimed by the destination). With `mutual`, the client certificate must identify the destination the request names, as on every transfer route (T8.1). **Each step carries the destination's signature** (new in 1.8, [ADR 0052](architecture/0052-signed-transfer-steps-on-layout-2.md)): the destination signs the step, the layout identifier, the graph, the epoch, the source, the destination, a digest of the token and a revision (for `begin`, the pending move request's; otherwise the record's the step expects) with its node signing key, under a domain of its own, so a handover receipt never passes for a step. Before it reads the graph or writes anything for the step, the source reads the destination's key record from etcd at its current revision (so a revoked key is refused from the next step on) and accepts only an active key of that destination; a missing, malformed or wrong signature, another node's key, a retired or revoked key, or a signature of another step, move, token or revision is refused (403 `transfer_refused`), and a source that cannot read etcd refuses (503 `transfer_unavailable`), never skipping the check. This applies in both TLS modes. So with `off` a party that reaches the listener, **a cluster node with stolen etcd credentials included** (condition 2 authenticates a cluster node, not which one), can no longer open, commit or abort a move as the named destination without that destination's signing key. Replays: a repeated `commit`, `abort` or `clear` answers the same move's outcome and is refused for any other move; a repeated `begin` answers the open record; a captured `begin` never answers a later request of the same move (the signature names the request); and the source records each `begin` in memory before its write (a connection closed during the write counts as written) and refuses a repeated `begin` of the same request and token once its move ended (409 `migration_aborted`), so a replay after an abort whose outcome the destination did not learn opens nothing either. The one gap: a source restarted between such an abort and the destination's failure of the request has forgotten the `begin`, and a replay then reopens the move with the old token; the destination's own `begin` is refused and it cannot abort that record (the token differs), so the record ends when the token holder's cutover runs out or the source restarts again. This needs a captured request, which with `off` means reading the internal traffic (condition 3) and with `mutual` is impossible. **What remains with `off`:** the `cutover` route and the transfer routes (checkpoint, records, image) still rely on the token alone, as on layout 1. After `begin` the token is in the source's migration record, which every node can read, so a node with stolen etcd credentials can still read the graph and suspend its writes for up to the cutover bound each time it triggers a cutover, though not commit, abort or open a move. Run layout 2 with `mutual` to exclude that too | `layout2_etcd_tests.rs::layout2_the_source_writes_each_step_for_its_requested_destination_only` (no request, a withdrawn request, a wrong epoch or token, a stale revision, a late commit after the source's own abort, an older move's token against a newer move, steps repeated after lost answers), `layout2_moves_with_mutual_tls_complete_and_mixed_ones_are_refused`; `listener_tests.rs::on_layout_1_the_source_writes_no_step_for_its_destination`; `via_source_tests.rs::the_debug_form_never_shows_the_token`, `a_step_that_cannot_be_signed_is_not_sent`; signatures: `layout2_a_step_without_the_destinations_signature_writes_nothing` (missing, damaged, another node's, another step's, another revision's, a begin not signed for its request; the captured begin replayed after the abort while the request is pending, after its failure, and against the same move requested again, when the real destination's new begin succeeds), `layout2_a_begin_dropped_during_its_write_is_not_replayed`, `listener_tests.rs::a_begin_is_recorded_before_its_write_and_a_dropped_one_counts_as_written`, `knotrel-cluster` `etcd/layout2/tests.rs::signed_transfer_steps_need_the_destinations_active_key` (rotation, retirement, revocation, an unreadable store), `transfer_step.rs` tests (every field signed, domains apart); condition 2 with `off`: doc only |
| T8.23 | **A node's signing key exposed, or retired too early** (layout 2, new in 1.8): someone holding the key signs handovers the node never made, to take or contest a graph; or a key retired while a handover it signed is untaken leaves that move unable to complete (S, T, D) | Keys are registered, retired and revoked only by the operator (`cluster provision`, `retire-key`, `revoke-key`; [cluster operations](cluster-operations.md#rotating-a-nodes-signing-key)). `retire-key` refuses while a handover signed with the key is untaken, checking and writing in one etcd transaction that compares the key record and the node's graph records ([ADR 0047](architecture/0047-operator-records-by-epoch.md) decision 8). `revoke-key` judges every graph in the view after the revocation, where only the receipts of the holders the operator confirms count: a forged record, never confirmed, stops counting, so a graph taken or contested with the key returns to its confirmed holder by an anchor. It refuses while the current holder of a graph a receipt under the key justifies is neither confirmed nor stopped; a stopped holder counts only after the exclusion wait has passed since its role and leases were seen gone. Confirmations are judged again on every read and each anchor's transaction compares the graph's records, so a holder that changed since the operator's check refuses; the revoked state is written in one transaction that compares every node's graph records. A running member's only active key is never retired or revoked; a retired or revoked key is never registered again. **Residuals:** no node keeps the log of the receipts it signed and none re-signs a handover (ADR 0047 decisions 6 and 8, not implemented in 1.8.0), so the operator confirms every holder outside the protocol and waits for, or adopts, an untaken handover before retiring its key; a node reads its key file only at startup (ADR 0045 rotation step 2 not implemented), so rotation needs a restart; the tool cannot tell which key a running node uses, so retiring a key before the node restarts on its new one leaves its next handovers unable to complete | `etcd/layout2/tests.rs::key_rotation_retirement_and_revocation` (refusals, untaken handover, unconfirmed holder, a wrong `--confirm`, anchors, reruns, no comeback), `a_retirement_never_strands_a_handover_committed_during_its_check` (a handover committed between the check and the write; fails on the earlier code), `a_revocation_judges_holders_in_the_view_after_it` (a forged record that ties with and one that beats the honest holder, a changed holder, an excluded node's last key); `layout2_etcd_tests.rs::operator_commands_rotate_retire_and_revoke_a_signing_key` (a node restarted on a new key keeps moving graphs after the old one is retired; after revocation the confirmed holder keeps serving and an excluded holder's graph waits for adoption; the stopped holder's wait; a node started on a retired or revoked key refuses; each refusal through the commands); `cli.rs::help_and_command_line_errors` |
| T8.14 | **Cluster-wide disclosure through the administration routes** `GET /v1/cluster/nodes`, `/v1/cluster/graphs` and `/v1/cluster/graphs/{graph_id}`: node URLs and capacities, every tenant's graph identifiers, owners, epochs and moves (I) | Read-only: they change nothing and show no record fields (`name`, `metadata`). They exist only in cluster mode (404 otherwise). Without authentication they are open, like every route, to whoever reaches the client listener (T1.2). With gateway-verified identity they need the `cluster-admin` role, which no other role implies, and the `changes` audit level records every request, allowed or refused. A catalog that cannot be read answers 503 `cluster_unavailable` | `admin_tests.rs::the_routes_need_the_cluster_admin_role`, `the_routes_are_unknown_without_cluster_mode`, `an_unreadable_catalog_answers_cluster_unavailable`, `listing_parameters_are_checked`; role grant: doc only |
| T8.21 | **Backup discovery as a cross-tenant oracle**: a principal lists another tenant's backups through `GET /v1/backups?scope=cluster`, or a party on the internal network reads backup metadata from `GET /internal/v1/backups` (I) | Both routes are disabled with `KNOTREL_CLUSTER_INTERNAL_TLS=off` ([ADR 0046](architecture/0046-backup-discovery-over-the-internal-listener.md)): `scope=cluster` answers 409 `cluster_discovery_disabled` after the role and tenant checks, and the internal route refuses every request before reading anything. With `mutual` (ADR 0046 decision 3): one shared internal client asks every node over mutual TLS and checks that each listener's certificate identifies the node it asks; the internal route requires a client certificate signed by the internal CA (else the handshake fails), and before reading anything checks that it identifies the node named in `X-Knotrel-Node` (else 403 `listing_refused` and the audit event `internal_peer_refused`); there is no plaintext fallback. The client route checks the role and the tenant before it reads any backup or asks any node, and asks every node for the caller's tenant only; another tenant's graph lists nothing, like an unknown graph. Entries of another tenant or graph in a node's answer are dropped and that node marked `failed`. The internal route serves metadata only, never a backup file | `backup/discovery/tests.rs::without_internal_mutual_tls_only_node_scope_answers`, `the_tenant_and_the_role_are_checked_before_any_node_is_asked`, `nodes_that_are_down_hang_or_answer_wrongly_make_the_listing_partial`; with `mutual`: `mtls_tests.rs::cluster_backup_discovery_runs_over_mutual_tls`, `the_backup_listing_answers_only_the_node_it_names`, `cluster_discovery_marks_nodes_it_cannot_identify` |

### Findings

| ID | Finding | Severity within the trust model | Proposed fix |
| --- | --- | --- | --- |
| C1 | **No cluster-mode test that the tenant scope came before the hint** (before #407). The order was implemented (the catalog lookup is scoped to the caller's tenant) and tested for a single node, but no test sent a request for another tenant's graph to a node that does not own it, with gateway-verified identity | Low: implementation follows ADR 0027 decision 2 | **Resolved** in [#407](https://github.com/knotrel/knotrel/issues/407): a cluster contract test runs two tenants on three nodes with gateway-verified identity. For every per-graph route (the graph resource, data, inspection, feeder, snapshot, backup and replace routes), a principal that names the other tenant's graph gets 404 `graph_not_found` on the owner and on every other node, with the same body as for a graph that does not exist and never a 421 owner hint, and the graph is unchanged. A control request from the graph's own tenant shows that each route reaches the ownership check. No leak was found; the behavior is unchanged |
| C2 | **etcd cannot restrict a node to its own keys** (partly resolved in 1.8). Knotrel uses etcd's JSON gateway, which ignores the client certificate's common name for etcd's user authentication: with `etcdctl auth enable`, etcd refuses every Knotrel request (verified with etcd 3.6.5). Even with user authentication, claims, catalog entries, tenant counts, moves, tokens and reservations are written by whichever node creates, claims or moves a graph, so per-node rules could cover only node registrations | Medium: widens the blast radius of one node's credentials to the whole cluster (T8.10) | **Decided by the maintainer on 2026-12-07** (amendments of [ADR 0025](architecture/0025-etcd-control-plane.md#amendment-of-2026-12-07), [ADR 0026](architecture/0026-ownership-epochs-and-fencing.md#amendment-of-2026-12-07) and [ADR 0029](architecture/0029-migration-transport-trust-boundary.md#amendment-of-2026-12-07)): the supported deployment uses a dedicated etcd whose client CA signs only Knotrel node certificates, and any node holding such a certificate can write any Knotrel key. Per-node key isolation is deferred to [#333](https://github.com/knotrel/knotrel/issues/333), together with native mTLS ([#223](https://github.com/knotrel/knotrel/issues/223)). **Partly resolved in 1.8** ([ADR 0035](architecture/0035-per-node-etcd-authentication.md)): with `KNOTREL_CLUSTER_ETCD_AUTH`, nodes authenticate to etcd with a token over the gateway (client certificates without a common name), and per-node roles isolate node registrations and operator records (T8.18); on layout 1, claims, entries, moves and tokens stay writable by every node (T8.19). **On control-plane layout 2** (experimental, new in 1.8, [#409](https://github.com/knotrel/knotrel/issues/409), [ADR 0037](architecture/0037-per-node-write-isolation.md), [ADR 0045](architecture/0045-signed-handover-receipts.md), [ADR 0047](architecture/0047-operator-records-by-epoch.md)) each node writes only its own keys and handovers carry signed receipts, which leaves the residuals of T8.19. Layout 2 is opt-in: a cluster moves to it with the offline upgrade of the [operator commands](cluster-operations.md#upgrading-a-cluster-from-layout-1) |
| C3 | **A node deleted local graphs that the catalog did not list** (before #334). At restart, a graph the node had claimed but that had no catalog entry was deleted locally. A wrong `KNOTREL_CLUSTER_ETCD_ENDPOINTS`, a rebuilt or rolled-back etcd, or a compromised etcd therefore made nodes delete data | Medium for integrity and availability: one configuration or recovery mistake loses every affected graph's local data | **Resolved** in [#334](https://github.com/knotrel/knotrel/pull/334), as the maintainer decided on 2026-12-07: the node quarantines such a copy instead of deleting it (kept on disk, never served; removing it is an operator action), and records etcd's cluster ID at its first join, refusing to start or join when its endpoints reach another cluster. Re-pinning a node after a planned etcd replacement is not supported yet: the only way is a new data directory restored from backups |

### Residual risks of cluster mode

- With `KNOTREL_CLUSTER_INTERNAL_TLS=off` (the default), the internal
  listener has no authentication or encryption of its own; its protection is
  entirely the infrastructure's (conditions 1 to 3). With `mutual` (new in
  1.8), reachability stays the infrastructure's: anyone who reaches the
  listener can cost it TLS handshakes, and a cluster node can still open
  connections to other nodes' listeners. On control-plane layout 1, a compromised node
  can record a move that names itself as the destination, and mutual TLS
  then proves only who it is, not that an operator asked for the move. On layout 2 with `off`, a party
  that reaches a source's listener while a move request is pending can open
  that move as the named destination (T8.22).
- Without etcd authentication, any accepted etcd certificate is a full
  credential for the cluster: it can write any Knotrel key (C2, ADR 0025
  decision 3 as amended on 2026-12-07). With it (new in 1.8), on layout 1 a
  node's credentials still write every graph's claims, entries, moves and
  tokens, and any accepted certificate can keep any lease alive (T8.19).
  Control-plane layout 2 (experimental, new in 1.8) restricts each node to
  its own keys, with the residuals of T8.19.
- A graph whose owner is lost is unavailable until the owner returns or the
  operator acts; Knotrel cannot fence another host, so confirming that a lost
  owner has stopped before its data is adopted is the operator's
  responsibility ([ADR 0031](architecture/0031-owner-loss-and-catalog-cleanup.md)).
- A node trusts the deletions its own etcd cluster records: a compromised
  etcd can still make nodes delete data by marking graphs deleted, and a
  restored etcd snapshot, which may keep its cluster ID, rolls back
  ownership (T8.11). A missing entry never deletes data (C3).
- Lease fencing assumes clock rates within 10 % of etcd's (condition 5).
