# Modular storage, runtime and graph authority contracts

Status: Proposed (2026-11-29; v1.3.0, issue
[#154](https://github.com/knotrel/knotrel/issues/154), parent
[#153](https://github.com/knotrel/knotrel/issues/153)). The v1.3.0 scope
decisions Q1–Q9 are approved
([section 12.1](#121-approved-scope-decisions-for-v130-maintainer-2026-11-29));
implementation details stay open for review in each work package
([section 12.2](#122-implementation-details-still-open-for-review-in-the-work-packages)).
No code is written against this document before it is accepted.

Extends [ADR 0007](0007-startup-engine-configuration.md) (engine selection),
[ADR 0009](0009-graph-limits.md) (limits) and
[ADR 0012](0012-external-source-of-truth-integration-contract.md)
(source-managed mode). It changes none of their guarantees.

**Maintainer decisions already recorded (2026-11-29):**

- **M-A. Authentication is an optional server extension**, defined as a trait
  of `knotrel-server` (section 9). Without it, the server behaves as today:
  exposures E1–E3 of the [threat model](../threat-model.md) only.
- **M-B. Public engine traits for the algorithms are out of scope** for v1.3.0
  and tracked as a future, nice-to-have evaluation in
  [#222](https://github.com/knotrel/knotrel/issues/222).
- **M-C. Performance is measured once, at the end of v1.3.0**, in the release
  qualification [#187](https://github.com/knotrel/knotrel/issues/187). No
  impact estimate runs during development. Design choices that would need data
  are made on qualitative grounds and the qualification verifies them.
- **M-D. Development is parallelized** by fixing the contracts between modules
  first (sections 4–9) and splitting the work into packages with explicit
  interfaces (section 10).

## 1. Context

Knotrel 1.2 runs one in-memory graph per process. The server holds it in a
single `GraphState` behind one read-write lock, together with the
synchronization state of source-managed mode (generation, source position,
feeder session and lease, deduplication window), the admission lanes and the
readiness word. Nothing is stored on disk; a restart is recovered by a full
rebuild from the authoritative source.

v1.3.0 adds, as opt-in capabilities ([#153](https://github.com/knotrel/knotrel/issues/153)):

- several independent graphs in one process, each owned by a tenant
  ([#155](https://github.com/knotrel/knotrel/issues/155),
  [#156](https://github.com/knotrel/knotrel/issues/156));
- versioned, reconstructible snapshots of a graph, used to shorten recovery
  of a feeder-backed graph ([#157](https://github.com/knotrel/knotrel/issues/157));
- an optional authentication and authorization extension point
  ([#185](https://github.com/knotrel/knotrel/issues/185), M-A).

The risk is to let these features leak into each other: persistence formats
into the algorithms, HTTP into the graph lifecycle, a snapshot load into a
false claim of synchronization. This ADR fixes the boundaries first.

## 2. Goals and non-goals

Goals:

1. The synchronous core stays usable alone, with no new dependency.
2. Storage, runtime and server are separate crates with a one-way dependency
   direction and narrow interfaces, so they can be developed in parallel.
3. Authority, persistence and residency are explicit per-graph properties;
   unsupported combinations are rejected, never silently downgraded.
4. Every existing single-graph contract (routes, environment variables,
   `ServerMode`, the stable Rust API) keeps its documented meaning.

Non-goals for v1.3.0 (each has its own issue):

- Knotrel as the authority of a graph with durable acknowledgment, WAL and
  crash recovery ([#158](https://github.com/knotrel/knotrel/issues/158), v1.4.0).
- Memory budgets and unloading graphs from memory
  ([#159](https://github.com/knotrel/knotrel/issues/159), v1.4.0).
- Backup, restore across hosts and storage format upgrades as operator
  procedures ([#160](https://github.com/knotrel/knotrel/issues/160), v1.4.0).
- Distribution, replication, autoscaling (v1.5.0–v1.7.0).
- Cross-graph edges or transactions.
- Public engine traits ([#222](https://github.com/knotrel/knotrel/issues/222)).

## 3. Crate layout and dependency direction

```text
            knotrel-server   (HTTP, Axum, auth extension, configuration)
             |          |
             v          v
   knotrel-runtime ---> knotrel-storage   (feature "storage" of runtime)
             |          |
             v          v
            knotrel-core     (algorithms, unchanged)
```

| Crate | Owns | Must not depend on |
| --- | --- | --- |
| `knotrel-core` | Engines, `ConnectivityGraph`, `LifecycleGraph`, limits | Anything below; unchanged in v1.3.0 (section 4) |
| `knotrel-storage` (new) | Snapshot format, encoding and validation, the `SnapshotStore` trait and its local-filesystem implementation | `knotrel-runtime`, `knotrel-server`, tokio, axum |
| `knotrel-runtime` (new) | Graph registry, per-graph state and lifecycle, synchronization state of each graph, admission and quotas, recovery orchestration | `knotrel-server`, axum, HTTP types |
| `knotrel-server` | Routes, wire formats, OpenAPI, configuration from the environment, the authentication extension, metrics exposition | — |

Rules:

- **R1.** Dependencies point downward only. The core never learns about
  storage, runtime or tenants.
- **R2.** Storage is synchronous and does blocking I/O behind its trait; the
  runtime calls it from a blocking context. Storage has no async runtime.
- **R3.** The runtime may use `tokio::sync` primitives (semaphores) and
  `parking_lot`, as the server does today, but no networking or HTTP. See
  approved decision Q2.
- **R4.** Backend arenas, engine trees and serialization formats stay private
  to their crate. Only logical data crosses a crate boundary.
- **R5.** The three crates share the workspace version (lockstep, as core,
  server and console today). New crates start with their public API classified
  as Experimental in `docs/stability.md` (approved decision Q7).

## 4. Contract with `knotrel-core`: no change in v1.3.0

Everything v1.3.0 needs from the core already exists:

- building a graph from nodes and edges (`ConnectivityGraph::try_from_edges`,
  the lifecycle facade's bulk construction used by import);
- reading the logical topology back: node and edge enumeration with lifecycle
  flags, already used by the inspection routes through
  `Graph::neighbors_after` and the `LifecycleGraph` accessors;
- engine and limit configuration (`EngineConfig`, `GraphLimits`).

**Decision:** v1.3.0 adds no public item to `knotrel-core`. If a work package
finds a missing capability, it reports it as a change request to this ADR
rather than adding it locally. Consequence for M-C: unless such a change is
approved, the v1.3.0 qualification has no core cells (rule of
[#187](https://github.com/knotrel/knotrel/issues/187)).

The snapshot (section 6) is an **engine-neutral logical image**: it never
contains ETT, HDT or cluster-forest internals. Restoring it rebuilds the
engine from the logical topology, on any supported engine.

## 5. Graph modes: authority, persistence, residency

Each graph has three independent properties, fixed when the graph is created
(section 5.3).

| Property | Values | Available in v1.3.0 |
| --- | --- | --- |
| **Authority**: who decides the graph content | `direct` (clients mutate Knotrel; today's standalone mode); `external` (an external source, through one feeder; today's source-managed mode); `knotrel` (Knotrel is authoritative and acknowledges durably) | `direct`, `external`. `knotrel` is rejected until [#158](https://github.com/knotrel/knotrel/issues/158) |
| **Persistence**: what Knotrel keeps locally | `none`; `snapshot` (reconstructible checkpoints); `wal` (log for durable acknowledgment) | `none`, `snapshot`. `wal` is rejected until #158 |
| **Residency**: when the graph is in memory | `resident` (always, from creation or restore to deletion); `bounded` (may be unloaded under a memory budget) | `resident`. `bounded` is rejected until [#159](https://github.com/knotrel/knotrel/issues/159) |

### 5.1 Capability matrix for v1.3.0

| Authority | Persistence | Valid | Meaning |
| --- | --- | --- | --- |
| `direct` | `none` | Yes | Today's standalone mode. Acknowledgment: applied in memory. Lost on restart |
| `external` | `none` | Yes | Today's source-managed mode. Restart requires a full rebuild by the feeder |
| `external` | `snapshot` | Yes | Source-managed graph that can restore a snapshot and then catch up from its source position instead of a full rebuild (section 6.4). Acknowledgment unchanged: applied in memory |
| `direct` | `snapshot` | **No in v1.3.0** (approved decision Q3) | A restored direct graph would silently lose every mutation after the last snapshot; without a WAL there is no honest acknowledgment for it |
| any | `wal` | No | Requires `knotrel` authority, #158 |
| `knotrel` | any | No | #158 |

A request or configuration with an invalid combination fails with an explicit
error naming the property; it is never mapped to the nearest valid mode.

### 5.2 Mapping to today's configuration

`KNOTREL_MODE=standalone` is `direct/none/resident`; `KNOTREL_MODE=source-managed`
is `external/none/resident`. `ServerMode` stays as it is in the stable API and
keeps describing the process-wide default graph (section 7.4). Snapshot
persistence for the default graph is the new, additive opt-in
`KNOTREL_SNAPSHOT_DIR`, with snapshots taken on demand (approved decision Q5).

### 5.3 Ownership, acknowledgment and readiness per mode

- **Single writer.** A graph with `direct` authority accepts direct mutations
  and no feeder; a graph with `external` authority accepts exactly one feeder
  session at a time and refuses direct mutations
  (`direct_mutation_disabled`), as in ADR 0012. No graph ever has both.
- **Atomic batches** keep their current semantics per graph.
- **Acknowledgment** in every v1.3.0 mode certifies application in memory only.
  The three positions of P1 stay distinct and are exposed separately where
  they exist: the in-memory applied position, the position of the last valid
  local snapshot, and the authoritative source commit (which Knotrel never
  knows).
- **Revision and generation** are per graph. Restoring a snapshot starts a new
  generation (section 6.4); revisions are never reused within one runtime
  instance.
- **Readiness** is per graph, with the state machine of ADR 0012 for
  `external` graphs. A snapshot restore never makes a graph ready by itself.

### 5.4 Mode changes

v1.3.0 has **no in-place mode migration**. Mode is fixed at graph creation. To
change it, an operator creates a new graph with the new mode and loads it (by
import or, for `external`, by its feeder), then deletes the old one. An
in-place migration with quiescence and validation is left to the release that
needs it (#158). This removes a whole class of races from v1.3.0 and keeps the
work packages independent.

## 6. Contract of `knotrel-storage`

### 6.1 Snapshot content

A snapshot is the logical image of one graph at one coherent point, captured
under the graph's read lock (no batch split, no revision without its change):

| Group | Fields |
| --- | --- |
| Header | Magic, format version, flags, header checksum |
| Identity | Store key (opaque, supplied by the runtime), tenant ID and graph ID as opaque strings, graph metadata (bounded, section 8) |
| Configuration | Engine selector, limits, lifecycle enabled, authority and persistence mode |
| Position | Generation and revision at capture; for `external`: `source_id`, `source_epoch`, applied source position, applied delivery sequence |
| Topology | Every registered node with its active flag, isolates included; every canonical undirected edge `(min, max)` with its enabled flag; counts |
| Trailer | Body checksum over everything above, total length |

Not included: engine trees or arenas, the deduplication window, feeder session
and lease, readiness. These belong to a running instance and are re-established
after a restore (section 6.4).

### 6.2 Format rules

- Deterministic encoding: the same logical graph and position produce the same
  bytes (nodes and edges in ascending ID order). This makes round-trip tests
  and cross-engine tests exact.
- Every length and count is bounded and checked against the configured limits
  before allocation; a snapshot that claims more nodes than its limits is
  rejected before reading the topology.
- Unknown format versions and unknown flags are rejected with a typed error,
  never read best-effort. The migration policy is: v1.3.0 reads only its own
  version; readers of later versions read older ones (forward migration only),
  formalized by #160.
- Checksums detect corruption, not tampering. Snapshots are not encrypted by
  Knotrel; encryption at rest is a filesystem or volume concern, documented as
  such. No custom cryptography.
- The exact encoding (and whether it reuses an existing serialization crate)
  is a decision of work package WP-S, recorded in the storage design note.

### 6.3 `SnapshotStore` trait (shape, not final signatures)

```rust
/// Persistent, crash-safe storage of snapshots, keyed by an opaque store key.
pub trait SnapshotStore: Send + Sync {
    /// Writes a complete snapshot and publishes it atomically. A crash at any
    /// point leaves either the previous valid snapshot or the new one, never a
    /// partial file that a later `latest_valid` would accept.
    fn publish(&self, key: &StoreKey, image: &mut dyn ImageSource)
        -> Result<SnapshotMeta, StoreError>;

    /// The newest snapshot under `key` that passes full validation, if any.
    fn latest_valid(&self, key: &StoreKey) -> Result<Option<SnapshotMeta>, StoreError>;

    /// Streams a validated snapshot's content into the caller's builder.
    fn restore(&self, meta: &SnapshotMeta, sink: &mut dyn ImageSink)
        -> Result<(), StoreError>;

    /// Removes snapshots under `key` except the newest `keep` valid ones.
    fn prune(&self, key: &StoreKey, keep: usize) -> Result<(), StoreError>;

    /// Removes every snapshot under `key` (graph deletion).
    fn delete_all(&self, key: &StoreKey) -> Result<(), StoreError>;
}
```

`ImageSource` and `ImageSink` are storage-defined traits over the logical
content of section 6.1 (header fields, then nodes, then edges, streamed). The
runtime implements them on top of the core's existing read and build APIs.
Storage never sees a `ConnectivityGraph`.

`StoreError` distinguishes at least: `NotFound`, `Corrupt` (checksum, length,
structure), `UnsupportedVersion`, `LimitExceeded`, `Io` with the underlying
kind (disk full, permission, other), `Cancelled`. The runtime maps them to
observable outcomes; corruption is never turned into an empty graph.

### 6.4 Local filesystem implementation and recovery

- Publication: write to a temporary file in the same directory, flush and
  `fsync` the file, rename it into place, `fsync` the directory. Keep at least
  the last valid generation (`prune` keeps two by default).
- Disk budget: at most `keep` published snapshots plus one temporary file per
  graph being snapshotted. Disk full or a permission error fails the snapshot,
  keeps the previous valid one and is reported (metric and log); it never
  affects the in-memory graph or its readiness. The loss window of an
  `external/snapshot` graph is not a data loss: anything after the snapshot is
  replayed from the source, or the graph is rebuilt.
- Locking: one process owns a store directory, enforced by a lock file; a
  second process fails at startup with an actionable error.
- Assumptions are documented explicitly: process-kill safety is tested by fault
  injection; power-loss safety depends on the filesystem honoring `fsync` and
  rename ordering and is stated as an assumption, not a guarantee (P5).
- Recovery of an `external/snapshot` graph follows the P4 principle:
  1. restore the newest valid compatible snapshot, if any, into a new
     generation, in state `CatchingUp` (never `Ready`);
  2. expose the restored source identity and position, so the feeder resumes
     after it;
  3. the feeder either streams from that position and declares a barrier
     (normal ADR 0012 path to `Ready`), or detects a gap, an epoch change or
     expired history and performs a full `replace` import;
  4. with no valid snapshot, the graph starts `Uninitialized` exactly as today.

  The feeder-facing details (how the restored position is announced, how the
  session and `delivery_sequence` restart) are specified in the WP-R design and
  added to [the integration contract](../integration-contract.md) before code.

## 7. Contract of `knotrel-runtime`

### 7.1 Registry

- Keyed by `(TenantId, GraphId)`. A lookup with the wrong tenant is
  indistinguishable from a missing graph (no enumeration oracle).
- Each graph owns what `GraphState` holds today: its lock, graph, revision,
  generation, synchronization state, feeder session and lease, deduplication
  window, readiness word, failed flag, limits. Nothing graph-specific stays
  process-global except the default-graph alias (section 7.4).
- Same node IDs in different graphs are unrelated.

### 7.2 Graph lifecycle

```text
 creating --> ready-for-load --> (direct: ready) | (external: ADR 0012 states)
                     ^                   |
   restoring --------+                   v
                                      draining --> deleting --> (gone)
   any state --(worker panic)--> failed
```

- Duplicate concurrent loads or restores of one graph are coalesced.
- Deletion is serialized against active operations: it moves the graph to
  `draining`, waits for pinned handles to be released (bounded by a deadline),
  then deletes its snapshots (if any) and removes it.
- A request holds a pinned handle (`Arc`) for the whole job, including a worker
  that continues after an HTTP timeout. A pinned graph is never unloaded or
  freed.
- A worker panic marks **that graph** failed (fail-stop per graph, the
  T1.15 rule narrowed to one graph). Other graphs keep serving.

### 7.3 Admission and fairness

- The four admission lanes of 1.x (shared, feeder data, feeder control,
  import) become per-graph, with today's defaults per graph.
- On top of them, per-tenant quotas bound the number of graphs, pending jobs
  and concurrently executing jobs of a tenant, so one tenant cannot exhaust
  the process. Exact defaults are set in the WP-R design.
- The process-wide limits that protect the host stay global: connections, body
  sizes, the import permit count (approved decision Q4).
- The B2 limiter `KNOTREL_MAX_CONCURRENT_QUERIES` (experimental) is
  re-expressed as a per-graph execution limit. Its future (keep, fold into
  per-tenant quotas, or deprecate) is decided with the #87 follow-up, measured
  in #187 under M-C.
- Metrics keep bounded labels: no graph ID or tenant ID as a label by default
  (cardinality, T1.10). Per-graph detail is available through the API, not
  through Prometheus series.

### 7.4 The default graph and the existing single-graph API

The existing routes (`/v1/operations`, `/v1/batch`, `/v1/stats`, inspection,
`/v1/feeder/*`) keep their exact meaning and act on a **default graph**: a
registry entry with a reserved ID, owned by the local default tenant, created
at startup from today's configuration (`KNOTREL_MODE`, engine, limits). The
server keeps a direct handle to it, so these routes do no registry lookup.

This gives one code path for every graph (the default graph is not a special
implementation) at the cost of touching the request path of the existing
routes. Under M-C, that cost is measured once in #187: single-graph regression
against v1.2.0, Q3 and the carried lifecycle cells. The alternative (keep the
1.2 code path for the default graph and add the registry beside it) avoids
those cells but leaves two implementations of every graph rule; it is not
retained (approved decision Q1).

### 7.5 Interface exposed to the server

The runtime exposes typed operations, not HTTP: create, get, list (paginated,
tenant-scoped), update metadata (conditional on revision), delete; execute a
query or mutation batch on a graph; the feeder operations of ADR 0012 on a
graph; snapshot now; restore. Each takes the caller's `Principal`-derived
`TenantId` (section 8); authorization decisions are made in the server before
calling the runtime (section 9), and the runtime enforces tenant scoping
independently, as defense in depth.

## 8. Graph resources and tenants (contract for #155)

- **GraphId:** immutable, opaque, server-generated: the prefix `g_` followed
  by a lowercase, hyphenated UUID v4 (122 random bits from the OS, through an
  existing dependency), recorded in the OpenAPI with the new routes (approved
  decision Q6). Clients never choose it;
  idempotent creation uses a client-supplied idempotency key instead.
- **TenantId:** always present internally. Derived from the authenticated
  principal (section 9) or from an authorized administrative selection; never
  from metadata or a client header. Without the authentication extension, every
  request belongs to the reserved local tenant.
- **Server-generated fields:** `id`, `object`, `tenant`, `created_at`,
  `revision`, resolved engine and mode, lifecycle status.
- **Client fields:** engine, limits, mode (validated against section 5.1),
  optional `name`, `description`, `environment` (descriptive only) and
  `metadata`.
- **Metadata bounds:** initial proposal of #155: at most 16 entries, keys up to
  64 characters, values up to 512 characters, plus a total byte limit;
  reserved key prefix `knotrel.` refused; no secrets. Metadata confers no
  authorization and is not indexed in v1.3.0 (list filters by tenant only).
- **Routes:** additive, under `/v1/graphs` (`POST`, `GET` list,
  `GET/PATCH/DELETE /v1/graphs/{graph_id}`) and per-graph equivalents of the
  existing routes under `/v1/graphs/{graph_id}/...`. The exact route list,
  pagination, conditional update headers and error codes are specified in the
  WP-G design and in `docs/openapi.yaml` before code (AGENTS.md rule).
- **Multi-tenant exposure gate:** creating graphs for more than the local
  tenant requires an authentication extension that yields tenant identities.
  Without one, `/v1/graphs` works for the local tenant only (useful for
  several graphs in one trusted deployment).

## 9. Authentication and authorization extension (decision M-A, #185)

### 9.1 Shape

Two traits in `knotrel-server`, installed through `ServerConfig` (embedders)
or selected by configuration (the executable):

```rust
/// Turns request credentials into a principal. Runs before admission.
pub trait Authenticator: Send + Sync + 'static {
    fn authenticate(&self, request: &RequestParts) -> Result<Principal, AuthError>;
}

/// Decides whether a principal may perform an action on a resource.
pub trait Authorizer: Send + Sync + 'static {
    fn authorize(&self, principal: &Principal, action: Action, resource: &Resource)
        -> Result<(), AuthError>;
}
```

- `Principal`: subject, tenant, roles or scopes (bounded sizes, never logged
  with credentials).
- `Action`: an enumeration matching the route classes the threat model and
  M8.3 already separate: `Probe`, `Metrics`, `Read`, `Inspect`, `Mutate`,
  `FeederControl`, `FeederData`, `Import`, `GraphAdmin`, `TenantAdmin`.
- `Resource`: the server, or a graph `(TenantId, GraphId)`.
- **Default:** a built-in "no authentication" implementation that returns the
  local principal with every role. This is exactly today's behavior; E1–E3
  rules and the non-loopback opt-in stay as they are.
- The authenticator runs before the request is admitted to a graph lane, so
  unauthenticated traffic consumes no graph capacity. Failures answer 401 or
  403 with the standard error envelope and never echo credentials (T1.9).
- **E4 stays unsupported in v1.3.0** even with an extension installed, until
  the abuse tests of M8.5 exist (rate limits, resource bounds, audit). The
  extension is the mechanism; supporting untrusted exposure is a separate,
  later decision recorded in #185.

### 9.2 Forms of authentication to consider (survey for #185)

| Form | What it gives | Requires | Fit |
| --- | --- | --- | --- |
| **None** (default) | Today's model: trust by network position | Loopback, trusted network or a gateway (E1–E3) | Stays the default |
| **Trusted gateway identity**: the gateway terminates TLS or mTLS, authenticates, and forwards a verified principal (subject, tenant, roles) in headers | Multi-tenant behind an existing gateway or service mesh, with no credential handling in Knotrel | The two trust conditions of section 9.3: the gateway strips or overwrites client identity headers, and only the gateway can reach the listener that trusts them (E3) | **First implementation (approved decision Q9)**: smallest step, matches E3, unlocks #155 |
| **Static bearer tokens / API keys** per role (operator, feeder, read-only) | Separates feeder from clients without a gateway (closes G3 in E2); simple automation | Tokens stored hashed in a file, constant-time comparison, rotation by reload; TLS somewhere on the path for any non-loopback use | Later development (Q9); generalizes the never-implemented `KNOTREL_FEEDER_TOKEN` of ADR 0012 |
| **JWT access tokens (OIDC)** validated locally against an issuer's JWKS | Standard identity provider integration, tenant and scopes from claims | A maintained JWT/JWKS library (no custom crypto), key rotation, clock skew, audience checks | Later development (Q9); good fit for multi-tenant SaaS-style deployments, behind a Cargo feature |
| **mTLS client certificates** (including SPIFFE IDs) | Strong service-to-service identity (feeder, internal clients) | In v1.3.0: terminated by the gateway, which forwards the verified identity (row 2). Natively: TLS termination in Knotrel (rustls), CA and revocation management | Via the gateway in v1.3.0; native evaluation in #223 |
| **OAuth2 token introspection** (RFC 7662) | Revocable opaque tokens | A remote call per request or a cache; availability coupling | Not recommended: latency and dependency on the request path |
| **HTTP Basic** | — | Password hashing and storage | Not recommended natively; the gateway example already covers it |

Native TLS is a prerequisite for any credential crossing an untrusted network
without a gateway. It is out of v1.3.0 scope (approved decision Q8) and evaluated in #223.

### 9.3 TLS boundary and the trusted-gateway trust requirement (v1.3.0)

In v1.3.0 `knotrel-server` does not terminate TLS. TLS, and mTLS where the
deployment wants it, is terminated by a **trusted gateway** (a reverse proxy,
an ingress or a service-mesh sidecar). The gateway authenticates the client by
any means it supports (mTLS certificate, OIDC, tokens, Basic) and forwards to
Knotrel a **verified identity**: subject, tenant and roles in a fixed set of
request headers. The trusted-gateway `Authenticator` (section 9.2, first row)
turns those headers into a `Principal`.

These headers are credentials. Knotrel can trust them only if both of these
conditions hold, and the deployment documentation states them as requirements,
not recommendations:

1. **The gateway strips or overwrites every identity header the client sent.**
   On every forwarded request, the gateway removes any incoming header with a
   configured identity name (and any header in the reserved identity prefix)
   and sets the values from its own verification. A gateway that only *adds*
   headers when it authenticates someone, and passes the client's headers
   through otherwise, lets any client forge an identity.
2. **No client can reach the listener that trusts those headers, except
   through the gateway.** The listener that runs the trusted-gateway
   authenticator is bound so that only the gateway reaches it: loopback in a
   network namespace shared only with the gateway, a Unix socket, or a network
   policy that admits only the gateway (E3 of the threat model, as in
   `examples/gateway/`). A client that can connect to that listener directly
   can send any identity it likes.

Consequences for the design:

- The trusted-gateway authenticator is **off by default**. Enabling it is an
  explicit configuration that names the header set; startup fails if it is
  enabled on a non-loopback bind without the existing explicit opt-in
  (`KNOTREL_ALLOW_NON_LOOPBACK`), and the startup log states the trust
  requirement.
- Knotrel cannot verify condition 2 from inside the process. Optional defense
  in depth (decided in the WP-A design, not a substitute for the two
  conditions): an allowlist of peer addresses, or a gateway-signed identity
  header verified with a standard algorithm and a configured key.
- The threat model gets a new boundary entry for the identity headers, with
  threats "forged identity header" and "gateway bypass" and their validations:
  a server test that headers are ignored when the authenticator is off, a
  server test of the peer allowlist if adopted, and a gateway smoke-test check
  that a client-supplied identity header never reaches Knotrel.
- The mTLS identity of a client exists only at the gateway in v1.3.0. Mapping a
  certificate identity (subject, SAN or SPIFFE ID) directly to a `Principal`
  inside Knotrel requires native TLS, evaluated in the backlog issue
  [#223](https://github.com/knotrel/knotrel/issues/223); it would be one more
  `Authenticator` implementation over the same traits, not a second mechanism.

## 10. Work packages and parallel development

Each package starts from this ADR and writes a short design note (or extends
the relevant document) before code. Interfaces between packages are the traits
and types of sections 6–9; a package that depends on another codes against the
interface with a test double until the real implementation lands.

| WP | Issue | Scope | Crates / files | Needs | Can start |
| --- | --- | --- | --- | --- | --- |
| **WP-S** Storage | #157 | Snapshot format, encoding, validation, `SnapshotStore`, local filesystem store, fault injection (truncation, corruption, disk full, permission, cancellation, unknown version) | `crates/knotrel-storage` (new) | Section 6 | Right after acceptance |
| **WP-R** Runtime | #156 | Registry, per-graph state extracted from the server's `GraphState`, lifecycle, pinning, per-graph fail-stop, admission and quotas, default graph | `crates/knotrel-runtime` (new); server `service.rs` moves behind it | Section 7 | Right after acceptance |
| **WP-A** Auth extension | #185 | `Authenticator`/`Authorizer` traits, no-auth default, trusted-gateway implementation, security tests (forged headers, missing identity, wrong tenant) | `knotrel-server` (new module) | Section 9 | Right after acceptance; independent of WP-S and WP-R |
| **WP-G** Graph resources API | #155 | `/v1/graphs` routes, OpenAPI, metadata validation, idempotent creation, pagination, tenant scoping tests, console impact report | `knotrel-server` (api), `docs/openapi.yaml`, `docs/http-api.md` | WP-R interface (section 7.5), WP-A `Principal` | After WP-R and WP-A interfaces are merged (not their full implementation) |
| **WP-P** Snapshot integration | #157 | Snapshot and restore of a graph in the runtime, recovery path of section 6.4, feeder resume, integration-contract update, end-to-end restart tests with the reference feeder | `knotrel-runtime`, `docs/integration-contract.md`, feeder tests | WP-S and WP-R | After WP-S and WP-R |
| **WP-Q** Qualification | #187 | Release qualification against v1.2.0, scoped by the diff; includes #87 and the carried non-PASS items | knotrel-benchmarks | Everything merged | Last (M-C) |

Parallelism: **WP-S, WP-R and WP-A start together** and touch disjoint crates
or modules. WP-G starts once WP-R and WP-A have merged their interfaces. WP-P
joins storage and runtime. Two packages never edit the same files at the same
time; the one shared hot spot is `service.rs`, owned by WP-R until its
extraction is merged.

## 11. Verification obligations

Every package follows the [Definition of Done](../../CONTRIBUTING.md#definition-of-done-for-feature-issues).
In addition:

- **Compatibility:** the existing HTTP and Rust test suites pass unchanged
  against the default graph; the `public API` and `API compatibility` CI jobs
  pass against v1.2.0; additive changes only.
- **Storage:** round trip on every engine (topology and future mutations equal
  to a graph that never went through a snapshot, checked against
  `ReferenceGraph`); deterministic bytes; every fault of section 6.4 injected
  at every publication step; a partial snapshot is never accepted.
- **Runtime:** concurrent create/delete/load, same node IDs in different
  graphs, deletion during in-flight work, panic isolation between graphs,
  quota exhaustion of one tenant leaving another tenant's latency path open
  (functional test, not a performance claim).
- **Recovery:** restore never yields `Ready` without a barrier; gap, epoch
  change and expired history lead to a full rebuild; corrupt or missing
  snapshots lead to an explicit rebuild or an actionable failure.
- **Security:** threat model updated with the new boundaries (store directory,
  tenant boundary, authentication extension); tests for forged identities,
  cross-tenant enumeration, feeder credentials and administrative override.
- **Performance:** none during development (M-C). The cells of #187 are:
  single-graph regression against v1.2.0, registry and authorization overhead,
  snapshot and restore time and transient memory per engine, time-to-ready
  with snapshot versus full rebuild (the P1 comparison), Q3 and the carried
  items whose code path changed.

## 12. Scope decisions and open review items

### 12.1 Approved scope decisions for v1.3.0 (maintainer, 2026-11-29)

These decisions are approved and bind every work package. Changing one needs a
new maintainer decision recorded here.

| ID | Topic | Decision |
| --- | --- | --- |
| Q1 | Existing routes | The existing endpoints also go through the registry, on an internal default graph (section 7.4). The existing HTTP contract is kept. There is one implementation of the graph rules; its cost is measured in the final qualification #187 |
| Q2 | Tokio dependency | `tokio` is approved in `knotrel-runtime` with the `sync` feature only, for synchronization primitives. HTTP and networking stay in the server; `knotrel-storage` stays synchronous |
| Q3 | Snapshots of `direct` graphs | In v1.3.0 snapshots are enabled only with `external` authority. `direct` + `snapshot` is rejected explicitly: without a durable log, a restore could lose writes that were already acknowledged. The `direct` case is revisited with the WAL in #158 |
| Q4 | Limits and quotas | Connections, the maximum request body size and import permits stay process-global. Operation admission is per graph and quotas are per tenant, so creating more graphs does not multiply the concurrent imports the server allows |
| Q5 | Snapshot configuration | For the default graph, `KNOTREL_SNAPSHOT_DIR` is approved as an opt-in; when absent, persistence stays `none`. The first version takes snapshots **on demand** only; periodic scheduling may be added later. After a restore, the feeder barrier is still required before the graph is declared ready |
| Q6 | `GraphId` format | One format: the prefix `g_` followed by a lowercase, hyphenated UUID v4 (for example `g_3f2b8c1e-…`). The server generates it and clients treat it as an opaque identifier. The format is recorded in the OpenAPI together with the new routes |
| Q7 | Crate stability | The public APIs of `knotrel-storage` and `knotrel-runtime` are classified **Experimental** in `docs/stability.md`. Stability is re-evaluated after experience with WAL and residency; promotion requires an explicit decision |
| Q8 | TLS and mTLS | v1.3.0 delegates TLS and any mTLS to the gateway (section 9.3). Native termination in `knotrel-server` is evaluated in backlog issue #223, linked to this ADR and to #185 |
| Q9 | First auth implementation | The first optional implementation shipped is the identity verified by the trusted gateway. The gateway must overwrite client identity headers, and the listener that accepts them must be reachable only from the gateway (section 9.3). The default keeps today's behavior. Static tokens and JWT/OIDC are later developments |

### 12.2 Implementation details still open for review in the work packages

These are not decided by this ADR. Each is settled in the design note of the
package named, reviewed with it, and must stay within section 12.1.

| Package | Open details |
| --- | --- |
| WP-S (#157) | Exact binary encoding and whether it reuses a serialization crate; checksum algorithm; the final signatures of `SnapshotStore`, `ImageSource`, `ImageSink` and `StoreError` (section 6.3 gives their shape only); `prune` default |
| WP-R (#156) | Per-tenant quota defaults; the deletion drain deadline; how pinned handles and per-graph fail-stop are exposed; the re-expression of `KNOTREL_MAX_CONCURRENT_QUERIES` per graph, with its future decided with #87 |
| WP-A (#185) | Identity header names and reserved prefix; configuration names of the trusted-gateway authenticator; whether a peer allowlist or a gateway-signed header is added as defense in depth; the exact 401/403 error codes |
| WP-G (#155) | Route list, pagination, conditional update headers, idempotency key, error codes and metadata byte limit, all in `docs/openapi.yaml`; console impact report |
| WP-P (#157) | The name of the on-demand snapshot operation and its route; how the restored source position is announced to the feeder and how the session and `delivery_sequence` restart (integration contract update) |
| WP-Q (#187) | Cells, criteria and thresholds, frozen before collection in knotrel-benchmarks |

## 13. Consequences

- The core stays as it is; v1.3.0 has no core performance cells unless a change
  request to section 4 is approved.
- The server's `service.rs` is split: graph state, lifecycle and admission
  move to `knotrel-runtime`; HTTP stays. This is the largest refactor of the
  release and is owned by WP-R.
- Two new published crates and one new on-disk format, all Experimental in
  v1.3.0.
- Single-graph users see no change in behavior or configuration. Multi-graph
  and snapshot users opt in explicitly.
- Authentication becomes possible through an extension point while the
  supported exposures stay E1–E3.

## 14. Traceability

| Source | Covered by |
| --- | --- |
| #154 acceptance: dependency direction, private formats | Sections 3, 4, 6.2 |
| #154: authority, persistence, residency, valid combinations, rejection | Section 5 |
| #154: single writer, atomic batches, acknowledgment, revision, readiness | Section 5.3 |
| #154: mode migration with quiescence; snapshot never implies freshness | Sections 5.4, 6.4 |
| #154: preserve API behavior; ADR, capability matrix, compatibility tests | Sections 5.1, 7.4, 11 |
| P1 (persistence scope, acknowledgment positions) | Sections 5.1, 5.3; measured comparison in #187 |
| P2 (canonical engine-independent image) | Sections 6.1, 6.2 |
| P4 (source-aware recovery) | Section 6.4 |
| P5 (fault injection, platform assumptions) | Sections 6.4, 11 |
| M8.2–M8.5 (#185) | Section 9 |
| D9 (does snapshot-only suffice; value of AOF) | Section 5.1: snapshot only in v1.3.0, log deferred to #158; measured comparison in #187 |
| D10 (storage guarantees: filesystems, sync policy, loss window, disk budget, errors) | Section 6.4 |
