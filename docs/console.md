# Knotrel Console

The Knotrel Console is a browser tool for exploring, querying and diagnosing
one Knotrel server, modeled on the workflow of data browsers such as Redis
Insight:

- **Browser:** list nodes and edges without knowing their IDs, filter by state,
  find an exact ID, inspect a node's incident edges and act on the selection.
- **Workbench:** connectivity and state queries, a batch editor validated against
  the contract, raw responses, saved requests, console history and `curl`
  equivalents.
- **Performance:** request and error rates, admission rejections, latency and
  saturation computed from `/metrics`.
- **Graphs** (new in 1.3, needs server 1.3): a read-only list of the experimental
  graph resources owned by your tenant.
- **Overview** and, for source-managed servers, **Synchronization.**

![Browser: the node list fills the height; the selected node shows its state, neighbors and a connectivity check](images/console/browser.jpg)

> **Status: released (1.9.0, 2027-01-02)**, together with server 1.9.0.
> Image `ghcr.io/knotrel/knotrel-console:1.9.0`; archive on the
> [GitHub Release v1.9.0](https://github.com/knotrel/knotrel/releases/tag/v1.9.0).

The console is a static React application, released as its own artifacts
(never inside the Rust crates or binary) and distributed in two forms:

| Distribution | Use | Status |
| --- | --- | --- |
| Container image `ghcr.io/knotrel/knotrel-console:<version>` | Run next to Knotrel, locally or on a server | Primary; published since 0.8.0 |
| Static archive `knotrel-console-<version>.tar.gz` (+ `.sha256`) on the GitHub Release `v<version>` | Host behind an existing web server or gateway | Primary; published since 0.8.0 |
| npm package with a local launcher | `npx` quick start | Deferred (separate increment) |

The server binary, the console image and the archive are independent
artifacts. Cargo builds and server installations never need Node.js, and the
Rust binary embeds no console assets.

## Server flags, in short

The console works with any server. Three optional server flags unlock more of
it. Each is off by default because each has a cost that not every
deployment wants to pay.

| Flag | What it unlocks in the console | Cost when on | Off (default) |
| --- | --- | --- | --- |
| `KNOTREL_INSPECTION=true` | Browser: lists of nodes and edges, node detail, incident edges | Up to about 20 bytes per node and a few percent slower node creation (measured: 2–5 %) | No cost. The browser explains how to turn it on; queries and operations still work. |
| `KNOTREL_TOPOLOGY_LIFECYCLE=true` | Active/inactive nodes, enabled/disabled edges, removal, the related filters | Roughly twice the graph memory; `compact-bfs` (and `cluster-forest` from 1.1) | Every node is active and every edge effective; those actions are hidden. |
| `KNOTREL_METRICS_ENABLED=true` | Performance page, feeder lease on the Synchronization page | Exposes `/metrics` (no authentication, like every route) | The pages say metrics are disabled. |

Incident edges and the edge list also need the `compact-bfs` engine (the
default): the experimental engines cannot list neighbors.

The Compose example turns all three on. Measured costs:
[inspection cost check](console-inspection-costs.md).

## Choose a path

- **[Local start with Docker](#local-start-with-docker):** a few commands start
  a server and the console on loopback.
- **[Install in your environment](#install-in-your-environment):** serve the
  static archive from your gateway, with your TLS and access control.

## Local start with Docker

Requirements: Docker with Compose. From a checkout of this repository:

```sh
docker compose -f console/deploy/compose.yaml up --build
```

Open <http://127.0.0.1:7380/>. The example starts a standalone server with
lifecycle support, inspection and metrics enabled. `console/scripts/start-local.sh`
and `stop-local.sh` wrap the same commands; `console/scripts/seed-demo.sh` loads a
small demo network, since the graph starts empty. Only the console port is published, on loopback;
the server is reachable only from the console container. Graph state is in
memory and lost when the server stops. Stop with Ctrl+C, then:

```sh
docker compose -f console/deploy/compose.yaml down
```

To use the console with a server you already run, start only the console
image (or an image built with
`docker build -t knotrel-console:dev console`):

```sh
docker run --rm -p 127.0.0.1:7380:8080 \
  -e KNOTREL_CONSOLE_UPSTREAM=http://host.docker.internal:8080 \
  --read-only --tmpfs /tmp --cap-drop ALL \
  ghcr.io/knotrel/knotrel-console:1.2.0
```

The server must be reachable from the container. A server bound to the host's
loopback is not reachable through `host.docker.internal` on Linux. Prefer a
shared Docker network, as in the Compose example. Do not expose an
unauthenticated server just to reach it.

### Container configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `KNOTREL_CONSOLE_UPSTREAM` | required | Server base URL, `http(s)://host[:port][/path]`, no credentials, query or trailing slash. Fixed for the container's lifetime. |
| `KNOTREL_CONSOLE_LISTEN` | `8080 [::]:8080` | Addresses the container listens on (space separated: port, `IPv4:port` or `[IPv6]:port`). Set `127.0.0.1:8080` when a gateway shares the container's network namespace, so only the gateway can reach it. The image's health check uses `127.0.0.1:8080`. |
| `KNOTREL_CONSOLE_SERVER_NAMES` | `localhost 127.0.0.1 [::1]` | Accepted `Host` names (space separated). Requests for any other host get 421. Add the public name when a gateway forwards to the container. |
| `KNOTREL_CONSOLE_SERVER_LABEL` | the upstream URL | Server name shown in the connection indicator (display only). |
| `KNOTREL_CONSOLE_FORWARD_GATEWAY_IDENTITY` | `off` | `on` relays `X-Knotrel-Auth-Subject`, `-Tenant` and `-Roles` to Knotrel; `off` sends no `X-Knotrel-Auth-*` header at all. Any other value stops the container. Enable it only behind an authenticating gateway that is the only client able to reach the console ([Gateway-verified identity](#gateway-verified-identity)). |
| `KNOTREL_CONSOLE_UPSTREAM_TIMEOUT` | `35s` | Upstream send/read timeout. It exceeds the server's 30 s request timeout so that the server's `request_timeout` is reported when it applies. |

Every console variable is named `KNOTREL_CONSOLE_*`. The server reserves that
prefix for the console and ignores it, so one environment file can serve both
containers ([startup configuration](http-api.md#startup-configuration-and-engine-selection)).

**Deprecated aliases.** Before 1.0 the upstream variables were named
`KNOTREL_UPSTREAM` and `KNOTREL_UPSTREAM_TIMEOUT`; the new names are new in
1.0.0, and console images up to 0.9.x accept only the old ones.
The console still accepts the old names, throughout the 1.x series, as
aliases of `KNOTREL_CONSOLE_UPSTREAM` and `KNOTREL_CONSOLE_UPSTREAM_TIMEOUT`;
their removal follows the [deprecation rule](compatibility.md#4-deprecation).
For each pair, where an empty value counts as not set:

| New name | Alias | Result |
| --- | --- | --- |
| set | not set | The new name is used. |
| not set | set | The alias's value is used; a deprecation warning is written to stderr at startup. |
| set | set, same value | The new name is used; a deprecation warning is written to stderr at startup. |
| set | set, different value | The container refuses to start and names both variables. |
| not set | not set | The default applies (`KNOTREL_CONSOLE_UPSTREAM` is required: the container refuses to start). |

Refusing different values, rather than letting one name win, keeps an
outdated alias left in an environment file from silently redirecting, or
being silently overridden for, the console's only upstream.

Invalid values stop the container at startup, including any value that contains a line feed or a carriage return (every value must be a single line). The image runs nginx as uid
101, listens on port 8080, works with a read-only root filesystem and a tmpfs
at `/tmp`, and has a health check on `/healthz`. That endpoint reveals nothing
about the server.

## Install in your environment

1. Download `knotrel-console-<version>.tar.gz` and its `.sha256` from the
   GitHub Release `v<version>` (the same release as the server), then verify
   and extract them:

   ```sh
   sha256sum -c knotrel-console-0.8.0.tar.gz.sha256
   tar -xzf knotrel-console-0.8.0.tar.gz
   (cd knotrel-console-0.8.0 && sha256sum -c SHA256SUMS)
   ```

2. Serve `knotrel-console-<version>/html/` as static files.
3. On the **same origin**, forward exactly these routes to one Knotrel server,
   stripping the `/api` prefix:

   | Console request | Server request | Used by |
   | --- | --- | --- |
   | `GET /api/health`, `GET /api/ready` | `GET /health`, `GET /ready` | Overview |
   | `GET /api/v1/info`, `GET /api/v1/stats` | `GET /v1/info`, `GET /v1/stats` | Overview, Browser counts |
   | `POST /api/v1/operations` | `POST /v1/operations` | Queries and operations |
   | `POST /api/v1/batch` | `POST /v1/batch` (allow 1 MiB bodies) | Workbench batches |
   | `GET /api/v1/nodes`, `GET /api/v1/nodes/{id}`, `GET /api/v1/nodes/{id}/edges`, `GET /api/v1/edges` | Same paths without `/api` | Browser |
   | `GET /api/metrics` | `GET /metrics` | Performance, Synchronization |
   | `GET /api/v1/graphs`, `GET /api/v1/graphs/{graph_id}` | Same paths without `/api` | Graphs (new in 1.3, server 1.3) |

   Forward nothing else: feeder endpoints must not be reachable through the
   console origin, and graph resources only with `GET`
   ([graph resources](#graph-resources)). Do not retry upstream requests (`proxy_next_upstream off`
   in nginx): a retried mutation could be applied twice.
4. Put TLS and access control in front of both the UI and `/api`. Forward
   no client headers except `Accept`, `Content-Type` and, for a server with
   `KNOTREL_AUTH=gateway-identity`, the three identity headers your gateway
   sets itself ([gateway-verified identity](#gateway-verified-identity)).
5. Optionally serve `console-config.json` next to `index.html`, for example
   `{"serverLabel":"knotrel-prod-1"}`, to show which server the gateway uses.

The archive includes `nginx/knotrel-console.conf`, a commented nginx example.
The console uses the relative prefix `api/`, so the same build works at `/` or
under a sub-path, with no rebuild per installation.

### Optional gateway signal

The bundled container sets `X-Knotrel-Console-Proxy` on answers it generates
itself. Your gateway may set it too:

| Value | Meaning | How the console treats a mutation |
| --- | --- | --- |
| `upstream_unreachable` | No byte reached the server (connection refused or connect timeout). | Not delivered (rejected). |
| `upstream_failed` | The connection failed after the request may have been sent. | Outcome uncertain. |
| `upstream_timeout` | No answer within the gateway timeout. | Outcome uncertain. |
| `rejected` | The gateway refused the request (route, method, origin, size). | Rejected. |

Without the header, a gateway error is shown as its plain HTTP status. A 5xx
answer to a mutation is then treated as uncertain.

## Trust boundary

- **The console adds no authentication.** Neither does the Knotrel API. Anyone
  who can load the console can read the graph and, on a standalone server, change
  it. Expose it only through a gateway that provides TLS and access control, or
  keep it on loopback for one trusted user.
- **The upstream is fixed by operator configuration.** The browser cannot name a
  server. Only the allowlisted routes are forwarded (the console's reads,
  operations, batches, inspection routes, `/metrics` and the two graph
  resource reads), without cookies, `Authorization` or forwarding headers.
  Feeder routes are never forwarded, and neither is any graph resource change.
- **Identity headers** (new in 1.3, for `KNOTREL_AUTH=gateway-identity`): the
  container relays exactly `X-Knotrel-Auth-Subject`, `X-Knotrel-Auth-Tenant`
  and `X-Knotrel-Auth-Roles`, and drops every other `X-Knotrel-Auth-*`
  header. It does not authenticate anyone: the gateway in front of it must
  set the three headers, and only that gateway may reach the console
  ([gateway-verified identity](#gateway-verified-identity)).
- **Browser-origin attacks.** Binding to loopback does not stop a malicious web
  page from sending requests to `127.0.0.1`. The container answers only requests
  whose `Host` is an accepted name (421 otherwise), which defeats DNS rebinding.
  It rejects API requests whose `Origin` names another host or whose
  `Sec-Fetch-Site` is not `same-origin`, which defeats cross-site request forgery.
  A strict Content Security Policy forbids inline scripts and framing.
- **Bounds.** Request bodies are limited to 64 KiB (1 MiB for batches, the
  server's own limit). Upstream connect (5 s), send
  and read timeouts are bounded. Upstream responses are not size-limited by the
  container; the server's own responses are small.
- **Logs.** The container logs client address, method, path without query string,
  status, size and duration. It never logs bodies, headers (identity headers
  included), cookies or credentials.
- **Server-provided text** (error messages) is always rendered as text, never
  as HTML.

## Servers that require client certificates

The console cannot connect to a server with
[`KNOTREL_AUTH=client-certificate`](http-api.md#client-certificates) (new in
1.9): it has no certificate to present, so every connection fails the TLS
handshake.

## Gateway-verified identity

New in 1.3 ([#226](https://github.com/knotrel/knotrel/issues/226)).
With `KNOTREL_AUTH=gateway-identity` the server authenticates every request,
probes and metrics included, from the identity headers a trusted gateway sets
([deployment requirements](deployment.md#gateway-verified-identity),
[wire contract](http-api.md#authentication-opt-in)). The console works with
it as follows.

- **Off by default.** Unless `KNOTREL_CONSOLE_FORWARD_GATEWAY_IDENTITY=on`,
  the container sends no `X-Knotrel-Auth-*` header to Knotrel, whatever the
  client sends: the three identity headers are set empty and every other
  client header is dropped. Against a server with `gateway-identity`, every
  console API call then gets Knotrel's 401.
- **Forwarding when enabled.** With the variable set to `on`, the container
  forwards exactly `X-Knotrel-Auth-Subject`, `X-Knotrel-Auth-Tenant` and
  `X-Knotrel-Auth-Roles` on every API route. Every other header with the
  reserved `X-Knotrel-Auth-` prefix is dropped, like every other client
  header. An absent header stays absent. Knotrel ignores the three while the
  extension is off.
- **Who sets them.** The container relays the values it receives; it never
  authenticates and never invents an identity. Put the authenticating gateway
  in front of it. The archive's example gateway (`nginx/knotrel-console.conf`)
  *is* the authenticating gateway: it sets the three headers from its own
  authentication result (empty until you configure it, so nothing is sent by
  default) and never copies them from the client.
- **Both trust conditions apply to the console too.** (1) The authenticating
  gateway overwrites all three headers on the console location (UI and
  `/api/`), as on every other location; nginx inherits `proxy_set_header`
  only into locations that set none, so include them there explicitly
  (example: [`examples/gateway/identity-headers.conf`](../examples/gateway/identity-headers.conf)).
  (2) The console listener is reachable only by that gateway. Anyone who can
  reach the console directly can claim any identity, exactly as with a direct
  connection to Knotrel. See [Making the console reachable only by the
  gateway](#making-the-console-reachable-only-by-the-gateway).
- **Repeated headers.** nginx joins a header sent twice into one
  comma-separated value before relaying it, so the console cannot reproduce
  Knotrel's refusal of repeated identity headers. Condition 1 prevents it:
  a gateway that overwrites the headers sends each exactly once. The gateway
  example's smoke test checks this end to end: with forged or duplicated
  client values, the upstream receives only the gateway's identity.
- **Roles the console needs.** `probe` for the connection indicator and
  readiness, `read` for configuration, statistics, queries and the graph
  list, `inspect` for the Browser, `mutate` (with `read`) for topology
  changes, `metrics` for Performance and Synchronization. The graph list also
  needs a tenant (`X-Knotrel-Auth-Tenant`).
- **Errors.** A request without a valid identity is shown as *Not
  authenticated (401)* with a hint to open the console through the
  authenticating gateway; a missing role (or, for graphs, a missing tenant) as
  *Not allowed (403)*. The Overview lists either condition under attention.
  Nothing is retried, and the browser never sends identity headers itself.

### Making the console reachable only by the gateway

Pick one; check it from another host or container before enabling the relay.

- **Shared network namespace, loopback listener** (the
  [gateway example](deployment.md#gateway-with-tls-and-authentication)): run
  the gateway with `network_mode: service:<knotrel or console>`, set
  `KNOTREL_CONSOLE_LISTEN=127.0.0.1:8080` and publish only the gateway's TLS
  port. Other containers on the network and other hosts cannot connect.
- **Private network:** put the console and the gateway alone on a Docker
  network (or Kubernetes namespace) with `internal: true` / a
  `NetworkPolicy` that admits only the gateway's pods, and publish no console
  port (`ports:` absent, no `-p`).
- **Host firewall:** if the console must listen on a host interface, bind it
  to that interface only and allow its port from the gateway's address alone.

Never publish the console port on a public interface while the relay is on.
A quick check, from a container on the same network but outside the trusted
set: `wget -T 3 http://<console>:8080/healthz` must fail.

## Graph resources

New in 1.3 ([#238](https://github.com/knotrel/knotrel/issues/238)).
The experimental graph resource routes (`/v1/graphs`,
[graph resources](http-api.md#graph-resources-experimental-new-in-13)) are
partly available through the console.

**Forwarding decision ([#238](https://github.com/knotrel/knotrel/issues/238)).** The console gateway (the
container and the archive's example gateway) forwards only the read routes:

| Route | Forwarded | Otherwise |
| --- | --- | --- |
| `GET /v1/graphs` (with `limit`, `after` and `tenant` as sent) | yes | |
| `GET /v1/graphs/{graph_id}` (identifier `g_` and a UUID) | yes | other paths below `/api/v1/graphs/` get 404 from the gateway |
| `POST /v1/graphs`, `PATCH` and `DELETE /v1/graphs/{graph_id}` | no | 405 from the container (`X-Knotrel-Console-Proxy: rejected`), 403 from the archive's example gateway |

This matches the rest of the allowlist: the console forwards read-only routes
plus queries and operations on the default graph, and creating, changing or
deleting graphs needs the `graph-admin` role and stays with administrative
clients. The `tenant` parameter is passed on: Knotrel honors it only for a
principal with `tenant-admin` (and answers 422 without authentication).

**Graphs page.** A read-only list of the caller's tenant's graphs, paged with
the server's cursor (`limit=50`, then `after` = the previous `next_after`,
until `next_after` is `null`; at most 1000 rows are kept), with name, ID,
status, environment, engine and creation time. Selecting a graph reads its
record again (`GET /v1/graphs/{graph_id}`) and shows every field, including
metadata. Server text is rendered as text. Without authentication the list
shows the local tenant's graphs. A server older than 1.3 answers 404 and the
page says graph resources need server 1.3.

**Out of scope.** Browsing a graph's nodes and edges: server 1.4 adds the
per-graph data routes (`/v1/graphs/{graph_id}/...`, G2 of
[#155](https://github.com/knotrel/knotrel/issues/155)), but the console does
not use them and the container gateway does not forward them, so the Browser,
Workbench and the other pages keep acting on the default graph, which is not
a graph resource and is never listed. Forwarding them is a security change
of the gateway list. Graph management (create, change, delete) is not
offered.

## Cluster mode

New in 1.5, experimental. In [cluster mode](cluster-deployment.md) the
console still talks to the one server its gateway is configured for, and
never to another node by itself.

- **Overview.** The Server tile shows the node's identifier and client URL
  from the `cluster` object of `GET /v1/info`. Without cluster mode nothing
  is shown.
- **Graphs page.** Any node lists the tenant's graphs of the whole cluster.
  A graph's status is the owner's own value only on the owner node: on
  another node it shows Loading until the creation is confirmed and Active
  afterwards.
- **Owner hints.** An answer 421 `graph_not_owned` shows the owner's node,
  client URL and epoch, as text, with the explanation that nothing was
  changed. The console does not follow the hint: sending requests to
  another origin would bypass its gateway's fixed upstream. To work with
  that graph, use a console or a client connected to the owner node. Every
  node answers the routes the console uses, so such an answer is rare.
- **Other cluster answers** (503 `graph_moving`, `graph_owner_unavailable`
  and `commit_unconfirmed`) are explained like any server error. The
  console never retries a mutation by itself.

## Capabilities and API mapping

Every value comes from these endpoints. Values the API does not expose are
shown as "Unavailable", with the reason; they are never inferred.

| View | Endpoint | Fields used |
| --- | --- | --- |
| Overview | `GET /health`, `GET /ready`, `GET /v1/info`, `GET /v1/stats` | Liveness, readiness label, mode, engine, `topology_lifecycle`, `inspection`, counts, capacity; attention items derived from these and from metrics availability |
| Browser: lists | `GET /v1/nodes`, `GET /v1/edges` | Pages of nodes (ID, `active`, `degree`) and edges (`enabled`, `effective`), cursors, version headers per page |
| Browser: counts | `GET /v1/stats` | `node_count`, `active_node_count`, `edge_count`, `enabled_edge_count`, `effective_edge_count` |
| Browser: node detail | `GET /v1/nodes/{id}`, `GET /v1/nodes/{id}/edges` | Flags, registered degree, incident edges with `enabled`/`effective` |
| Browser: edge detail | `edge_state` via `POST /v1/operations`, `GET /v1/nodes/{id}` for both endpoints | Desired state (`enabled`) and effectiveness with the endpoints' `active` flags |
| Browser and Workbench operations | `POST /v1/operations`, `POST /v1/batch` | `changed`, error envelopes, per-operation batch results, `X-Knotrel-State-Version` |
| Workbench queries | `POST /v1/operations` | `connected`, `node_state`, `edge_state` and the version headers of the same response |
| Performance | `GET /metrics` | `knotrel_http_requests_total`, `knotrel_http_request_duration_seconds`, `knotrel_requests_rejected_total` (by `reason` and, from 1.0.0, `lane`), `knotrel_requests_outcome_uncertain_total`, `knotrel_graph_jobs_outstanding` and `knotrel_graph_job_capacity` (one row per `lane` from 1.0.0, each lane's outstanding count over that lane's capacity; one unlabelled row for earlier servers), job queue/lock-wait/execution histograms |
| Graphs | `GET /v1/graphs`, `GET /v1/graphs/{graph_id}` | `id`, `name`, `status`, `environment`, `engine`, `mode`, `tenant`, `created_at`, `revision`, `description`, `metadata`; cursor `next_after` |
| Synchronization | `GET /v1/stats`, `GET /ready`, `GET /v1/info`, `GET /metrics` | `sync_status`, `generation`, `source_position`, state version, readiness label, `knotrel_feeder_lease_remaining_seconds`, `knotrel_feeder_last_applied_age_seconds` |

Not exposed, so shown as unavailable:
- the server software version;
- per-request server processing time (only aggregate job histograms exist);
- source lag (an opaque source position cannot be subtracted from a local
  revision);
- a request ID (the server logs one but does not return it).

### Mode and capability rules

| Server | Queries | Topology operations |
| --- | --- | --- |
| Standalone, lifecycle off | `connected` | `add_node`, `link`, `cut` |
| Standalone, lifecycle on (`compact-bfs`) | `connected`, `node_state`, `edge_state` | all six, including permanent removal (typed confirmation) |
| Source-managed | `connected` (and `node_state`/`edge_state` with lifecycle) | none. Changes belong in the authoritative source and its feeder. The console never sends session, heartbeat, import, event, gap or barrier requests. |

Unsupported actions are disabled with an explanation. They are not hidden
silently.

## Screens

Screenshots of the demo network (`console/scripts/seed-demo.sh`) at 1280×720.
To refresh them, start the local stack, load the demo network and run
`node console/scripts/capture-screenshots.mjs`; the script only runs queries.

**High-degree node.** Neighbors are paged in a bounded box, so the
connectivity check stays in view.

![Node 100 with 150 neighbors, paged 25 at a time](images/console/browser-hub.jpg)

**Edges and the light theme.** The state filter lists edges that do not carry
connectivity; the detail shows the desired state, effectiveness and both
endpoints.

![Edge list filtered to not effective, with edge 2–3 selected, in the light theme](images/console/browser-light.jpg)

**Connection details.** The server (backend) and the console host the browser
talks to (frontend) are shown separately.

![Connection panel open over the browser](images/console/connection.jpg)

**Workbench.** Queries, a validated batch editor, saved requests and the console
history.

![Workbench with a connectivity query result](images/console/workbench.jpg)

**Performance.** Rates and server-side latency per route, computed from
`/metrics` scrapes taken by this tab.

![Performance page with request rates and latency per route](images/console/performance.jpg)

**Overview.** Connection, readiness, server configuration, graph counts and
what needs attention.

![Overview page](images/console/overview.jpg)

## Behavior

- **Layout.** The top bar holds the pages, the connection indicator and the
  theme switch (dark by default, light on request; the choice is kept in this
  browser). The connection indicator names the server and opens a panel that
  separates the server (backend: name, mode, engine, flags, instance) from the
  console host the browser talks to (frontend: address, version, deployment).
- **Browser layout.** A compact toolbar (Nodes/Edges with counts, go to an ID,
  state filter, reload, New node), a table that fills the available height,
  and a detail pane on the right whose width can be dragged or set with the
  arrow keys (kept in this browser). The node detail shows identity and state
  first, then neighbors in a bounded, paged box (25 per page), then a
  connectivity check from that node. Rare or destructive actions (remove a
  node, cut an edge) sit in a menu; technical explanations sit in info tips.
- **Browser lists are paged, never complete downloads.** Pages of 100 are loaded
  on demand, up to 5000 rows; empty pages produced by the server's scan budget
  are followed automatically (up to five per click). Each page is a coherent
  read with its own version headers, but the list is not a snapshot: elements
  present for the whole traversal appear exactly once, and elements changed
  meanwhile may or may not appear. If the instance or generation changes
  between pages, the list is flagged as mixing graphs and offers a restart.
  Lists are not refreshed automatically; after an operation from the console
  the list is marked as possibly out of date.
- **Selections and filters are in the URL** (`#/browser?view=edges&state=disabled&edge=1-2`),
  so a view can be shared and survives navigation between pages.
- **Contextual operations** are offered only when the mode and configuration
  allow them, with the reason otherwise. After each mutation the affected detail
  is read again; a node or edge that no longer exists is reported as such.
- **Batches** are validated before sending (shape, node IDs as strings within
  u64, self-loops, lifecycle and mode restrictions). Results are shown per
  operation as the server returns them: there is no rollback and no isolation
  beyond the single lock acquisition the server documents.
- **Console history** lists the requests sent from this browser tab (in memory,
  last 100). It is not the server's activity log and not an audit trail.
  **Saved requests** are kept in this browser's storage and contain no
  credentials. **Copy as curl** targets the console origin, never the upstream.
- **Performance** numbers come only from scrapes taken by this tab (every 5 s
  while visible, at most 15 minutes kept). Rates use reset-corrected counter
  increases and flag resets; latency quantiles are estimated from histogram
  bucket deltas over the chosen window. When `/metrics` answers 404, polling
  stops and the view says metrics are disabled.

- **Exact values.** Responses are parsed losslessly: JSON numbers keep their
  source text. Generations, counts and limits are shown as exact decimal strings,
  and node IDs and revisions are never converted to a JavaScript `number`. Node
  IDs must be ASCII digits up to 18446744073709551615. They are sent exactly as
  typed; the server normalizes leading zeroes, and the form says so.
- **Runtime validation.** Generated OpenAPI types describe shapes only. Every
  response is validated at runtime. Malformed or incompatible responses are
  reported as such. Unknown error codes are shown with their code, not dropped.
- **Independent reads.** The overview refreshes liveness, readiness,
  configuration and statistics as four independent requests, every 5 s while the
  page is visible. Each is shown with its own time and browser round-trip. Only
  `/v1/stats` and its headers form one coherent server snapshot; the page never
  claims that separate reads are atomic.
- **Bounded polling.** Refreshes never overlap. A manual refresh cancels the
  obsolete one. After errors the interval doubles up to 60 s. Polling pauses
  while the tab is hidden and refreshes immediately when it is shown again. Data
  older than three intervals, or from before a failed refresh, is marked stale.
- **Durations.** Displayed durations are browser round-trips. The API reports
  no server execution time.
- **Mutations.** Each mutation is sent once and never retried automatically.
  Outcomes are *effective* (`changed: true`, with the new state version), *no-op*,
  *rejected* (structured error or not delivered) or *uncertain*: a timeout,
  connection loss after sending, server `request_timeout` or an undecodable
  success. A timeout is not a rollback. After every mutation from the Browser
  the affected node or edge is read again, which shows the actual state when the
  outcome was uncertain.
- **Restarts.** A change of `X-Knotrel-Instance-Id` is announced. Earlier
  results describe the previous, in-memory instance.

## Compatibility

**Versioning rule.** The console, `knotrel-server` and `knotrel-core` share
one version number (lockstep) and are released together; use the console with
the server of the same version. With the previous server minor the console
still works except for features the server lacks. Console 0.9 was verified
against server 0.8.0 and 0.9.0. Console 1.0.0 was verified on 2026-11-24
against the server built from the release commit, which reports version
`1.0.0` in `knotrel_build_info`, and against server 0.9.0 built from tag `v0.9.0`
(browser tests, Chromium and Firefox, 14 of 14 on each browser for each
server); with server 0.9 the Performance page shows one unlabelled admission
row, because per-lane metrics start with server 1.0.0. Console 1.1.0 was
verified on 2026-11-25 against the server built from the release branch
(version 1.1.0) and against the published server v1.0.0 (release asset for
macOS arm64, checksum verified): browser tests, Chromium and Firefox, 28 of
28 against each server. Server 0.9 was not tested again with console 1.1, so
it is outside the 1.1 range; console 1.0 keeps its range. Console 1.2.0 was
verified on 2026-11-29 against the server built from the release branch
(version 1.2.0 in `knotrel_build_info`) and against the published server
v1.1.0 (release asset for macOS arm64, checksum verified): browser tests,
Chromium and Firefox, 28 of 28 against each server. Server 1.0 was not tested
again with console 1.2, so it is outside the 1.2 range; console 1.1 keeps its
range. Console 1.4.0 was verified on 2026-12-04 against the server built from
the release branch (version 1.4.0) and against server 1.3.0 built from tag
`v1.3.0` (`3db99e5`): browser tests, Chromium and Firefox, 38 of 38 against
each server. Server 1.2 was not tested again with console 1.4, so it is
outside the 1.4 range; console 1.3 keeps its range. Console 1.5.0 was
verified on 2026-12-09 against the server built from the release branch
(version 1.5.0 in `knotrel_build_info`) and against server 1.4.0 built from
tag `v1.4.0` (`b9f8bb6`): browser tests, Chromium and Firefox, 38 of 38
against server 1.5.0. Against server 1.4.0, 37 of 38 passed in the first
run; the remaining keyboard test (focus in a node's action menu, Chromium)
passed in each of three reruns, and on Firefox in the same run. Server 1.3
was not tested again with console 1.5, so it is outside the 1.5 range;
console 1.4 keeps its range. Console 1.6.0 was verified on 2026-12-11
against the server built from the release branch (version 1.6.0, `833d07a`)
and against server 1.5.0 built from tag `v1.5.0` (`0eba04d`): browser tests,
Chromium and Firefox, 38 of 38 against each server. Server 1.4 was not tested
again with console 1.6, so it is outside the 1.6 range; console 1.5 keeps its
range. Console 1.7.0 was verified on 2026-12-15 against the server built from
the release branch (version 1.7.0, `d725a1e`) and against server 1.6.0 built
from tag `v1.6.0` (`33ee0d6`): browser tests, Chromium and Firefox, 38 of 38
against each server. Server 1.5 was not tested again with console 1.7, so it
is outside the 1.7 range; console 1.6 keeps its range. Console 1.8.0 was
verified on 2026-12-28 against the server built from the release branch
(version 1.8.0, `1620ca1`) and against server 1.7.0 built from tag `v1.7.0`
(`cc2883c`): browser tests on Linux, Chromium and Firefox, 38 of 38 against
each server. Server 1.6 was not tested again with console 1.8, so it is
outside the 1.8 range; console 1.7 keeps its range. Console 1.9.0 was
verified on 2027-01-01 against the server built from the release branch
(version 1.9.0, `7ed834f`) and against server 1.8.0 built from tag `v1.8.0`
(`5975a87`): browser tests on Linux, Chromium and Firefox, 38 of 38 against
each server. Server 1.7 was not tested again with console 1.9, so it is
outside the 1.9 range; console 1.8 keeps its range.

Within a supported server version, the server flags decide what is available;
see [Server flags, in short](#server-flags-in-short).

The console declares the server versions it supports in
`console/package.json` (`knotrel.supportedServer`, currently
`>=1.8.0 <1.10.0`): servers 1.8.x and 1.9.x, the same and the previous
minor. The range is read with npm (node-semver) rules, under which it admits
no prerelease.
It also records the SHA-256 of the `docs/openapi.yaml` revision it was
generated from (`knotrel.openapiSha256`), which the archive's
`console-manifest.json` repeats. CI fails when the generated types or that
digest are stale. Browser tests run against the server built from the same
commit. The server exposes no software version, so the console cannot check
compatibility at runtime; it reports incompatible responses instead.

## Verified platforms and limitations

| Area | Coverage |
| --- | --- |
| Browsers | Playwright against real servers on Linux: Chromium and Firefox (CI matrix). Locally also macOS. WebKit/Safari is not tested. |
| Container | Linux runners (amd64); the release builds linux/amd64 and linux/arm64, and smoke-tests the amd64 image. |
| Static build and archive | Built and unit-tested on Linux, macOS and Windows. CI checks that the three archives are byte-identical. |
| Accessibility | axe-core checks (WCAG 2 A/AA, serious and critical findings fail) and keyboard-only flows. This is not a full manual audit. |

Out of scope: global graph visualization (a local neighborhood view is not
implemented yet), path reconstruction, multi-server management, bulk import,
log streaming or search, a request profiler, historical metrics, an audit
system, authentication in the console itself (it relies on the gateway in
front of it), persistence, graph management (create, change, delete) and
browsing the data of graph resources.

## Development

See [console/README.md](../console/README.md) for commands and
[docs/releases/console-release.md](releases/console-release.md) for the
release procedure.
