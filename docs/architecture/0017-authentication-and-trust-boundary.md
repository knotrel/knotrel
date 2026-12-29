# ADR 0017: authentication and trust boundary

Status: Accepted on 2026-11-29 (knotrel/knotrel#224). Scope decisions Q8
and Q9 approved by the maintainer on 2026-11-29. Issues:
[#185](https://github.com/knotrel/knotrel/issues/185) (native authentication
and untrusted exposure), [#223](https://github.com/knotrel/knotrel/issues/223)
(native TLS and mTLS, backlog), [#155](https://github.com/knotrel/knotrel/issues/155)
(tenant-scoped authorization).

Status note (1.4, #185): the rate limits per identity, the audit output and
the abuse tests are implemented (M8.4, M8.5), including cross-graph and
cross-tenant access on the per-graph routes of #155. Untrusted clients are
supported only behind a gateway that meets the conditions of the
[supported deployment for untrusted clients](../deployment.md#supported-deployment-for-untrusted-clients);
direct exposure (E4) stays unsupported. The abuse tests that decision 5
waits for now exist, but a listener that clients reach directly accepts
whatever identity they forward (threat model T7.2), and Knotrel verifies no
credential of its own. Native TLS/mTLS stays in #223. The M8 acceptance is recorded in the
[threat model](../threat-model.md), section 1.

Decision 4 is amended by [ADR 0036](0036-client-listener-tls.md)
([amendment](#amendment-from-adr-0036)), decisions 2 and 4 by
[ADR 0055](0055-client-certificate-identity.md)
([amendment](#amendment-from-adr-0055)).

Related: [threat model](../threat-model.md), [ADR 0015](0015-graph-runtime-and-registry.md)
(runtime and registry).

## Context

Knotrel has no authentication, authorization or TLS of its own. The supported
exposures are loopback (E1), a fully trusted network (E2) and a gateway that
terminates TLS and authenticates every request (E3); untrusted exposure (E4)
is not supported. Feeder takeover is mitigated only by the boundary (G3).

Multi-tenant graphs ([ADR 0015](0015-graph-runtime-and-registry.md)) need to
know which tenant a request belongs to, and that identity must come from a
trusted source, never from what the client claims.

## Decision

1. **Authentication is an optional extension of `knotrel-server`**, defined by
   two traits: an authenticator that turns a request into a principal
   (subject, tenant, roles) before admission, and an authorizer that decides
   an action (probe, metrics, read, inspect, mutate, feeder control, feeder
   data, import, graph admin, tenant admin) on a resource (the server or one
   graph). **The default keeps today's behavior:** every request is the local
   principal, and E1–E3 stay the supported exposures.
2. **Q9: the first implementation trusts a verified identity from the
   gateway.** The gateway authenticates the client by any means it supports and
   forwards the identity in a fixed set of headers. Static tokens and JWT/OIDC
   are later implementations of the same traits.
3. **Two conditions keep a client from forging an identity.** Both are
   deployment requirements, stated as such in the deployment documentation:
   - **The gateway strips or overwrites every identity header the client
     sent**, on every forwarded request. A gateway that only adds headers when
     it authenticates someone lets any client forge an identity.
   - **Only the gateway can reach the listener that trusts those headers**
     (loopback in a namespace shared only with the gateway, a Unix socket, or a
     network policy). A client that connects directly can send any identity.

   The gateway-identity authenticator is off by default, and the startup log
   states these conditions when it is enabled.
4. **Q8: in v1.3.0 TLS and mTLS terminate at the gateway.** A client
   certificate identity exists only at the gateway, which forwards it as a
   verified identity. Native TLS and mTLS in the server, with certificate
   identity mapped to a principal by one more authenticator implementation,
   are evaluated in [#223](https://github.com/knotrel/knotrel/issues/223).
5. **E4 stays unsupported** even with an extension installed, until the abuse
   tests of #185 (rate limits, resource bounds, audit) exist.

## Amendment from ADR 0036

[ADR 0036](0036-client-listener-tls.md), accepted on 2026-12-29 and
implemented for 1.9.0, adds to decision 4:

- With `KNOTREL_TLS=server` (default `off`), the server terminates TLS on
  the client listener itself, with no plain listener next to it.
- The gateway-identity authenticator of decision 2 is refused at startup on
  such a listener. A client certificate that authorizes a gateway to forward
  identities is [#410](https://github.com/knotrel/knotrel/issues/410).

## Amendment from ADR 0055

[ADR 0055](0055-client-certificate-identity.md), accepted on 2026-12-29 for
1.9.0, adds a second authenticator to decision 2 and to decision 4:

- With `KNOTREL_AUTH=client-certificate` and `KNOTREL_TLS=server`, the server
  itself verifies each client's certificate, and a file maps it to a
  principal. No gateway is involved.
- Identity headers are refused there. Forwarding identities over a direct TLS
  connection stays unsupported.

## Alternatives considered

- **Mandatory built-in authentication.** Breaks every existing E1–E3
  deployment and duplicates what gateways already do. Rejected.
- **Static tokens first.** Closes feeder takeover on a trusted network without
  a gateway, but needs token storage and rotation and, off loopback, TLS on the
  path. Kept as the second implementation.
- **JWT/OIDC first.** Standard for identity providers, but adds a JWT and key
  set dependency and clock and rotation handling. Later, behind a Cargo
  feature.
- **Native TLS and mTLS in v1.3.0.** Needed only where no gateway or mesh can
  be used; adds a TLS stack, certificate rotation and revocation to the
  server. Deferred to #223 (Q8).
- **Token introspection on every request.** Couples every request to a remote
  service. Rejected.

## Consequences

- One mechanism serves both the optional authentication of #185 and the
  tenant scoping of #155; certificate identity, if adopted, is a further
  implementation, not a second mechanism.
- The threat model gains a boundary for identity headers, with the threats
  "forged identity header" and "gateway bypass" and their validations: headers
  ignored while the extension is off, and a gateway smoke-test check that a
  client-supplied identity header never reaches Knotrel.
- Optional defense in depth (a peer allowlist or a gateway-signed header) is
  settled in the implementation of #185 and does not replace the two
  conditions.
- Failures answer 401 or 403 with the standard error envelope and never echo
  credentials.
