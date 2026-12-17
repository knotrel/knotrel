# ADR 0036: optional TLS on the client listener

Status: **Proposed** on 2026-12-17, awaiting the maintainer's approval.
Issues: [#402](https://github.com/knotrel/knotrel/issues/402),
[#223](https://github.com/knotrel/knotrel/issues/223) part 2, a 1.8.0 stretch
goal. Nothing in this ADR is implemented. It amends
[ADR 0017](0017-authentication-and-trust-boundary.md) decision 4 (pending
amendment in that file). Open question: Q7.

Related: [ADR 0033](0033-node-identity-and-certificate-binding.md) (reload
rules), [ADR 0018](0018-additive-core-api-in-1x.md) (additive API),
[#410](https://github.com/knotrel/knotrel/issues/410) (client certificate
authenticator, 1.9.0).

## Context

The client listener (`KNOTREL_ADDR`) has no TLS of its own. ADR 0017
decision 4 terminates TLS at a trusted gateway. Its decision 3 trusts
gateway identity headers only when the gateway alone can reach the listener.
Some deployments have no gateway, and credentials or graph data then cross
a network that is not fully trusted. The server's HTTP stack is HTTP/1.1
only.

## Decision

1. **New setting `KNOTREL_TLS`**: `off` (default) or `server`.
   - With `server`, `KNOTREL_TLS_CERT_FILE` and `KNOTREL_TLS_KEY_FILE` are
     required, and the client listener accepts only TLS.
   - There is no plain listener next to it. Probes (`/health`, `/ready`) and
     metrics are served over TLS too.
2. **Policy.**
   - TLS 1.2 and 1.3, with rustls's default `ring` suites: ECDHE with
     AES-GCM or ChaCha20-Poly1305 only.
   - No early data.
   - ALPN `http/1.1`.
   - Reload as in ADR 0033 decision 4.
3. **The header authenticator never runs on a TLS listener.**
   - `KNOTREL_AUTH=gateway-identity` with `KNOTREL_TLS=server` fails startup
     in 1.8.0.
   - The reason: on a listener that accepts TLS from anyone, the connection
     says nothing about who sent the headers. ADR 0017 decision 3 needs the
     listener to be reachable only by the gateway, and TLS alone does not
     establish that.
   - Letting a client certificate authorize a gateway to forward identities
     is part of #410 (Q7).
4. **Cluster settings are unchanged.** `KNOTREL_CLUSTER_ADVERTISE_URL` is
   whatever clients use: `https://` behind a gateway, or with `server`.
5. **API.** `serve` and `ServerConfig` gain additive TLS options only
   (ADR 0018).
6. **Dependencies.** No new crate: `rustls`, `tokio-rustls` and
   `rustls-webpki` are already in `Cargo.lock`. Everything stays in the
   published binary, off by default
   ([ADR 0032](0032-cluster-code-in-the-published-binary.md)).
7. **Compatibility.** Turning it on changes the listener's scheme. The
   gateway, the probes, the console (`KNOTREL_CONSOLE_UPSTREAM=https://...`)
   and clients switch to `https://` at the same time. `KNOTREL_TLS` is
   Experimental in 1.8.0.

## Qualification

A descriptive single-node cell, only if this stretch goal lands: **client TLS
cost**. It measures requests per second and p99 of a small read and of a
batch write, plain and with TLS, both with kept-alive connections and with a
new connection per request. There is no threshold. The other single-node
cells are carried from 1.7.0, since the default path does not change.

## Alternatives considered

- **Keep TLS at the gateway only** (ADR 0017 decision 4). It stays the
  default and stays supported.
- **A plain listener next to the TLS one.** It doubles the exposure and
  allows silent downgrade. Rejected.
- **Allow gateway identity headers over TLS** from any client. That would
  let a client that connects directly forge an identity (threat model
  T7.2). Rejected until #410.

## Consequences

- Deployments without a gateway can encrypt client traffic.
- Gateway-verified identity still needs plain HTTP on a listener only the
  gateway reaches, until #410.

## Draft amendments, applied with the implementation

- **Threat model:** E1 to E3 gain "optionally TLS on the listener".
- **Threat model:** new **T8.20** (in section 5, B7), the header
  authenticator on a TLS listener: refused at startup.
- **Deployment guide:** a "TLS on the client listener" section covering the
  settings, the startup refusal with gateway identity, and the probes over
  HTTPS.

## Open questions for the maintainer

| Q | Alternatives | Recommended |
| --- | --- | --- |
| Q7 | Refuse `KNOTREL_AUTH=gateway-identity` with `KNOTREL_TLS=server` in 1.8.0, or allow it with a startup warning | Refuse, until #410 |

The reasons and the operational consequences of each alternative are in the
PR description of [#414](https://github.com/knotrel/knotrel/pull/414).
