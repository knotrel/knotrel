# ADR 0055: identity from a client certificate

Status: Proposed on 2026-12-29 for
[#410](https://github.com/knotrel/knotrel/issues/410), planned for 1.9.0.
Nothing here is implemented yet. Once accepted, it amends
[ADR 0017](0017-authentication-and-trust-boundary.md) (decisions 2 and 4) and
[ADR 0036](0036-client-listener-tls.md) (decision 3).

Related: [ADR 0033](0033-node-identity-and-certificate-binding.md) (reload
rules and certificate checks of the internal listener),
[ADR 0018](0018-additive-core-api-in-1x.md) (additive API).

## Context

Knotrel learns who makes a request only from headers that a gateway sets
(`KNOTREL_AUTH=gateway-identity`). With `KNOTREL_TLS=server` (ADR 0036) the
traffic is encrypted without a gateway, but the server does not know who its
clients are: everyone who can connect may do everything. A feeder or another
service without a gateway in front therefore has no identity, no role and no
tenant.

A TLS client can prove who it is with a certificate. The parts are there: the
TLS listener with reload, the reading of a certificate's names, and the
authenticator and roles of ADR 0017.

## Decision

1. **New value `KNOTREL_AUTH=client-certificate`.** It needs
   `KNOTREL_TLS=server` and two files, and startup fails without them:
   - `KNOTREL_TLS_CLIENT_CA_FILE`: the CA certificates (PEM) that sign client
     certificates. The system's CAs are never used.
   - `KNOTREL_AUTH_CERTIFICATE_MAP_FILE`: who each certificate is (decision 3).

   A client CA without this authenticator also fails startup: it would look
   like protection and give none.
2. **Every connection needs a certificate.** A client without one, or whose
   certificate is expired, not for client authentication or not signed by the
   client CA, does not get past the TLS handshake. This holds for `/health`,
   `/ready` and `/metrics` too.
3. **A file maps certificates to principals.** JSON, one entry per identity:

   ```json
   {
     "version": 1,
     "identities": [
       {
         "uri": "spiffe://example.org/feeder/orders",
         "subject": "feeder-orders",
         "roles": ["feeder-control", "feeder-data", "import"]
       },
       {
         "dns": "reports.example.org",
         "subject": "reports",
         "tenant": "acme",
         "roles": ["read"]
       }
     ]
   }
   ```

   - An entry names exactly one subject alternative name: a `uri` (a SPIFFE ID,
     for example) or a `dns` name, compared whole. There are no patterns.
   - **The common name and the rest of the subject are not used.** They have
     no agreed format, and TLS libraries stopped trusting them for names.
   - `subject`, `tenant` and `roles` follow the rules of the gateway headers,
     and each role allows the same actions as there. Rate limits and audit work
     as they do with a gateway.
   - A certificate that matches no entry, or more than one, answers 401
     `unauthenticated`. Being signed by the CA is not enough to be let in.
   - An unknown field, role or version, or a name listed twice, makes the file
     invalid.
4. **Identity headers are never read.** `gateway-identity` with
   `KNOTREL_TLS=server` keeps failing startup. A gateway may still connect with
   its own certificate, but it then acts under its own identity.
5. **Rotation.** The client CA file and the map are read again every 30
   seconds, like the server's certificate. Files that do not load keep the
   previous ones, log a warning and count in a metric. A CA change applies to
   new connections; a map change applies to the next request, also on open
   connections.
6. **Revocation.**
   - *An identity:* remove it from the map. It is refused within 30 seconds, on
     open connections too.
   - *One certificate of an identity that goes on, for example after its key
     leaked:* rename the identity in the PKI and in the map, or replace the
     client CA. A certificate is checked again for expiry on every request, so
     an open connection does not outlive it.
   - Revocation lists (CRL) and OCSP are not supported at first. The guide
     recommends certificates that live for days.
7. **API.** The connection's verified certificate reaches authenticators as
   data of the connection, never as a header. `RequestHead`, `Authentication`
   and `ServerConfig` gain additive items only. `knotrel-client` gains a
   client certificate and key. Everything is experimental, like the TLS
   listener, and off by default. No new dependency is needed.
8. **Direct exposure to untrusted clients (E4) stays unsupported.** The
   authenticator identifies services the operator knows. It adds no limit on
   what a request costs.

## Points for the maintainer

- **Q1, probes.** Decision 2 makes Kubernetes HTTP probes impossible, because
  the kubelet presents no client certificate. *Recommended:* accept that, and
  document a TCP probe, or a command that has a certificate with the role
  `probe`. The alternative lets clients connect without a certificate and
  answers them 401 everywhere except `/health` and `/ready`: easier to operate,
  but anyone on the network reaches the HTTP server.
- **Q2, revocation lists.** *Recommended:* without them at first, as in
  decision 6. They can be added later as one more file, with no change to the
  rest.
- **Q3, a gateway that forwards identities over TLS.** ADR 0036 left open
  whether a certificate may authorize a gateway to send identity headers.
  *Recommended:* not now. It is safe only if exactly that connection may send
  them, and no deployment has asked for it.

## Alternatives considered

- **Take the subject and roles from the certificate itself,** without a map.
  Whoever issues certificates would then also hand out roles, and changing a
  role would need a new certificate. Rejected.
- **Use every certificate the CA signed.** One CA often serves a whole
  organization. Rejected.
- **Match the common name.** See decision 3. Rejected.
- **Static tokens or JWT.** They stay possible as further authenticators
  (ADR 0017). Certificates need no secret in each request.

## Consequences

- A service gets its own identity, roles and tenant without a gateway.
- The operator needs a private CA and keeps one more file.
- The console and Prometheus need a certificate too. Prometheus supports one;
  the console does not, so it cannot be used with this setting until it does.
- **The reference PostgreSQL feeder still has no TLS.** Threat model N2 closes
  only for the part to Knotrel, once the feeder can connect with a
  certificate; its connection to PostgreSQL is separate work.
- The threat model gets a new threat (a stolen or wrongly mapped client
  certificate), and updates to T7.2, T8.20 and N2.

## Validation planned with the code

- Refused at the handshake: no certificate, another CA, expired, server-only
  use. Refused with 401: no entry, two entries, only a common name.
- Identity headers sent over such a connection change nothing.
- Each role allows and refuses the same actions as with a gateway, across
  tenants too.
- Removing an entry, and the expiry of a certificate, stop an open connection's
  next request.
- Half-replaced or invalid files keep the previous ones.
