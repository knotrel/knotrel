# ADR 0055: identity from a client certificate

Status: Accepted (maintainer decision of 2026-12-29, with the adjustments
recorded below) for [#410](https://github.com/knotrel/knotrel/issues/410),
planned for 1.9.0. It amends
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
   `/ready` and `/metrics` too. Kubernetes HTTP probes cannot present a
   certificate, so liveness and readiness use an exec probe: a command that has
   its own certificate with the role `probe`. A TCP probe is only a limited
   alternative: it shows that the port is open, not that the server is ready.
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
   - The file is checked strictly. It is invalid with an unknown field, role or
     version, a malformed name, subject or tenant, an entry without roles, a
     role or name listed twice, one subject with two different sets of rights,
     or `cluster-admin` outside cluster mode.
   - A certificate with a SPIFFE ID must have no other URI, as SPIFFE requires.
4. **Identity headers are refused.** `gateway-identity` with
   `KNOTREL_TLS=server` keeps failing startup, and with `client-certificate` a
   request that carries any `X-Knotrel-Auth-*` header answers 401. Ignoring the
   headers would be dangerous: a gateway that connects with its own certificate
   and still sends them would act with its own rights for every user.
5. **Rotation.** The client CA file may hold several CAs, and a certificate of
   any of them is accepted. To change CA without an interruption: add the new
   one, renew the clients' certificates, remove the old one. The client CA file
   and the map are read every 10 seconds, separately from each other and from
   the server's own certificate. A file that does not load keeps its previous
   content, logs a warning and counts in a metric.
6. **Revocation applies within 30 seconds, on open connections too.** Every
   request is checked against the current map and client CAs, and for expiry.
   A request already running is not interrupted.
   - *An identity:* remove it from the map.
   - *Its rights:* change its roles or tenant in the map.
   - *A CA:* remove it from the client CA file.
   - *One certificate, while its identity goes on:* add its fingerprint to
     `revoked_keys` in the map:

     ```json
     { "version": 1, "identities": [], "revoked_keys": ["<64 hexadecimal digits>"] }
     ```

     The fingerprint is the SHA-256 of the certificate's **public key**
     (its DER `SubjectPublicKeyInfo`), not of the whole certificate. Whoever
     stole a key could change the fingerprint of the whole certificate: an
     ECDSA signature has a second valid form, so the CA's signature can be
     rewritten without the CA's key. The public key is covered by that
     signature and cannot change. The entry also stops every other certificate
     with the same key, so the replacement must have a new key.
   - Revocation lists (CRL) and OCSP are out of scope. Certificates that live
     for days keep `revoked_keys` short.
7. **API.** The connection's verified certificate reaches the authenticator as
   data of the connection, never as a header. `knotrel_server` gains
   `auth::ClientCertificates` and `Authentication::client_certificate`;
   `knotrel-client` gains a client certificate and key. Everything is
   experimental, like the TLS listener, and off by default: without
   `KNOTREL_AUTH=client-certificate` nothing changes. `ring`, already compiled
   in through rustls, becomes a direct dependency for the fingerprint.
8. **Direct exposure to untrusted clients (E4) stays unsupported.** The
   authenticator identifies services the operator knows. It adds no limit on
   what a request costs.

## Maintainer decisions (2026-12-29)

- **Q1, probes.** Certificates are required on every endpoint. Authenticated
  exec probes are the recommended way, TCP probes a documented, limited one.
- **Q2, revocation.** No CRL or OCSP for now, but one compromised certificate
  must be revocable without disabling its identity: `revoked_keys`
  (decision 6).
- **Q3, a gateway that forwards identities over TLS.** Out of scope. Identity
  headers are never accepted on a direct TLS connection.
- Several client CAs at a time, 30 seconds for every change on open
  connections too, strict checks of the map, and no change of behavior when the
  feature is off.

## Alternatives considered

- **Take the subject and roles from the certificate itself,** without a map.
  Whoever issues certificates would then also hand out roles, and changing a
  role would need a new certificate. Rejected.
- **Use every certificate the CA signed.** One CA often serves a whole
  organization. Rejected.
- **Match the common name.** See decision 3. Rejected.
- **Revoke by serial number, or by the fingerprint of the whole certificate.**
  A serial number is unique only within one CA. For the whole certificate, see
  decision 6. Rejected.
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

## Validation

- Refused at the handshake: no certificate, another CA, expired, server-only
  use. Refused with 401: no entry, two entries, only a common name.
- A request with an identity header is refused, whatever its certificate.
- Each role allows and refuses the same actions as with a gateway, across
  tenants too.
- Removing an entry, changing its roles, revoking its key, removing its CA and
  the expiry of its certificate stop the next request of an open connection.
- A revoked certificate stays refused after its signature is rewritten, and
  another certificate of the same identity goes on working.
- During a CA change, certificates of both CAs work.
- Half-replaced or invalid files keep the previous ones.
