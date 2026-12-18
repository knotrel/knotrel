# Internal mutual TLS test certificates

Throwaway certificates for the tests of internal mutual TLS (ADR 0033 and
ADR 0034): three CAs (`ca`, `ca2` for CA rotation, and `other`, which no
node trusts) and node certificates for the hosts `n1.knotrel.test`,
`n2.knotrel.test` and `n3.knotrel.test`, plus one certificate for each case
the identity rule refuses (several nodes, wildcards, common name only,
expired, server use only, untrusted CA, a 1024-bit RSA key).

They protect nothing and must never be used outside tests. The CA keys were
discarded after signing. Regenerate them all with
`scripts/generate-internal-tls-fixtures.sh` (OpenSSL 3.4 or later).
