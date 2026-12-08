# Test certificates

Throwaway certificates for the TLS tests of the client, copied from
`crates/knotrel-cluster/tests/fixtures/tls`: a CA and a server certificate
for `localhost` and `127.0.0.1`. They protect nothing and must never be used
outside tests. The CA key was discarded after signing.
