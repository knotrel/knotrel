# Test certificates

Throwaway certificates for the unit tests of the etcd transport: a CA, a
server certificate for `localhost` and `127.0.0.1`, and a client
certificate (`CN=n1`). They protect nothing and must never be used outside
tests. The CA key was discarded after signing. Regenerate them with
`openssl` (P-256 keys, 100-year validity) if they ever need to change.
