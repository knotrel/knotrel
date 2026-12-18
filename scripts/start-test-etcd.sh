#!/usr/bin/env bash
# Starts a single-member etcd in Docker that requires TLS client
# certificates, for the knotrel-cluster etcd tests (crates/knotrel-cluster/tests/etcd.rs).
#
# Usage: scripts/start-test-etcd.sh <directory> [etcd image tag]
#
# Writes a throwaway CA, a server certificate for localhost and a client
# certificate into <directory>, starts the container `knotrel-test-etcd` on
# port 2379, waits until it answers, and prints the variables the tests read
# (also appended to $GITHUB_ENV when it is set).
#
# It also starts a second member, `knotrel-test-etcd-auth` on port 2479, for
# the etcd authentication tests (crates/knotrel-cluster/tests/etcd_auth.rs).
# Those tests turn etcd authentication on and off, so they get a store of
# their own, and a client certificate without a common name: with
# authentication on, etcd refuses a gateway request whose certificate has
# one. Stop both with `docker rm -f knotrel-test-etcd knotrel-test-etcd-auth`.
set -euo pipefail

dir="${1:?usage: start-test-etcd.sh <directory> [etcd image tag]}"
tag="${2:-v3.6.5}"
mkdir -p "$dir"
dir="$(cd "$dir" && pwd)"
cd "$dir"

openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=knotrel-test-ca" \
    -keyout ca-key.pem -out ca.pem 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=etcd" \
    -keyout server-key.pem -out server.csr 2>/dev/null
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n' > server.ext
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 2 \
    -extfile server.ext -out server.pem 2>/dev/null
openssl ecparam -name prime256v1 -genkey -noout -out client-ec.pem
openssl pkcs8 -topk8 -nocrypt -in client-ec.pem -out client-key.pem
openssl req -new -key client-key.pem -subj "/CN=n1" -out client.csr
printf 'extendedKeyUsage=clientAuth\n' > client.ext
openssl x509 -req -in client.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 2 \
    -extfile client.ext -out client.pem 2>/dev/null
# No common name: the subject names an organization only.
openssl ecparam -name prime256v1 -genkey -noout -out client-anon-ec.pem
openssl pkcs8 -topk8 -nocrypt -in client-anon-ec.pem -out client-anon-key.pem
openssl req -new -key client-anon-key.pem -subj "/O=knotrel-node" -out client-anon.csr
openssl x509 -req -in client-anon.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 2 \
    -extfile client.ext -out client-anon.pem 2>/dev/null
# The container's user must read the server key; these files are throwaway.
chmod 644 ./*.pem

start() {
    local name="$1" port="$2"
    docker rm -f "$name" >/dev/null 2>&1 || true
    docker run -d --name "$name" -p "127.0.0.1:$port:2379" -v "$dir:/tls:ro" \
        "gcr.io/etcd-development/etcd:$tag" /usr/local/bin/etcd \
        --name test --data-dir /tmp/etcd \
        --listen-client-urls https://0.0.0.0:2379 \
        --advertise-client-urls "https://127.0.0.1:$port" \
        --cert-file /tls/server.pem --key-file /tls/server-key.pem \
        --client-cert-auth --trusted-ca-file /tls/ca.pem >/dev/null
}

wait_ready() {
    local name="$1" port="$2" cert="$3" key="$4"
    for _ in $(seq 1 60); do
        if curl -sf --cacert ca.pem --cert "$cert" --key "$key" \
            "https://127.0.0.1:$port/health" >/dev/null; then
            return 0
        fi
        sleep 1
    done
    docker logs "$name" >&2
    exit 1
}

start knotrel-test-etcd 2379
start knotrel-test-etcd-auth 2479
wait_ready knotrel-test-etcd 2379 client.pem client-key.pem
wait_ready knotrel-test-etcd-auth 2479 client-anon.pem client-anon-key.pem
# A request without a client certificate must be refused.
for port in 2379 2479; do
    if curl -sf --cacert ca.pem "https://127.0.0.1:$port/v3/kv/range" -d '{"key":"AA=="}' >/dev/null; then
        echo "etcd on port $port answered a request without a client certificate" >&2
        exit 1
    fi
done

vars="KNOTREL_TEST_ETCD_ENDPOINTS=https://127.0.0.1:2379
KNOTREL_TEST_ETCD_CA=$dir/ca.pem
KNOTREL_TEST_ETCD_CERT=$dir/client.pem
KNOTREL_TEST_ETCD_KEY=$dir/client-key.pem
KNOTREL_TEST_ETCD_AUTH_ENDPOINTS=https://127.0.0.1:2479
KNOTREL_TEST_ETCD_AUTH_CERT=$dir/client-anon.pem
KNOTREL_TEST_ETCD_AUTH_KEY=$dir/client-anon-key.pem"
echo "$vars"
if [[ -n "${GITHUB_ENV:-}" ]]; then
    echo "$vars" >> "$GITHUB_ENV"
fi
