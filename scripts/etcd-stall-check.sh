#!/usr/bin/env bash
# Runs crates/knotrel-cluster/tests/etcd_stall.rs against a three-member etcd
# that requires TLS client certificates: once with no leader change, once
# with a leader move, and once with a leader kill (and restart) while the
# test holds a write's answer or request. Then runs the detection bound of an
# unexpected etcd authentication disable (knotrel-server
# cluster/etcd_auth_tests.rs, ADR 0035) on the same members, with a leader
# move after each disable; that test turns authentication on and off, so it
# runs last.
#
# Usage: scripts/etcd-stall-check.sh <directory> [etcd image tag] [base port]
#
# Creates only the network `knotrel-stall-<tag>` and the containers
# `knotrel-stall-<tag>-e1..e3` (host ports base+1..base+3, default 23940),
# and removes exactly those at the end.
set -euo pipefail

dir="${1:?usage: etcd-stall-check.sh <directory> [etcd image tag] [base port]}"
tag="${2:-v3.6.5}"
base="${3:-23940}"
mkdir -p "$dir"
dir="$(cd "$dir" && pwd)"
repo="$(cd "$(dirname "$0")/.." && pwd)"
id="knotrel-stall-${tag//./-}"
cd "$dir"

openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=knotrel-stall-ca" \
    -keyout ca-key.pem -out ca.pem 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=etcd" \
    -keyout server-key.pem -out server.csr 2>/dev/null
printf 'subjectAltName=DNS:localhost,DNS:e1,DNS:e2,DNS:e3,IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n' > server.ext
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 2 \
    -extfile server.ext -out server.pem 2>/dev/null
openssl ecparam -name prime256v1 -genkey -noout -out client-ec.pem
openssl pkcs8 -topk8 -nocrypt -in client-ec.pem -out client-key.pem
openssl req -new -key client-key.pem -subj "/O=knotrel-node" -out client.csr
printf 'extendedKeyUsage=clientAuth\n' > client.ext
openssl x509 -req -in client.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 2 \
    -extfile client.ext -out client.pem 2>/dev/null
chmod 644 ./*.pem

cleanup() {
    for i in 1 2 3; do docker rm -f -v "$id-e$i" >/dev/null 2>&1 || true; done
    docker network rm "$id" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup
docker network create "$id" >/dev/null
for i in 1 2 3; do
    docker run -d --name "$id-e$i" --network "$id" --network-alias "e$i" \
        -p "127.0.0.1:$((base + i)):2379" -v "$dir:/tls:ro" \
        "gcr.io/etcd-development/etcd:$tag" /usr/local/bin/etcd \
        --name "e$i" --data-dir /var/lib/etcd \
        --listen-client-urls https://0.0.0.0:2379 --advertise-client-urls "https://e$i:2379" \
        --listen-peer-urls http://0.0.0.0:2380 --initial-advertise-peer-urls "http://e$i:2380" \
        --initial-cluster "e1=http://e1:2380,e2=http://e2:2380,e3=http://e3:2380" \
        --initial-cluster-state new --initial-cluster-token "$id" \
        --cert-file /tls/server.pem --key-file /tls/server-key.pem \
        --client-cert-auth --trusted-ca-file /tls/ca.pem >/dev/null
done
for _ in $(seq 1 60); do
    ok=0
    for i in 1 2 3; do
        curl -sf --cacert ca.pem --cert client.pem --key client-key.pem \
            "https://127.0.0.1:$((base + i))/health" >/dev/null && ok=$((ok + 1))
    done
    [[ $ok == 3 ]] && break
    sleep 1
done
[[ $ok == 3 ]] || { docker logs "$id-e1" >&2; exit 1; }

# A hook helper: prints the container of the current leader and the ID of
# another member.
cat > leader.sh <<HOOK
#!/usr/bin/env bash
# Fails, with etcdctl's error, when no member reports a leader that answered.
: > "$dir/leader-sh.err"
for i in 1 2 3; do
  echo "through e\$i:" >> "$dir/leader-sh.err"
  out=\$(docker exec "$id-e\$i" etcdctl --endpoints=https://e1:2379,https://e2:2379,https://e3:2379 \
    --cacert /tls/ca.pem --cert /tls/client.pem --key /tls/client-key.pem \
    endpoint status -w json 2>>"$dir/leader-sh.err") && break
done
python3 -c '
import json, sys
try:
    d = json.loads(sys.argv[1])
except ValueError:
    d = []
leader = d[0]["Status"]["leader"] if d else 0
lead = next((e["Endpoint"] for e in d if e["Status"]["header"]["member_id"] == leader), None)
if lead is None:
    sys.stderr.write("no leader found\\n" + open("$dir/leader-sh.err").read())
    sys.exit(1)
other = next(e["Status"]["header"]["member_id"] for e in d if e["Status"]["header"]["member_id"] != leader)
print(lead.split("//")[1].split(":")[0], format(other, "x"))' "\$out"
HOOK
chmod +x leader.sh
cat > move.sh <<HOOK
#!/usr/bin/env bash
# A fault that was not injected must not pass as tested: each failure fails.
found=\$("$dir/leader.sh") || { echo "hook: no leader to move" >&2; exit 1; }
read -r lead other <<< "\$found"
echo "hook: move leader \$lead -> \$other"
moved=\$(docker exec "$id-\$lead" etcdctl --endpoints="https://\$lead:2379" --cacert /tls/ca.pem \\
  --cert /tls/client.pem --key /tls/client-key.pem move-leader "\$other" 2>&1) \\
  || { echo "\$moved" >&2; echo "hook: leader not moved" >&2; exit 1; }
grep -v level <<< "\$moved" || true
HOOK
cat > kill.sh <<HOOK
#!/usr/bin/env bash
found=\$("$dir/leader.sh") || { echo "hook: no leader to kill" >&2; exit 1; }
read -r lead other <<< "\$found"
echo "hook: kill leader \$lead"
docker kill "$id-\$lead" >/dev/null || exit 1
sleep 3
docker start "$id-\$lead" >/dev/null || { echo "hook: \$lead did not start again" >&2; exit 1; }
echo "hook: restarted \$lead"
HOOK
chmod +x move.sh kill.sh
move="$dir/move.sh"
kill="$dir/kill.sh"

export KNOTREL_TEST_ETCD_ENDPOINTS="https://127.0.0.1:$((base + 1)),https://127.0.0.1:$((base + 2)),https://127.0.0.1:$((base + 3))"
export KNOTREL_TEST_ETCD_CA="$dir/ca.pem" KNOTREL_TEST_ETCD_CERT="$dir/client.pem" \
    KNOTREL_TEST_ETCD_KEY="$dir/client-key.pem" KNOTREL_TEST_ETCD_REQUIRED=1
cd "$repo"
status=0
for name in none move kill; do
    case $name in
        none) hook="" ;;
        move) hook="$move" ;;
        kill) hook="$kill" ;;
    esac
    echo "## etcd $tag, three members, leader change during the stall: $name"
    KNOTREL_TEST_ETCD_STALL_HOOK="$hook" cargo test -p knotrel-cluster --locked --test etcd_stall \
        -- --test-threads=1 --nocapture 2>&1 | grep -E '^(test |stall hook|hook:|LoseAnswer|HoldRequest|exchange|late original|test result|thread|  left|  right)' || status=1
done
# The authentication stage: leader.sh and move.sh again, as etcd's root
# user (the test's), because with authentication on, moving the leader
# needs root.
sed 's|--key /tls/client-key.pem|--key /tls/client-key.pem --user root:root-test-password|' \
    "$dir/leader.sh" > "$dir/auth-leader.sh"
sed -e 's|--key /tls/client-key.pem|--key /tls/client-key.pem --user root:root-test-password|' \
    -e "s|$dir/leader.sh|$dir/auth-leader.sh|" "$dir/move.sh" > "$dir/auth-move.sh"
chmod +x "$dir/auth-leader.sh" "$dir/auth-move.sh"
echo "## etcd $tag, three members, authentication disabled 20 times, leader move after each"
KNOTREL_TEST_ETCD_AUTH_ENDPOINTS="$KNOTREL_TEST_ETCD_ENDPOINTS" \
    KNOTREL_TEST_ETCD_AUTH_CERT="$dir/client.pem" KNOTREL_TEST_ETCD_AUTH_KEY="$dir/client-key.pem" \
    KNOTREL_TEST_ETCD_AUTH_HOOK="$dir/auth-move.sh" \
    cargo test -p knotrel-server --locked --features test-support --lib cluster::etcd_auth_tests \
    -- --ignored --nocapture 2>&1 | grep -E '^(  run|worst|offset|hook:|test |test result|thread|  left|  right)' || status=1
exit $status
