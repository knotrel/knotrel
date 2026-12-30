#!/usr/bin/env bash
# Runs the layout-2 etcd tests (crates/knotrel-cluster/src/etcd/layout2/tests.rs,
# #409 W2) against a three-member etcd that requires TLS client certificates
# and runs with authentication on: every node is an etcd user of its own,
# whose role writes only its namespace (ADR 0037). Then, on the same etcd, the
# server's own: test nodes in one process, and replicated graphs under faults
# with real server processes (crates/knotrel-server/tests/replication_faults.rs).
#
# Usage: scripts/etcd-layout2-check.sh <directory> [etcd image tag] [base port]
#
# Creates only the networks `knotrel-l2-<tag>` (clients) and
# `knotrel-l2-<tag>-peer` (traffic between members), the containers
# `knotrel-l2-<tag>-e1..e3` (host ports base+1..base+3, default 24940), and
# for the upgrade tests the container and volume `knotrel-l2-<tag>-restore`
# (host port base+9); removes exactly those at the end. The tests reset authentication, users,
# roles, leases and the keys under /knotrel/ themselves.
#
# Fault hooks the tests call (each prints what it did):
#   leader-move.sh [i]        moves the leader to another member, or to e<i>
#   leader-kill.sh            kills the leader and restarts it after 3 s
#   partition.sh <i> on|off   cuts member e<i> off its peers and the clients,
#                             or reconnects it
#   partition.sh <i> peers    cuts member e<i> off its peers only: clients
#                             still reach it (an asymmetric partition); `off`
#                             reconnects it
#   restore.sh                saves a snapshot of e1 and restores it into a
#                             throwaway member `knotrel-l2-<tag>-restore`
#                             (host port base+9), for the verified backup of
#                             the layout upgrade (ADR 0037 decision 9, step 2)
set -euo pipefail

dir="${1:?usage: etcd-layout2-check.sh <directory> [etcd image tag] [base port]}"
tag="${2:-v3.6.5}"
base="${3:-24940}"
mkdir -p "$dir"
dir="$(cd "$dir" && pwd)"
repo="$(cd "$(dirname "$0")/.." && pwd)"
# KNOTREL_L2_ID names the network and containers instead (parallel runs).
id="${KNOTREL_L2_ID:-knotrel-l2-${tag//./-}}"
# KNOTREL_L2_MAX_TXN_OPS sets the members' --max-txn-ops (default 128, etcd's
# default), the restored member's included: a member restored from a backup
# accepts what the cluster it came from accepts. KNOTREL_L2_MAX_TXN_OPS_E<i>
# sets it for member e<i> alone, to start one member below the others (the
# start of a node is then refused with that member named). Test
# infrastructure only: CI sets neither.
txn_ops() {
    local name="KNOTREL_L2_MAX_TXN_OPS${1:+_E$1}" value
    value="${!name:-${KNOTREL_L2_MAX_TXN_OPS:-128}}"
    [[ "$value" =~ ^[1-9][0-9]*$ ]] || { echo "$name must be a positive integer, not '$value'" >&2; exit 2; }
    echo "$value"
}
txn_ops >/dev/null
for i in 1 2 3; do txn_ops "$i" >/dev/null; done
cd "$dir"

openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=knotrel-l2-ca" \
    -keyout ca-key.pem -out ca.pem 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=etcd" \
    -keyout server-key.pem -out server.csr 2>/dev/null
printf 'subjectAltName=DNS:localhost,DNS:e1,DNS:e2,DNS:e3,IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n' > server.ext
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 2 \
    -extfile server.ext -out server.pem 2>/dev/null
# No common name: with authentication on, etcd's gateway refuses a client
# certificate that has one.
openssl ecparam -name prime256v1 -genkey -noout -out client-ec.pem
openssl pkcs8 -topk8 -nocrypt -in client-ec.pem -out client-key.pem
openssl req -new -key client-key.pem -subj "/O=knotrel-node" -out client.csr
printf 'extendedKeyUsage=clientAuth\n' > client.ext
openssl x509 -req -in client.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 2 \
    -extfile client.ext -out client.pem 2>/dev/null
chmod 644 ./*.pem

# Internal mutual TLS of the server processes of tests/replication_faults.rs:
# a CA, and one certificate for each node's own host.
mkdir -p internal
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=knotrel-internal-ca" \
    -keyout internal-ca-key.pem -out internal/ca.pem 2>/dev/null
for node in n1 n2 n3; do
    openssl ecparam -name prime256v1 -genkey -noout -out internal-ec.pem
    openssl pkcs8 -topk8 -nocrypt -in internal-ec.pem -out "internal/$node-key.pem"
    openssl req -new -key "internal/$node-key.pem" -subj "/O=knotrel-node" -out internal.csr
    printf 'basicConstraints=critical,CA:FALSE\nsubjectAltName=DNS:%s.localhost\nextendedKeyUsage=serverAuth,clientAuth\n' \
        "$node" > internal.ext
    openssl x509 -req -in internal.csr -CA internal/ca.pem -CAkey internal-ca-key.pem \
        -CAcreateserial -days 2 -extfile internal.ext -out "internal/$node.pem" 2>/dev/null
done

cleanup() {
    local status=$?
    if [[ $status -ne 0 ]]; then
        for i in 1 2 3; do
            echo "## log of $id-e$i"
            docker logs --tail 200 "$id-e$i" 2>&1 || true
        done
    fi
    for i in 1 2 3; do docker rm -f -v "$id-e$i" >/dev/null 2>&1 || true; done
    docker rm -f -v "$id-restore" >/dev/null 2>&1 || true
    docker volume rm "$id-restore" >/dev/null 2>&1 || true
    docker network rm "$id" "$id-peer" >/dev/null 2>&1 || true
}
# KNOTREL_L2_KEEP=1 starts the members, prints the test variables and
# leaves them running (for local work); remove them with
# `docker rm -f knotrel-l2-<tag>-e1 ... && docker network rm knotrel-l2-<tag>`.
[[ -n "${KNOTREL_L2_KEEP:-}" ]] || trap cleanup EXIT
cleanup
docker network create "$id" >/dev/null
docker network create "$id-peer" >/dev/null
# Clients reach a member as e<i> on the first network, which carries its
# published port; members reach each other as p<i> on the second, so that
# a member can lose its peers and keep its clients.
for i in 1 2 3; do
    docker create --name "$id-e$i" --network "$id" --network-alias "e$i" \
        -p "127.0.0.1:$((base + i)):2379" -v "$dir:/tls:ro" \
        "gcr.io/etcd-development/etcd:$tag" /usr/local/bin/etcd \
        --name "e$i" --data-dir /var/lib/etcd \
        --listen-client-urls https://0.0.0.0:2379 --advertise-client-urls "https://e$i:2379" \
        --listen-peer-urls http://0.0.0.0:2380 --initial-advertise-peer-urls "http://p$i:2380" \
        --initial-cluster "e1=http://p1:2380,e2=http://p2:2380,e3=http://p3:2380" \
        --initial-cluster-state new --initial-cluster-token "$id" \
        --max-txn-ops "$(txn_ops "$i")" \
        --cert-file /tls/server.pem --key-file /tls/server-key.pem \
        --client-cert-auth --trusted-ca-file /tls/ca.pem >/dev/null
    docker network connect --alias "p$i" "$id-peer" "$id-e$i"
    docker start "$id-e$i" >/dev/null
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

etcdctl_flags="--cacert /tls/ca.pem --cert /tls/client.pem --key /tls/client-key.pem --user root:root-test-password"
cat > leader.sh <<HOOK
#!/usr/bin/env bash
# Prints the current leader's container suffix and another member's ID, or
# with an argument <i> the ID of member e<i>. Fails, printing what each
# member reported, when no member reports a leader that answered.
: > "$dir/leader-sh.err"
for i in 1 2 3; do
  echo "through e\$i:" >> "$dir/leader-sh.err"
  out=\$(docker exec "$id-e\$i" etcdctl --endpoints=https://e1:2379,https://e2:2379,https://e3:2379 \
    $etcdctl_flags endpoint status -w json 2>>"$dir/leader-sh.err") && break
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
    sys.stderr.write("no leader found; endpoint status:\\n")
    for e in d:
        st = e["Status"]
        sys.stderr.write("  %s member %x leader %x term %s index %s applied %s\\n" % (e["Endpoint"],
            st["header"]["member_id"], st["leader"], st["raftTerm"], st["raftIndex"], st.get("raftAppliedIndex")))
    sys.stderr.write(open("$dir/leader-sh.err").read())
    sys.exit(1)
other = next(e["Status"]["header"]["member_id"] for e in d if e["Status"]["header"]["member_id"] != leader)
if len(sys.argv) > 2:
    other = next(e["Status"]["header"]["member_id"] for e in d if e["Endpoint"] == "https://e" + sys.argv[2] + ":2379")
print(lead.split("//")[1].split(":")[0], format(other, "x"))' "\$out" "\$@"
HOOK
cat > leader-move.sh <<HOOK
#!/usr/bin/env bash
found=\$("$dir/leader.sh" "\$@") || { echo "hook: no leader to move" >&2; exit 1; }
read -r lead other <<< "\$found"
if [[ \$# -gt 0 && "\$lead" == "e\$1" ]]; then echo "hook: e\$1 leads already"; exit 0; fi
echo "hook: move leader \$lead -> \$other"
moved=\$(docker exec "$id-\$lead" etcdctl --endpoints="https://\$lead:2379" $etcdctl_flags \\
  move-leader "\$other" 2>&1) || { echo "\$moved" >&2; echo "hook: leader not moved" >&2; exit 1; }
grep -v level <<< "\$moved" || true
HOOK
cat > leader-kill.sh <<HOOK
#!/usr/bin/env bash
# A fault that was not injected must not pass as tested: no leader fails.
found=\$("$dir/leader.sh") || { echo "hook: no leader to kill" >&2; exit 1; }
read -r lead other <<< "\$found"
echo "hook: kill leader \$lead"
docker kill "$id-\$lead" >/dev/null || exit 1
sleep 3
docker start "$id-\$lead" >/dev/null || { echo "hook: \$lead did not start again" >&2; exit 1; }
echo "hook: restarted \$lead"
HOOK
cat > settle.sh <<HOOK
#!/usr/bin/env bash
# settle.sh: waits until each member can lead and is heard by the other two,
# so the next fault starts from a whole cluster. A member cut off and then
# reconnected may keep stale connections to its peers: Docker drops their
# packets during the cut instead of closing them, and TCP retries them only
# after its retransmission backoff, up to about 25 s after a 27 s cut. Until
# then a leader on that member is not heard. For each member in turn, this
# moves the leadership to it and requires, for 3 s, that every member names
# it as leader and that a linearizable read through every member succeeds.
# Fails after 120 s, printing each member's status and the last check that
# failed, with its error.
start=\$(date +%s)
last="$dir/settle-last.err"
heard() {
  for j in 1 2 3; do
    docker exec "$id-e\$j" etcdctl --endpoints="https://e\$j:2379" $etcdctl_flags \\
      --command-timeout=2s endpoint health >/dev/null 2>"\$last" \\
      || { echo "endpoint health through e\$j failed" >>"\$last"; return 1; }
  done
  out=\$(docker exec "$id-e1" etcdctl --endpoints=https://e1:2379,https://e2:2379,https://e3:2379 \\
    $etcdctl_flags --command-timeout=2s endpoint status -w json 2>"\$last") \\
    || { echo "endpoint status failed" >>"\$last"; return 1; }
  python3 -c '
import json, sys
d = json.loads(sys.argv[1]); want = "https://e" + sys.argv[2] + ":2379"
lead = [e["Status"]["header"]["member_id"] for e in d if e["Endpoint"] == want]
ok = len(d) == 3 and lead and all(e["Status"]["leader"] == lead[0] for e in d)
if not ok:
    sys.stderr.write("not every member names e%s as leader: %s\\n" % (sys.argv[2],
        ", ".join("%s leader %x" % (e["Endpoint"], e["Status"]["leader"]) for e in d)))
sys.exit(0 if ok else 1)' "\$out" "\$1" 2>"\$last"
}
for i in 1 2 3; do
  stable=0
  while (( stable < 3 )); do
    if (( \$(date +%s) - start > 120 )); then
      echo "hook: the cluster did not settle in 120 s (waiting for e\$i to lead and be heard)" >&2
      echo "hook: last failed check:" >&2
      cat "\$last" >&2
      docker exec "$id-e1" etcdctl --endpoints=https://e1:2379,https://e2:2379,https://e3:2379 \\
        $etcdctl_flags --command-timeout=2s endpoint status -w table >&2
      exit 1
    fi
    if "$dir/leader-move.sh" "\$i" >/dev/null 2>"\$last" && heard "\$i"; then
      stable=\$((stable + 1))
    else
      stable=0
    fi
    sleep 1
  done
done
echo "hook: settled in \$((\$(date +%s) - start)) s"
HOOK
cat > partition.sh <<HOOK
#!/usr/bin/env bash
# partition.sh <i> on|off: e<i> loses (or regains) its network: its peers
# and the clients lose it.
# partition.sh <i> peers: only its peers lose it; clients still reach it.
connected() { docker inspect -f '{{json .NetworkSettings.Networks}}' "$id-e\$1" | grep -q "\"\$2\""; }
case "\$2" in
  on) docker network disconnect "$id" "$id-e\$1" && docker network disconnect "$id-peer" "$id-e\$1" \
        && echo "hook: e\$1 partitioned" ;;
  peers) docker network disconnect "$id-peer" "$id-e\$1" && echo "hook: e\$1 cut off its peers" ;;
  off) { connected "\$1" "$id" || docker network connect --alias "e\$1" "$id" "$id-e\$1"; } \
        && { connected "\$1" "$id-peer" || docker network connect --alias "p\$1" "$id-peer" "$id-e\$1"; } \
        && echo "hook: e\$1 reconnected" ;;
esac
HOOK
cat > restore.sh <<HOOK
#!/usr/bin/env bash
# Saves a snapshot of e1, checks it, restores it into a throwaway member and
# leaves that member running on 127.0.0.1:$((base + 9)).
set -euo pipefail
docker rm -f -v "$id-restore" >/dev/null 2>&1 || true
docker volume rm "$id-restore" >/dev/null 2>&1 || true
saved=\$(docker exec "$id-e1" etcdctl --endpoints=https://e1:2379 $etcdctl_flags \
  snapshot save /var/lib/etcd/backup.db 2>&1) \
  || { echo "\$saved" >&2; echo "hook: snapshot save on e1 failed" >&2; exit 1; }
docker cp "$id-e1:/var/lib/etcd/backup.db" "$dir/backup.db" >/dev/null
chmod 644 "$dir/backup.db"
docker exec "$id-e1" etcdutl snapshot status /var/lib/etcd/backup.db -w simple
docker volume create "$id-restore" >/dev/null
restored=\$(docker run --rm -v "$dir:/tls:ro" -v "$id-restore:/var/lib/etcd" \
  "gcr.io/etcd-development/etcd:$tag" /usr/local/bin/etcdutl snapshot restore /tls/backup.db \
  --data-dir /var/lib/etcd/restored --name r --initial-cluster r=http://localhost:2380 \
  --initial-advertise-peer-urls http://localhost:2380 2>&1) || {
  echo "\$restored" >&2
  echo "hook: etcdutl snapshot restore failed; the snapshot here and in e1:" >&2
  shasum -a 256 "$dir/backup.db" >&2 || true
  { docker cp "$id-e1:/var/lib/etcd/backup.db" - | tar -xO | shasum -a 256; } >&2 || true
  exit 1
}
docker run -d --name "$id-restore" -p "127.0.0.1:$((base + 9)):2379" \
  -v "$dir:/tls:ro" -v "$id-restore:/var/lib/etcd" \
  "gcr.io/etcd-development/etcd:$tag" /usr/local/bin/etcd \
  --name r --data-dir /var/lib/etcd/restored \
  --listen-client-urls https://0.0.0.0:2379 --advertise-client-urls https://localhost:2379 \
  --listen-peer-urls http://localhost:2380 --initial-advertise-peer-urls http://localhost:2380 \
  --initial-cluster r=http://localhost:2380 --max-txn-ops $(txn_ops) \
  --cert-file /tls/server.pem --key-file /tls/server-key.pem \
  --client-cert-auth --trusted-ca-file /tls/ca.pem >/dev/null
for _ in \$(seq 1 60); do
  curl -sf --cacert "$dir/ca.pem" --cert "$dir/client.pem" --key "$dir/client-key.pem" \
    "https://127.0.0.1:$((base + 9))/health" >/dev/null && { echo "hook: backup restored"; exit 0; }
  sleep 0.5
done
docker logs "$id-restore" >&2
exit 1
HOOK
chmod +x leader.sh leader-move.sh leader-kill.sh partition.sh restore.sh settle.sh

export KNOTREL_TEST_L2_ENDPOINTS="https://127.0.0.1:$((base + 1)),https://127.0.0.1:$((base + 2)),https://127.0.0.1:$((base + 3))"
export KNOTREL_TEST_L2_CA="$dir/ca.pem" KNOTREL_TEST_L2_CERT="$dir/client.pem" \
    KNOTREL_TEST_L2_KEY="$dir/client-key.pem" KNOTREL_TEST_L2_HOOKS="$dir" \
    KNOTREL_TEST_L2_TAG="$tag" KNOTREL_TEST_L2_REQUIRED=1 \
    KNOTREL_TEST_L2_RESTORE="https://127.0.0.1:$((base + 9))"
if [[ -n "${KNOTREL_L2_KEEP:-}" ]]; then
    env | grep '^KNOTREL_TEST_L2_' | sed 's/^/export /'
    exit 0
fi
cd "$repo"
echo "## layout 2 on etcd $tag, three members, authentication on"
cargo test -p knotrel-cluster --locked --lib etcd::layout2::tests -- --ignored --test-threads=1 --nocapture
echo "## server nodes on layout 2, etcd $tag"
cargo test -p knotrel-server --locked --features test-support --lib cluster::layout2_etcd_tests -- --ignored --test-threads=1 --nocapture
echo "## replicated graphs under faults, etcd $tag"
cargo test -p knotrel-server --locked --features test-support --test replication_faults -- --ignored --test-threads=1 --nocapture
