#!/usr/bin/env bash
# Checks two cluster nodes that share a backup directory on a real network
# file system (ADR 0054): backups that follow a moved graph, concurrent
# backups under one name, and a server that is cut off while backups,
# restores and replaces run.
#
#   sudo apt-get install nfs-kernel-server
#   scripts/nfs-backup-check.sh [command ...]
#
# The command runs knotrel-server's unit tests, up to and without the test
# filter; scripts/coverage.sh passes its own.
#
# Linux only, for a disposable machine: it needs sudo, exports a new
# directory to 127.0.0.1, mounts it twice over NFS 4.2 with separate caches
# (nosharecache), as two machines would have, and drops the server's traffic
# with iptables during the outage test. It undoes all of it at the end.
#
# Limits: one kernel is both clients and the server, so this does not cover
# a real network's latency, or other servers and file systems.
set -euo pipefail

[ "$(uname -s)" = Linux ] || { echo "Linux only" >&2; exit 2; }
cd "$(dirname "$0")/.."

work=$(mktemp -d /tmp/knotrel-nfs.XXXXXX)
export_dir="$work/export"
exports_file=/etc/exports.d/knotrel-backup-check.exports
rule=(-i lo -p tcp --dport 2049 -j DROP)
mkdir "$export_dir" "$work/n0" "$work/n1"

cleanup() {
  while sudo iptables -D INPUT "${rule[@]}" 2>/dev/null; do :; done
  sudo umount -f -l "$work/n0" "$work/n1" 2>/dev/null || true
  sudo rm -f "$exports_file"
  sudo exportfs -ra || true
  rm -rf "$work"
}
trap cleanup EXIT

sudo mkdir -p /etc/exports.d
echo "$export_dir 127.0.0.1(rw,sync,no_subtree_check,fsid=54)" | sudo tee "$exports_file" >/dev/null
sudo systemctl start nfs-server
sudo exportfs -ra
for node in n0 n1; do
  sudo mount -t nfs -o vers=4.2,hard,nosharecache "127.0.0.1:$export_dir" "$work/$node"
done
findmnt -t nfs4 -o TARGET,SOURCE,OPTIONS

control="$work/control"
cat >"$control" <<EOF
#!/usr/bin/env bash
case "\$1" in
  stop) sudo iptables -I INPUT ${rule[*]} ;;
  start) sudo iptables -D INPUT ${rule[*]} ;;
  *) exit 2 ;;
esac
EOF
chmod +x "$control"

export KNOTREL_TEST_NFS_MOUNTS="$work/n0:$work/n1"
export KNOTREL_TEST_NFS_CONTROL="$control"
log="$work/test.log"
[ $# -gt 0 ] || set -- cargo test -p knotrel-server --locked --features test-support --lib --
"$@" backup::nfs_tests:: --ignored --test-threads=1 --nocapture | tee "$log"
# A renamed test must not turn this check into one of nothing.
grep -q "test result: ok. 3 passed" "$log"
