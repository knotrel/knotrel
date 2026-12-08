#!/usr/bin/env bash

set -euo pipefail

# verify-source-packages.sh
# Packages knotrel-client, knotrel-cluster, knotrel-core, knotrel-runtime,
# knotrel-server and knotrel-storage into .crate archives, extracts them into
# an isolated temporary directory outside the workspace, verifies license
# integrity, patches the server's dependencies to the extracted client,
# cluster, core, runtime and storage, and validates offline buildability
# (knotrel-storage and knotrel-client have no knotrel dependencies and also
# build on their own). knotrel-server depends on knotrel-cluster (cluster
# mode, experimental, off by default) and, for its tests, on knotrel-client.
# Finally, an application outside the workspace that depends only on the
# extracted knotrel-client builds the client's `connected` example and runs
# it against the extracted server.
# Supports dynamic version detection from Cargo metadata or an explicit version argument.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

REQUESTED_VERSION="${1:-}"
REQUESTED_VERSION="${REQUESTED_VERSION#v}"

echo "=== 1. Resolving candidate package version ==="
READ_VERSIONS="$(python3 -c "
import json, subprocess, sys

raw_meta = subprocess.check_output(
    ['cargo', 'metadata', '--format-version', '1', '--no-deps'],
    cwd='${REPO_ROOT}',
    text=True
)
meta = json.loads(raw_meta)
pkgs = {p['name']: p['version'] for p in meta.get('packages', [])}

core_ver = pkgs.get('knotrel-core')
runtime_ver = pkgs.get('knotrel-runtime')
server_ver = pkgs.get('knotrel-server')

if not core_ver or not runtime_ver or not server_ver:
    print('ERROR: Could not locate knotrel-core, knotrel-runtime or knotrel-server in workspace metadata.', file=sys.stderr)
    sys.exit(1)

if not core_ver == runtime_ver == server_ver:
    print(f'ERROR: Workspace crate version mismatch: knotrel-core={core_ver}, knotrel-runtime={runtime_ver}, knotrel-server={server_ver}', file=sys.stderr)
    sys.exit(1)

req_ver = sys.argv[1] if len(sys.argv) > 1 and sys.argv[1] else ''
if req_ver:
    if req_ver != core_ver:
        print(f'ERROR: Requested version {req_ver} does not match workspace metadata version {core_ver}', file=sys.stderr)
        sys.exit(1)

print(f'{core_ver}')
" "${REQUESTED_VERSION}")"

VERSION="$READ_VERSIONS"
echo "Candidate package version: $VERSION"

echo "=== 2. Cleaning stale package directory ==="
# Prevent accidental reuse or detection of stale artifacts from prior runs/versions
rm -rf target/package

echo "=== 3. Preparation: Fetching locked dependencies ==="
cargo fetch --locked

echo "=== 4. Packaging and verifying workspace crates offline ==="
cargo package --workspace --offline --allow-dirty

CORE_CRATE="target/package/knotrel-core-${VERSION}.crate"
RUNTIME_CRATE="target/package/knotrel-runtime-${VERSION}.crate"
SERVER_CRATE="target/package/knotrel-server-${VERSION}.crate"
STORAGE_CRATE="target/package/knotrel-storage-${VERSION}.crate"
CLUSTER_CRATE="target/package/knotrel-cluster-${VERSION}.crate"
CLIENT_CRATE="target/package/knotrel-client-${VERSION}.crate"

for crate_file in "$CORE_CRATE" "$RUNTIME_CRATE" "$SERVER_CRATE" "$STORAGE_CRATE" "$CLUSTER_CRATE" "$CLIENT_CRATE"; do
    if [[ ! -f "$crate_file" ]]; then
        echo "ERROR: Expected $crate_file does not exist." >&2
        exit 1
    fi
done

# Reject unexpected/stale crate files in target/package
CRATE_COUNT="$(find target/package -maxdepth 1 -name '*.crate' | wc -l | tr -d ' ')"
if [[ "$CRATE_COUNT" -ne 6 ]]; then
    echo "ERROR: Unexpected number of .crate archives in target/package (expected 6, found $CRATE_COUNT)." >&2
    exit 1
fi

echo "=== 5. Creating isolated temporary directory ==="
TMP_DIR="$(mktemp -d 2>/dev/null || mktemp -d -t 'knotrel-src-verify')"
cleanup() {
    rm -rf "$TMP_DIR"
}
trap cleanup EXIT INT TERM

echo "Extracted workspace directory: $TMP_DIR"

echo "=== 6. Extracting source archives ==="
tar -xzf "$CORE_CRATE" -C "$TMP_DIR"
tar -xzf "$RUNTIME_CRATE" -C "$TMP_DIR"
tar -xzf "$SERVER_CRATE" -C "$TMP_DIR"
tar -xzf "$STORAGE_CRATE" -C "$TMP_DIR"
tar -xzf "$CLUSTER_CRATE" -C "$TMP_DIR"
tar -xzf "$CLIENT_CRATE" -C "$TMP_DIR"

EXTRACTED_CORE="$TMP_DIR/knotrel-core-${VERSION}"
EXTRACTED_RUNTIME="$TMP_DIR/knotrel-runtime-${VERSION}"
EXTRACTED_SERVER="$TMP_DIR/knotrel-server-${VERSION}"
EXTRACTED_STORAGE="$TMP_DIR/knotrel-storage-${VERSION}"
EXTRACTED_CLUSTER="$TMP_DIR/knotrel-cluster-${VERSION}"
EXTRACTED_CLIENT="$TMP_DIR/knotrel-client-${VERSION}"

if [[ ! -d "$EXTRACTED_CORE" || ! -d "$EXTRACTED_RUNTIME" || ! -d "$EXTRACTED_SERVER" || ! -d "$EXTRACTED_STORAGE" || ! -d "$EXTRACTED_CLUSTER" || ! -d "$EXTRACTED_CLIENT" ]]; then
    echo "ERROR: Failed to find extracted directories in $TMP_DIR." >&2
    exit 1
fi

echo "=== 7. Verifying licenses in extracted packages ==="
for extracted in "$EXTRACTED_CORE" "$EXTRACTED_RUNTIME" "$EXTRACTED_SERVER" "$EXTRACTED_STORAGE" "$EXTRACTED_CLUSTER" "$EXTRACTED_CLIENT"; do
    name="$(basename "$extracted")"
    if [[ ! -f "$extracted/LICENSE.md" ]]; then
        echo "ERROR: LICENSE.md missing from $name archive." >&2
        exit 1
    fi
    if ! cmp -s "$REPO_ROOT/LICENSE.md" "$extracted/LICENSE.md"; then
        echo "ERROR: LICENSE.md in $name does not match repository LICENSE.md." >&2
        exit 1
    fi
    if ! grep -q "Elastic License 2.0" "$extracted/LICENSE.md"; then
        echo "ERROR: Elastic License 2.0 text missing from $name LICENSE.md." >&2
        exit 1
    fi
done
echo "License verification succeeded for all packages."

echo "=== 8. Configuring isolated Cargo resolution override ==="
mkdir -p "$EXTRACTED_SERVER/.cargo"
cat << EOF > "$EXTRACTED_SERVER/.cargo/config.toml"
[patch.crates-io]
knotrel-client = { path = "../knotrel-client-${VERSION}" }
knotrel-cluster = { path = "../knotrel-cluster-${VERSION}" }
knotrel-core = { path = "../knotrel-core-${VERSION}" }
knotrel-runtime = { path = "../knotrel-runtime-${VERSION}" }
knotrel-storage = { path = "../knotrel-storage-${VERSION}" }
EOF

echo "=== 9. Validating exact isolated dependency resolution via metadata ==="
python3 -c "
import json, os, subprocess, sys

server_dir = sys.argv[1]
expected_core_manifest = os.path.realpath(sys.argv[2])
repo_root = os.path.realpath(sys.argv[3])

raw_meta = subprocess.check_output(
    ['cargo', 'metadata', '--format-version', '1', '--offline'],
    cwd=server_dir,
    text=True
)
meta = json.loads(raw_meta)
core_packages = [p for p in meta.get('packages', []) if p.get('name') == 'knotrel-core']

if not core_packages:
    print('ERROR: knotrel-core not found in cargo metadata packages list', file=sys.stderr)
    sys.exit(1)

resolved_manifest = os.path.realpath(core_packages[0]['manifest_path'])

print(f'Expected core manifest: {expected_core_manifest}')
print(f'Resolved core manifest: {resolved_manifest}')

if resolved_manifest != expected_core_manifest:
    print(f'ERROR: Manifest path mismatch! Expected {expected_core_manifest}, got {resolved_manifest}', file=sys.stderr)
    sys.exit(1)

if resolved_manifest.startswith(repo_root):
    print(f'ERROR: Resolved core manifest is inside repository root ({repo_root})!', file=sys.stderr)
    sys.exit(1)

print('Confirmed: knotrel-core resolved exactly and exclusively from the isolated extracted source archive.')

expected_runtime_manifest = os.path.realpath(sys.argv[4])
runtime_packages = [p for p in meta.get('packages', []) if p.get('name') == 'knotrel-runtime']
if not runtime_packages:
    print('ERROR: knotrel-runtime not found in cargo metadata packages list', file=sys.stderr)
    sys.exit(1)
resolved_runtime = os.path.realpath(runtime_packages[0]['manifest_path'])
print(f'Expected runtime manifest: {expected_runtime_manifest}')
print(f'Resolved runtime manifest: {resolved_runtime}')
if resolved_runtime != expected_runtime_manifest or resolved_runtime.startswith(repo_root):
    print(f'ERROR: knotrel-runtime not resolved from the extracted archive: {resolved_runtime}', file=sys.stderr)
    sys.exit(1)
print('Confirmed: knotrel-runtime resolved exactly and exclusively from the isolated extracted source archive.')

expected_storage_manifest = os.path.realpath(sys.argv[5])
storage_packages = [p for p in meta.get('packages', []) if p.get('name') == 'knotrel-storage']
if not storage_packages:
    print('ERROR: knotrel-storage not found in cargo metadata packages list', file=sys.stderr)
    sys.exit(1)
resolved_storage = os.path.realpath(storage_packages[0]['manifest_path'])
print(f'Expected storage manifest: {expected_storage_manifest}')
print(f'Resolved storage manifest: {resolved_storage}')
if resolved_storage != expected_storage_manifest or resolved_storage.startswith(repo_root):
    print(f'ERROR: knotrel-storage not resolved from the extracted archive: {resolved_storage}', file=sys.stderr)
    sys.exit(1)
print('Confirmed: knotrel-storage resolved exactly and exclusively from the isolated extracted source archive.')

expected_cluster_manifest = os.path.realpath(sys.argv[6])
cluster_packages = [p for p in meta.get('packages', []) if p.get('name') == 'knotrel-cluster']
if not cluster_packages:
    print('ERROR: knotrel-cluster not found in cargo metadata packages list', file=sys.stderr)
    sys.exit(1)
resolved_cluster = os.path.realpath(cluster_packages[0]['manifest_path'])
print(f'Expected cluster manifest: {expected_cluster_manifest}')
print(f'Resolved cluster manifest: {resolved_cluster}')
if resolved_cluster != expected_cluster_manifest or resolved_cluster.startswith(repo_root):
    print(f'ERROR: knotrel-cluster not resolved from the extracted archive: {resolved_cluster}', file=sys.stderr)
    sys.exit(1)
print('Confirmed: knotrel-cluster resolved exactly and exclusively from the isolated extracted source archive.')

expected_client_manifest = os.path.realpath(sys.argv[7])
client_packages = [p for p in meta.get('packages', []) if p.get('name') == 'knotrel-client']
if not client_packages:
    print('ERROR: knotrel-client not found in cargo metadata packages list', file=sys.stderr)
    sys.exit(1)
resolved_client = os.path.realpath(client_packages[0]['manifest_path'])
print(f'Expected client manifest: {expected_client_manifest}')
print(f'Resolved client manifest: {resolved_client}')
if resolved_client != expected_client_manifest or resolved_client.startswith(repo_root):
    print(f'ERROR: knotrel-client not resolved from the extracted archive: {resolved_client}', file=sys.stderr)
    sys.exit(1)
print('Confirmed: knotrel-client resolved exactly and exclusively from the isolated extracted source archive.')
" "$EXTRACTED_SERVER" "$EXTRACTED_CORE/Cargo.toml" "$REPO_ROOT" "$EXTRACTED_RUNTIME/Cargo.toml" "$EXTRACTED_STORAGE/Cargo.toml" "$EXTRACTED_CLUSTER/Cargo.toml" "$EXTRACTED_CLIENT/Cargo.toml"

echo "=== 10. Building extracted knotrel-server against extracted client, cluster, core, runtime and storage ==="
(
    cd "$EXTRACTED_SERVER"
    cargo build --offline --locked
    cargo test --offline --locked --no-run
)

echo "=== 11. Building extracted knotrel-storage (no dependencies) ==="
(
    cd "$EXTRACTED_STORAGE"
    cargo check --offline --locked
    cargo test --offline --locked --no-run
)

echo "=== 12. Building extracted knotrel-client (no knotrel dependencies) ==="
(
    cd "$EXTRACTED_CLIENT"
    cargo check --offline --locked
    cargo build --offline --locked --examples
)

echo "=== 13. Running the client example from an application outside the workspace ==="
# The application depends only on the extracted knotrel-client and on tokio,
# as the crate's README tells users to; its main is the packaged example.
APP_DIR="$TMP_DIR/client-app"
mkdir -p "$APP_DIR/src" "$APP_DIR/.cargo"
cp "$EXTRACTED_CLIENT/examples/connected.rs" "$APP_DIR/src/main.rs"
cat << EOF > "$APP_DIR/Cargo.toml"
[package]
name = "client-app"
version = "0.0.0"
edition = "2024"
publish = false

[dependencies]
knotrel-client = "${VERSION}"
tokio = { version = "1", features = ["macros", "rt"] }

[workspace]
EOF
cat << EOF > "$APP_DIR/.cargo/config.toml"
[patch.crates-io]
knotrel-client = { path = "../knotrel-client-${VERSION}" }
EOF
# Seeding the application with the workspace lockfile keeps the offline build
# on the versions already in the cargo cache: without a lockfile, cargo would
# resolve afresh and fail if one of them had been yanked upstream since.
cp "$REPO_ROOT/Cargo.lock" "$APP_DIR/Cargo.lock"
(
    cd "$APP_DIR"
    cargo build --offline
    APP_TREE="$(cargo tree --offline --prefix none --edges normal)"
    if grep -E '^knotrel-(core|server|runtime|storage|cluster) ' <<< "$APP_TREE"; then
        echo "ERROR: the application depends on a Knotrel crate other than knotrel-client." >&2
        exit 1
    fi
)
SERVER_BINARY="$EXTRACTED_SERVER/target/debug/knotrel-server"
[[ -x "$SERVER_BINARY" ]] || SERVER_BINARY="$SERVER_BINARY.exe"
APP_BINARY="$APP_DIR/target/debug/client-app"
[[ -x "$APP_BINARY" ]] || APP_BINARY="$APP_BINARY.exe"
python3 "$REPO_ROOT/scripts/run-client-example.py" "$SERVER_BINARY" -- "$APP_BINARY"

echo "=== Source package verification succeeded! ==="
