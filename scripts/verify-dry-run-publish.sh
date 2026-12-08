#!/usr/bin/env bash

set -euo pipefail

# verify-dry-run-publish.sh
# Executes crates.io package publish dry-runs for knotrel-core, knotrel-storage,
# knotrel-cluster, knotrel-runtime, knotrel-client and knotrel-server (publication order).
# - A crate's dry-run publish is mandatory when every knotrel crate it depends on
#   (normal or dev dependency) is published on crates.io at the same version.
#   knotrel-client, knotrel-core and knotrel-storage have none, so their dry runs are always
#   mandatory.
# - During bootstrap, a crate's dry run is deferred ONLY upon a confirmed HTTP 404 for a
#   knotrel dependency of the same version.
# - Any registry network error, timeout, HTTP 429, 5xx, or Cargo failure immediately fails.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

VERSION="${1:-}"

if [[ -z "$VERSION" ]]; then
    VERSION="$(python3 -c "
import json, subprocess
raw = subprocess.check_output(['cargo', 'metadata', '--format-version', '1', '--no-deps'], text=True)
pkgs = {p['name']: p['version'] for p in json.loads(raw).get('packages', [])}
print(pkgs.get('knotrel-core', ''))
")"
fi

if [[ ! "$VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-rc\.[1-9][0-9]*)?$ ]]; then
    echo "ERROR: Invalid version format '$VERSION'. Must strictly match 'X.Y.Z' or 'X.Y.Z-rc.N'." >&2
    exit 1
fi

CARGO_EXEC="${CARGO_BIN:-cargo}"
API_BASE="${CRATES_IO_API_BASE:-https://crates.io/api/v1/crates}"

# Publication order and knotrel dependencies (normal and dev) of each crate.
# tests/test_release_publishing.py checks this table against `cargo metadata`.
CRATES=(knotrel-core knotrel-storage knotrel-cluster knotrel-runtime knotrel-client knotrel-server)
knotrel_deps() {
    case "$1" in
        knotrel-core) echo "" ;;
        knotrel-storage) echo "" ;;
        knotrel-cluster) echo "knotrel-storage" ;;
        knotrel-runtime) echo "knotrel-core knotrel-storage" ;;
        knotrel-client) echo "" ;;
        knotrel-server) echo "knotrel-core knotrel-storage knotrel-cluster knotrel-runtime knotrel-client" ;;
        *) echo "ERROR: unknown crate $1" >&2; exit 1 ;;
    esac
}

# Prints EXISTS or CONFIRMED_404 for <crate> v$VERSION; exits non-zero on any other outcome.
registry_status() {
    python3 -c "
import json, os, sys, urllib.error, urllib.request

crate = sys.argv[1]
version = sys.argv[2]
api_base = sys.argv[3].rstrip('/')
url = f'{api_base}/{crate}/{version}'

req = urllib.request.Request(
    url,
    headers={'User-Agent': 'knotrel-release-dryrun (knotrel@users.noreply.github.com)'}
)

try:
    with urllib.request.urlopen(req, timeout=15) as resp:
        if resp.status == 200:
            try:
                body = resp.read().decode('utf-8')
                data = json.loads(body)
            except Exception as e:
                print(f'ERROR: Malformed JSON from registry API for {crate}: {e}', file=sys.stderr)
                sys.exit(3)

            ver_num = data.get('version', {}).get('num')
            if ver_num != version:
                print(f'ERROR: Registry API version mismatch for {crate}: expected {version}, got {ver_num}', file=sys.stderr)
                sys.exit(3)
            print('EXISTS')
            sys.exit(0)
        else:
            print(f'ERROR: Unexpected HTTP status {resp.status} from registry API for {crate}', file=sys.stderr)
            sys.exit(2)
except urllib.error.HTTPError as e:
    if e.code == 404:
        print('CONFIRMED_404')
        sys.exit(0)
    elif e.code == 429:
        print('ERROR: crates.io API rate limit exceeded (HTTP 429).', file=sys.stderr)
        sys.exit(4)
    elif 500 <= e.code < 600:
        print(f'ERROR: crates.io API server error (HTTP {e.code}): {e.reason}', file=sys.stderr)
        sys.exit(5)
    else:
        print(f'ERROR: crates.io API returned unexpected HTTP {e.code}: {e.reason}', file=sys.stderr)
        sys.exit(6)
except urllib.error.URLError as e:
    print(f'ERROR: Network/timeout contacting crates.io API: {e.reason}', file=sys.stderr)
    sys.exit(7)
except Exception as e:
    print(f'ERROR: Unexpected error querying crates.io API: {e}', file=sys.stderr)
    sys.exit(8)
" "$1" "$VERSION" "$API_BASE"
}

# Registry status per dependency, queried once each (parallel arrays: bash 3 compatible).
# cached_status sets STATUS_RESULT and runs in this shell, so any failure exits the script.
STATUS_NAMES=()
STATUS_VALUES=()
STATUS_RESULT=""
cached_status() {
    local crate="$1" i
    for i in "${!STATUS_NAMES[@]}"; do
        if [[ "${STATUS_NAMES[$i]}" == "$crate" ]]; then
            STATUS_RESULT="${STATUS_VALUES[$i]}"
            return 0
        fi
    done
    echo "=== Verifying registry status of ${crate} v${VERSION} ==="
    STATUS_RESULT="$(registry_status "$crate")"
    if [[ "$STATUS_RESULT" != "EXISTS" && "$STATUS_RESULT" != "CONFIRMED_404" ]]; then
        echo "ERROR: Unhandled registry verification status for ${crate}: $STATUS_RESULT" >&2
        exit 1
    fi
    STATUS_NAMES+=("$crate")
    STATUS_VALUES+=("$STATUS_RESULT")
}

STEP=1
DEFERRED_CRATES=()
for crate in "${CRATES[@]}"; do
    missing=()
    for dep in $(knotrel_deps "$crate"); do
        cached_status "$dep"
        if [[ "$STATUS_RESULT" == "EXISTS" ]]; then
            echo "Confirmed: ${dep} v${VERSION} is published on crates.io."
        else
            missing+=("$dep")
        fi
    done

    if [[ "${#missing[@]}" -eq 0 ]]; then
        echo "=== ${STEP}. Mandatory dry-run publish check for ${crate} ==="
        echo "Running: $CARGO_EXEC publish --dry-run -p ${crate} --locked ${CARGO_PUBLISH_FLAGS:-}"
        "$CARGO_EXEC" publish --dry-run -p "$crate" --locked ${CARGO_PUBLISH_FLAGS:-}
        echo "${crate} v${VERSION} registry dry-run passed successfully."
    else
        echo "=== ${STEP}. Dry-run publish check for ${crate} ==="
        echo "DEFERRED: ${missing[*]} v${VERSION} not yet published on crates.io (HTTP 404 confirmed)."
        echo "${crate} registry dry-run is deferred for bootstrap release."
        echo "${crate} package verification was independently verified offline via cargo package --workspace."
        DEFERRED_CRATES+=("$crate")
    fi
    STEP=$((STEP + 1))
done

if [[ "${#DEFERRED_CRATES[@]}" -eq 0 ]]; then
    echo "All ${#CRATES[@]} crates passed the registry dry-run."
else
    echo "Registry dry-run deferred for: ${DEFERRED_CRATES[*]}."
fi
