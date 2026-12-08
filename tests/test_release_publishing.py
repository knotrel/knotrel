#!/usr/bin/env python3
"""
Comprehensive test suite for Knotrel release publishing engineering.
Validates all findings from Astra's review:
- HIGH 1: Fix false-success in server publishing dry-run
- HIGH 2: Bind published crate content to candidate release bundle with clean checkout & locked packaging
- HIGH 3: Idempotent draft release creation with size & digest verification and tag resolution
- HIGH 4: Automatic release finalization with full 22-asset bundle verification and boolean isDraft check
- MEDIUM 5: Preflight both crate versions before any upload
- MEDIUM 6: Verify actual registry and Cargo index readiness with true deadline & valid Cargo probe
- MEDIUM 7: Dynamic versioning and stale archive rejection in source verify
"""

import hashlib
import http.server
import json
import re
import os
import shutil
import socketserver
import subprocess
import sys
import tempfile
import threading
import unittest

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))

def compute_sha256(filepath):
    h = hashlib.sha256()
    with open(filepath, "rb") as f:
        while chunk := f.read(65536):
            h.update(chunk)
    return h.hexdigest()

class MockServer:
    def __init__(self, routes):
        self.routes = routes
        self.requests_log = []
        outer = self

        class Handler(http.server.SimpleHTTPRequestHandler):
            def do_GET(self):
                outer.requests_log.append(self.path)
                for route_prefix, (code, headers, body) in outer.routes.items():
                    if self.path.startswith(route_prefix):
                        self.send_response(code)
                        for k, v in headers.items():
                            self.send_header(k, v)
                        self.end_headers()
                        self.wfile.write(body if isinstance(body, bytes) else body.encode("utf-8"))
                        return
                self.send_response(404)
                self.end_headers()
                self.wfile.write(b"Not Found")

            def log_message(self, format, *args):
                pass

        self.httpd = socketserver.TCPServer(("127.0.0.1", 0), Handler)
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever)
        self.thread.daemon = True
        self.thread.start()

    def url(self):
        return f"http://127.0.0.1:{self.port}"

    def shutdown(self):
        self.httpd.shutdown()
        self.httpd.server_close()


def create_release_test_assets(assets_dir, version="0.1.0", dummy_content=b"test-asset-data-content"):
    tag_name = f"v{version}"
    expected_files = [
        f"knotrel-server-{tag_name}-x86_64-unknown-linux-gnu.tar.gz",
        f"knotrel-server-{tag_name}-x86_64-unknown-linux-gnu.tar.gz.sha256",
        f"knotrel-server-{tag_name}-x86_64-unknown-linux-gnu-metadata.json",
        f"knotrel-server-{tag_name}-aarch64-apple-darwin.tar.gz",
        f"knotrel-server-{tag_name}-aarch64-apple-darwin.tar.gz.sha256",
        f"knotrel-server-{tag_name}-aarch64-apple-darwin-metadata.json",
        f"knotrel-server-{tag_name}-x86_64-pc-windows-msvc.zip",
        f"knotrel-server-{tag_name}-x86_64-pc-windows-msvc.zip.sha256",
        f"knotrel-server-{tag_name}-x86_64-pc-windows-msvc-metadata.json",
        f"knotrel-core-{version}.crate",
        f"knotrel-core-{version}.crate.sha256",
        f"knotrel-storage-{version}.crate",
        f"knotrel-storage-{version}.crate.sha256",
        f"knotrel-cluster-{version}.crate",
        f"knotrel-cluster-{version}.crate.sha256",
        f"knotrel-runtime-{version}.crate",
        f"knotrel-client-{version}.crate",
        f"knotrel-runtime-{version}.crate.sha256",
        f"knotrel-client-{version}.crate.sha256",
        f"knotrel-server-{version}.crate",
        f"knotrel-server-{version}.crate.sha256",
        "SHA256SUMS",
    ]
    os.makedirs(assets_dir, exist_ok=True)
    for f in expected_files:
        p = os.path.join(assets_dir, f)
        with open(p, "wb") as out:
            out.write(dummy_content + f.encode("utf-8"))
    return expected_files


def published_routes(assets_dir, version, crates=("knotrel-storage", "knotrel-cluster", "knotrel-runtime", "knotrel-client")):
    """Mock crates.io routes reporting each crate as published with its bundle checksum."""
    routes = {}
    for crate in crates:
        sha = compute_sha256(os.path.join(assets_dir, f"{crate}-{version}.crate"))
        routes[f"/{crate}/{version}"] = (200, {"Content-Type": "application/json"},
                                         json.dumps({"version": {"num": version, "checksum": sha}}))
    return routes


def setup_test_repo(path):
    os.makedirs(path, exist_ok=True)
    subprocess.check_call(["git", "init"], cwd=path, stdout=subprocess.DEVNULL)
    subprocess.check_call(["git", "config", "user.name", "Test"], cwd=path)
    subprocess.check_call(["git", "config", "user.email", "test@example.com"], cwd=path)

    with open(os.path.join(path, "Cargo.toml"), "w") as f:
        f.write('[workspace]\nmembers = ["crates/*"]\n[workspace.package]\nversion = "0.1.0"\n')
    os.makedirs(os.path.join(path, "crates", "knotrel-core", "src"), exist_ok=True)
    with open(os.path.join(path, "crates", "knotrel-core", "src", "lib.rs"), "w") as f:
        f.write("pub fn core() {}\n")
    with open(os.path.join(path, "crates", "knotrel-core", "Cargo.toml"), "w") as f:
        f.write('[package]\nname = "knotrel-core"\nversion = "0.1.0"\nedition = "2021"\n')

    for name in ("knotrel-storage", "knotrel-cluster", "knotrel-runtime", "knotrel-client", "knotrel-server"):
        os.makedirs(os.path.join(path, "crates", name, "src"), exist_ok=True)
        with open(os.path.join(path, "crates", name, "src", "lib.rs"), "w") as f:
            f.write("pub fn crate_fn() {}\n")
        with open(os.path.join(path, "crates", name, "Cargo.toml"), "w") as f:
            f.write(f'[package]\nname = "{name}"\nversion = "0.1.0"\nedition = "2021"\n')

    subprocess.check_call(["git", "add", "."], cwd=path)
    subprocess.check_call(["git", "commit", "-m", "init"], cwd=path, stdout=subprocess.DEVNULL)
    head_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=path, text=True).strip()
    subprocess.check_call(["git", "tag", "v0.1.0", head_sha], cwd=path)
    return head_sha


class TestHigh1ServerDryRun(unittest.TestCase):
    """HIGH 1: Fix false-success handling in server publishing dry-run"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.mock_cargo = os.path.join(self.temp_dir, "mock_cargo.sh")

    def tearDown(self):
        shutil.rmtree(self.temp_dir)

    def test_astra_false_green_scenario_reproduced_and_fails(self):
        """Core returns 200, but Server cargo publish dry-run fails with code 101. Must fail."""
        mock = MockServer({
            "/knotrel-core/0.1.0": (200, {"Content-Type": "application/json"}, '{"version": {"num": "0.1.0"}}'),
            "/knotrel-storage/0.1.0": (200, {"Content-Type": "application/json"}, '{"version": {"num": "0.1.0"}}'),
            "/knotrel-cluster/0.1.0": (200, {"Content-Type": "application/json"}, '{"version": {"num": "0.1.0"}}'),
            "/knotrel-runtime/0.1.0": (200, {"Content-Type": "application/json"}, '{"version": {"num": "0.1.0"}}'),
            "/knotrel-client/0.1.0": (200, {"Content-Type": "application/json"}, '{"version": {"num": "0.1.0"}}'),
        })
        try:
            with open(self.mock_cargo, "w") as f:
                f.write("""#!/usr/bin/env bash
for arg in "$@"; do
    if [[ "$arg" == "knotrel-server" ]]; then
        echo "Cargo publish dry-run error for knotrel-server" >&2
        exit 101
    fi
done
exit 0
""")
            os.chmod(self.mock_cargo, 0o755)

            env = os.environ.copy()
            env["CRATES_IO_API_BASE"] = mock.url()
            env["CARGO_BIN"] = self.mock_cargo

            script = os.path.join(REPO_ROOT, "scripts/verify-dry-run-publish.sh")
            res = subprocess.run([script, "0.1.0"], env=env, capture_output=True, text=True)
            self.assertEqual(res.returncode, 101, f"Expected 101, got {res.returncode}. Output: {res.stdout}\n{res.stderr}")
            self.assertIn("Cargo publish dry-run error for knotrel-server", res.stderr)
        finally:
            mock.shutdown()

    def test_core_404_defers_server_dry_run_cleanly(self):
        """When core returns 404, server check is cleanly deferred without executing server publish."""
        mock = MockServer({
            "/knotrel-core/0.1.0": (404, {"Content-Type": "text/plain"}, "Not Found"),
        })
        try:
            with open(self.mock_cargo, "w") as f:
                f.write("""#!/usr/bin/env bash
for arg in "$@"; do
    if [[ "$arg" == "knotrel-server" ]]; then
        echo "ERROR: Server should not be called when core is 404" >&2
        exit 1
    fi
done
exit 0
""")
            os.chmod(self.mock_cargo, 0o755)

            env = os.environ.copy()
            env["CRATES_IO_API_BASE"] = mock.url()
            env["CARGO_BIN"] = self.mock_cargo

            script = os.path.join(REPO_ROOT, "scripts/verify-dry-run-publish.sh")
            res = subprocess.run([script, "0.1.0"], env=env, capture_output=True, text=True)
            self.assertEqual(res.returncode, 0)
            self.assertIn("DEFERRED:", res.stdout)
            self.assertIn("HTTP 404 confirmed", res.stdout)
        finally:
            mock.shutdown()

    def test_rate_limit_429_fails_validation(self):
        """HTTP 429 must fail validation, never treated as absent or success."""
        mock = MockServer({
            "/knotrel-core/0.1.0": (429, {"Content-Type": "text/plain"}, "Too Many Requests"),
        })
        try:
            with open(self.mock_cargo, "w") as f:
                f.write("#!/usr/bin/env bash\nexit 0\n")
            os.chmod(self.mock_cargo, 0o755)

            env = os.environ.copy()
            env["CRATES_IO_API_BASE"] = mock.url()
            env["CARGO_BIN"] = self.mock_cargo

            script = os.path.join(REPO_ROOT, "scripts/verify-dry-run-publish.sh")
            res = subprocess.run([script, "0.1.0"], env=env, capture_output=True, text=True)
            self.assertNotEqual(res.returncode, 0)
            self.assertIn("429", res.stderr)
        finally:
            mock.shutdown()

    def test_server_error_500_fails_validation(self):
        """HTTP 500 must fail validation."""
        mock = MockServer({
            "/knotrel-core/0.1.0": (500, {"Content-Type": "text/plain"}, "Internal Server Error"),
        })
        try:
            with open(self.mock_cargo, "w") as f:
                f.write("#!/usr/bin/env bash\nexit 0\n")
            os.chmod(self.mock_cargo, 0o755)

            env = os.environ.copy()
            env["CRATES_IO_API_BASE"] = mock.url()
            env["CARGO_BIN"] = self.mock_cargo

            script = os.path.join(REPO_ROOT, "scripts/verify-dry-run-publish.sh")
            res = subprocess.run([script, "0.1.0"], env=env, capture_output=True, text=True)
            self.assertNotEqual(res.returncode, 0)
            self.assertIn("500", res.stderr)
        finally:
            mock.shutdown()


class TestHigh2PublishIntegrity(unittest.TestCase):
    """HIGH 2: Bind published crate content to validated candidate release bundle"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.assets_dir = os.path.join(self.temp_dir, "assets")
        create_release_test_assets(self.assets_dir, "0.1.0")

        # Create isolated clean git repo for testing checkout status validation
        self.test_repo = os.path.join(self.temp_dir, "test_repo")
        self.head_sha = setup_test_repo(self.test_repo)

    def tearDown(self):
        shutil.rmtree(self.temp_dir)

    def test_untracked_files_in_checkout_rejected(self):
        """Script must reject working tree containing untracked files."""
        script = os.path.join(REPO_ROOT, "scripts/publish-crates.sh")
        # Add an untracked file into test_repo
        with open(os.path.join(self.test_repo, "untracked.txt"), "w") as f:
            f.write("untracked")

        env = os.environ.copy()
        env["CARGO_REGISTRY_TOKEN"] = "token"
        env["KNOTREL_REPO_DIR"] = self.test_repo
        res = subprocess.run([script, "0.1.0", self.head_sha, self.assets_dir], env=env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 1)
        self.assertIn("Working tree contains untracked files", res.stderr)

    def test_unstaged_modifications_rejected(self):
        """Script must reject working tree containing unstaged changes."""
        script = os.path.join(REPO_ROOT, "scripts/publish-crates.sh")
        with open(os.path.join(self.test_repo, "Cargo.toml"), "a") as f:
            f.write("# modification\n")

        env = os.environ.copy()
        env["CARGO_REGISTRY_TOKEN"] = "token"
        env["KNOTREL_REPO_DIR"] = self.test_repo
        res = subprocess.run([script, "0.1.0", self.head_sha, self.assets_dir], env=env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 1)
        self.assertIn("Working tree contains unstaged changes", res.stderr)

    def test_staged_changes_rejected(self):
        """Script must reject working tree containing staged uncommitted changes."""
        script = os.path.join(REPO_ROOT, "scripts/publish-crates.sh")
        with open(os.path.join(self.test_repo, "Cargo.toml"), "a") as f:
            f.write("# modification\n")
        subprocess.check_call(["git", "add", "Cargo.toml"], cwd=self.test_repo)

        env = os.environ.copy()
        env["CARGO_REGISTRY_TOKEN"] = "token"
        env["KNOTREL_REPO_DIR"] = self.test_repo
        res = subprocess.run([script, "0.1.0", self.head_sha, self.assets_dir], env=env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 1)
        self.assertIn("Working tree contains staged uncommitted changes", res.stderr)

    def test_mismatched_candidate_sha_rejected(self):
        """Script must reject when candidate SHA does not match HEAD."""
        script = os.path.join(REPO_ROOT, "scripts/publish-crates.sh")
        wrong_sha = "0000000000000000000000000000000000000000"
        env = os.environ.copy()
        env["CARGO_REGISTRY_TOKEN"] = "token"
        env["KNOTREL_REPO_DIR"] = self.test_repo
        res = subprocess.run([script, "0.1.0", wrong_sha, self.assets_dir], env=env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 1)
        self.assertIn("does not match candidate commit SHA", res.stderr)

    def test_prospective_package_checksum_mismatch_rejected(self):
        """If newly generated prospective package checksum does not match bundle, abort before upload."""
        mock_cargo = os.path.join(self.temp_dir, "mock_cargo.sh")
        with open(mock_cargo, "w") as f:
            f.write(f"""#!/usr/bin/env bash
if [[ "$1" == "fetch" ]]; then
    exit 0
fi
if [[ "$1" == "package" ]]; then
    mkdir -p target/package
    echo "prospective-core-different-bytes" > target/package/knotrel-core-0.1.0.crate
    echo "prospective-storage-different-bytes" > target/package/knotrel-storage-0.1.0.crate
    echo "prospective-cluster-different-bytes" > target/package/knotrel-cluster-0.1.0.crate
    echo "prospective-runtime-different-bytes" > target/package/knotrel-runtime-0.1.0.crate
    echo "prospective-client-different-bytes" > target/package/knotrel-client-0.1.0.crate
    echo "prospective-server-different-bytes" > target/package/knotrel-server-0.1.0.crate
    exit 0
fi
if [[ "$1" == "publish" ]]; then
    echo "ERROR: cargo publish must not be called after checksum mismatch!" >&2
    exit 99
fi
exit 0
""")
        os.chmod(mock_cargo, 0o755)

        script = os.path.join(REPO_ROOT, "scripts/publish-crates.sh")
        env = os.environ.copy()
        env["CARGO_REGISTRY_TOKEN"] = "token"
        env["KNOTREL_REPO_DIR"] = self.test_repo
        env["CARGO_BIN"] = mock_cargo

        res = subprocess.run([script, "0.1.0", self.head_sha, self.assets_dir], env=env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 1)
        self.assertIn("Candidate drift detected before publication", res.stderr)


class TestHigh3DraftReleaseIdempotency(unittest.TestCase):
    """HIGH 3: Make GitHub draft release creation safely idempotent with size & digest verification"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.assets_dir = os.path.join(self.temp_dir, "assets")
        self.expected_files = create_release_test_assets(self.assets_dir, "0.1.0")
        self.mock_gh = os.path.join(self.temp_dir, "mock_gh.sh")

        # Create isolated test git repo
        self.test_repo = os.path.join(self.temp_dir, "test_repo")
        self.head_sha = setup_test_repo(self.test_repo)

    def tearDown(self):
        shutil.rmtree(self.temp_dir)

    def write_mock_gh(self, script_body):
        with open(self.mock_gh, "w") as f:
            f.write("#!/usr/bin/env bash\n" + script_body)
        os.chmod(self.mock_gh, 0o755)

    def run_script(self):
        script = os.path.join(REPO_ROOT, "scripts/create-or-verify-draft-release.sh")
        env = os.environ.copy()
        env["GH_BIN"] = self.mock_gh
        env["KNOTREL_REPO_DIR"] = self.test_repo
        return subprocess.run([script, "0.1.0", self.head_sha, self.assets_dir], env=env, capture_output=True, text=True)

    def test_scenario_1_no_draft_exists_creates_draft_with_target(self):
        """Scenario 1: No draft exists -> creates draft passing --target CANDIDATE_SHA."""
        log_file = os.path.join(self.temp_dir, "gh_args.log")
        self.write_mock_gh(f"""
echo "$@" >> "{log_file}"
if [[ "$*" == *"release view"* ]]; then
    echo "release not found" >&2
    exit 1
fi
if [[ "$*" == *"release create"* ]]; then
    exit 0
fi
exit 0
""")
        res = self.run_script()
        self.assertEqual(res.returncode, 0)
        self.assertIn("Draft GitHub Release v0.1.0 created successfully", res.stdout)
        with open(log_file) as f:
            args = f.read()
        self.assertIn("--target", args)
        self.assertIn(self.head_sha, args)
        self.assertNotIn("--prerelease", args)

    def test_scenario_2_matching_draft_exists_reuses_draft_safely(self):
        """Scenario 2: Matching draft with 22 assets, matching sizes and digests is safely reused."""
        assets_json = json.dumps([{"name": f, "size": os.path.getsize(os.path.join(self.assets_dir, f))} for f in self.expected_files])
        view_json = json.dumps({
            "isDraft": True,
            "tagName": "v0.1.0",
            "targetCommitish": "main",  # Branch name is accepted if tag resolves
            "assets": json.loads(assets_json),
        })
        self.write_mock_gh(f"""
if [[ "$*" == *"release view"* ]]; then
    cat << 'EOF'
{view_json}
EOF
    exit 0
fi
if [[ "$*" == *"release download"* ]]; then
    # Parse destination directory
    DIR=""
    while [[ "$#" -gt 0 ]]; do
        if [[ "$1" == "--dir" ]]; then
            DIR="$2"
            shift 2
        else
            shift
        fi
    done
    cp -r "{self.assets_dir}"/* "$DIR"/
    exit 0
fi
if [[ "$*" == *"release create"* ]]; then
    echo "ERROR: Should not create when matching draft exists!" >&2
    exit 1
fi
""")
        res = self.run_script()
        self.assertEqual(res.returncode, 0, f"Failed: {res.stdout}\n{res.stderr}")
        self.assertIn("All 22 release asset digests verified byte-for-byte", res.stdout)
        self.assertIn("Safely reusing existing draft release", res.stdout)

    def _view_with_extra_assets(self, extra):
        assets = [{"name": f, "size": os.path.getsize(os.path.join(self.assets_dir, f))} for f in self.expected_files]
        assets += [{"name": name, "size": 10} for name in extra]
        view_json = json.dumps({"isDraft": True, "tagName": "v0.1.0", "targetCommitish": "main", "assets": assets})
        self.write_mock_gh(f"""
if [[ "$*" == *"release view"* ]]; then
    cat << 'EOF'
{view_json}
EOF
    exit 0
fi
if [[ "$*" == *"release download"* ]]; then
    DIR=""
    while [[ "$#" -gt 0 ]]; do
        if [[ "$1" == "--dir" ]]; then DIR="$2"; shift 2; else shift; fi
    done
    cp -r "{self.assets_dir}"/* "$DIR"/
    exit 0
fi
if [[ "$*" == *"release create"* ]]; then
    echo "ERROR: Should not create when a release exists!" >&2
    exit 1
fi
""")
        return self.run_script()

    def test_console_assets_on_the_same_release_are_accepted(self):
        """Lockstep: the console workflow adds exactly its archive and checksum to v<version>."""
        res = self._view_with_extra_assets(["knotrel-console-0.1.0.tar.gz", "knotrel-console-0.1.0.tar.gz.sha256"])
        self.assertEqual(res.returncode, 0, f"Failed: {res.stdout}\n{res.stderr}")
        self.assertIn("Safely reusing existing draft release", res.stdout)

    def test_other_extra_assets_are_rejected(self):
        """Any other extra asset (including a console archive of another version) is rejected."""
        for extra in (["unexpected.bin"], ["knotrel-console-0.2.0.tar.gz"]):
            res = self._view_with_extra_assets(extra)
            self.assertNotEqual(res.returncode, 0, extra)
            self.assertIn("Unexpected asset inventory", res.stderr + res.stdout)

    def test_scenario_3_wrong_tag_name_rejected(self):
        """Draft with tagName mismatch (e.g. v0.2.0 vs 0.1.0) must fail."""
        assets_json = json.dumps([{"name": f, "size": os.path.getsize(os.path.join(self.assets_dir, f))} for f in self.expected_files])
        view_json = json.dumps({
            "isDraft": True,
            "tagName": "v0.2.0",
            "targetCommitish": self.head_sha,
            "assets": json.loads(assets_json),
        })
        self.write_mock_gh(f"""
if [[ "$*" == *"release view"* ]]; then
    cat << 'EOF'
{view_json}
EOF
    exit 0
fi
""")
        res = self.run_script()
        self.assertEqual(res.returncode, 1)
        self.assertIn("Tag mismatch", res.stderr)

    def test_scenario_4_missing_or_non_boolean_is_draft_rejected(self):
        """Release view missing boolean isDraft must fail."""
        view_json = json.dumps({
            "tagName": "v0.1.0",
            "targetCommitish": self.head_sha,
            "assets": [],
        })
        self.write_mock_gh(f"""
if [[ "$*" == *"release view"* ]]; then
    cat << 'EOF'
{view_json}
EOF
    exit 0
fi
""")
        res = self.run_script()
        self.assertEqual(res.returncode, 1)
        self.assertIn("Missing or invalid boolean isDraft", res.stderr)

    def test_scenario_5_asset_size_mismatch_rejected(self):
        """Draft with all correct asset names but mismatched size must fail before download."""
        assets = [{"name": f, "size": 999999} for f in self.expected_files]
        view_json = json.dumps({
            "isDraft": True,
            "tagName": "v0.1.0",
            "targetCommitish": self.head_sha,
            "assets": assets,
        })
        self.write_mock_gh(f"""
if [[ "$*" == *"release view"* ]]; then
    cat << 'EOF'
{view_json}
EOF
    exit 0
fi
if [[ "$*" == *"release download"* ]]; then
    echo "ERROR: Should fail on size check before downloading!" >&2
    exit 1
fi
""")
        res = self.run_script()
        self.assertEqual(res.returncode, 1)
        self.assertIn("size mismatch", res.stderr)

    def test_scenario_6_asset_digest_mismatch_rejected(self):
        """Draft where downloaded asset content has wrong SHA256 digest must fail."""
        assets_json = json.dumps([{"name": f, "size": os.path.getsize(os.path.join(self.assets_dir, f))} for f in self.expected_files])
        view_json = json.dumps({
            "isDraft": True,
            "tagName": "v0.1.0",
            "targetCommitish": self.head_sha,
            "assets": json.loads(assets_json),
        })
        self.write_mock_gh(f"""
if [[ "$*" == *"release view"* ]]; then
    cat << 'EOF'
{view_json}
EOF
    exit 0
fi
if [[ "$*" == *"release download"* ]]; then
    DIR=""
    while [[ "$#" -gt 0 ]]; do
        if [[ "$1" == "--dir" ]]; then
            DIR="$2"
            shift 2
        else
            shift
        fi
    done
    cp -r "{self.assets_dir}"/* "$DIR"/
    # Corrupt one asset digest while preserving size
    echo -n "X" > "$DIR/SHA256SUMS"
    exit 0
fi
""")
        res = self.run_script()
        self.assertEqual(res.returncode, 1)
        self.assertIn("SHA256 digest mismatch", res.stderr)


class TestHigh4ReleaseFinalization(unittest.TestCase):
    """HIGH 4: Finalize the GitHub Release automatically with full 22-asset verification"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.assets_dir = os.path.join(self.temp_dir, "assets")
        self.expected_files = create_release_test_assets(self.assets_dir, "0.1.0")
        self.mock_gh = os.path.join(self.temp_dir, "mock_gh.sh")

        self.test_repo = os.path.join(self.temp_dir, "test_repo")
        self.head_sha = setup_test_repo(self.test_repo)

        self.core_crate = os.path.join(self.assets_dir, "knotrel-core-0.1.0.crate")
        self.server_crate = os.path.join(self.assets_dir, "knotrel-server-0.1.0.crate")
        self.core_sha = compute_sha256(self.core_crate)
        self.server_sha = compute_sha256(self.server_crate)

    def tearDown(self):
        shutil.rmtree(self.temp_dir)

    def test_finalize_draft_success(self):
        """When crates and all 22 assets verified, runs gh release edit --draft=false."""
        mock = MockServer({
            "/knotrel-core/0.1.0": (200, {"Content-Type": "application/json"}, json.dumps({"version": {"num": "0.1.0", "checksum": self.core_sha}})),
            **published_routes(self.assets_dir, "0.1.0"),
            "/knotrel-server/0.1.0": (200, {"Content-Type": "application/json"}, json.dumps({"version": {"num": "0.1.0", "checksum": self.server_sha}})),
        })
        try:
            edit_called = os.path.join(self.temp_dir, "edit_called.log")
            view_step = os.path.join(self.temp_dir, "view_count.txt")
            with open(view_step, "w") as f:
                f.write("0")

            assets_json = json.dumps([{"name": f, "size": os.path.getsize(os.path.join(self.assets_dir, f))} for f in self.expected_files])
            draft_json = json.dumps({
                "isDraft": True,
                "tagName": "v0.1.0",
                "targetCommitish": self.head_sha,
                "assets": json.loads(assets_json),
            })
            public_json = json.dumps({
                "isDraft": False,
                "tagName": "v0.1.0",
                "targetCommitish": self.head_sha,
                "assets": json.loads(assets_json),
            })

            with open(self.mock_gh, "w") as f:
                f.write(f"""#!/usr/bin/env bash
if [[ "$*" == *"release edit"* ]]; then
    echo "edited" >> "{edit_called}"
    exit 0
fi
if [[ "$*" == *"release download"* ]]; then
    DIR=""
    while [[ "$#" -gt 0 ]]; do
        if [[ "$1" == "--dir" ]]; then
            DIR="$2"
            shift 2
        else
            shift
        fi
    done
    cp -r "{self.assets_dir}"/* "$DIR"/
    exit 0
fi
if [[ "$*" == *"release view"* ]]; then
    COUNT=$(cat "{view_step}")
    if [[ "$COUNT" == "0" ]]; then
        echo "1" > "{view_step}"
        cat << 'EOF'
{draft_json}
EOF
    else
        cat << 'EOF'
{public_json}
EOF
    fi
    exit 0
fi
""")
            os.chmod(self.mock_gh, 0o755)

            script = os.path.join(REPO_ROOT, "scripts/finalize-release.sh")
            env = os.environ.copy()
            env["GH_BIN"] = self.mock_gh
            env["KNOTREL_REPO_DIR"] = self.test_repo
            env["CRATES_IO_API_BASE"] = mock.url()
            res = subprocess.run([script, "0.1.0", self.head_sha, self.assets_dir], env=env, capture_output=True, text=True)
            self.assertEqual(res.returncode, 0, f"Finalize failed: {res.stdout}\n{res.stderr}")
            self.assertIn("All 22 release asset digests verified byte-for-byte", res.stdout)
            self.assertIn("finalized and published successfully", res.stdout)
            self.assertTrue(os.path.exists(edit_called))
        finally:
            mock.shutdown()

    def test_finalize_incomplete_assets_fails_before_publishing(self):
        """Finalization must refuse to publish a draft with incomplete assets (e.g. only SHA256SUMS)."""
        mock = MockServer({
            "/knotrel-core/0.1.0": (200, {"Content-Type": "application/json"}, json.dumps({"version": {"num": "0.1.0", "checksum": self.core_sha}})),
            **published_routes(self.assets_dir, "0.1.0"),
            "/knotrel-server/0.1.0": (200, {"Content-Type": "application/json"}, json.dumps({"version": {"num": "0.1.0", "checksum": self.server_sha}})),
        })
        try:
            view_json = json.dumps({
                "isDraft": True,
                "tagName": "v0.1.0",
                "targetCommitish": self.head_sha,
                "assets": [{"name": "SHA256SUMS", "size": 100}],
            })
            with open(self.mock_gh, "w") as f:
                f.write(f"""#!/usr/bin/env bash
if [[ "$*" == *"release edit"* ]]; then
    echo "ERROR: Should not edit incomplete release!" >&2
    exit 1
fi
if [[ "$*" == *"release view"* ]]; then
    cat << 'EOF'
{view_json}
EOF
    exit 0
fi
""")
            os.chmod(self.mock_gh, 0o755)

            script = os.path.join(REPO_ROOT, "scripts/finalize-release.sh")
            env = os.environ.copy()
            env["GH_BIN"] = self.mock_gh
            env["KNOTREL_REPO_DIR"] = self.test_repo
            env["CRATES_IO_API_BASE"] = mock.url()
            res = subprocess.run([script, "0.1.0", self.head_sha, self.assets_dir], env=env, capture_output=True, text=True)
            self.assertEqual(res.returncode, 1)
            self.assertIn("Missing assets on existing release", res.stderr)
        finally:
            mock.shutdown()

    def test_finalize_missing_is_draft_rejected(self):
        """Response without boolean isDraft must fail, not treated as public."""
        mock = MockServer({
            "/knotrel-core/0.1.0": (200, {"Content-Type": "application/json"}, json.dumps({"version": {"num": "0.1.0", "checksum": self.core_sha}})),
            **published_routes(self.assets_dir, "0.1.0"),
            "/knotrel-server/0.1.0": (200, {"Content-Type": "application/json"}, json.dumps({"version": {"num": "0.1.0", "checksum": self.server_sha}})),
        })
        try:
            view_json = json.dumps({
                "tagName": "v0.1.0",
                "targetCommitish": self.head_sha,
                "assets": [],
            })
            with open(self.mock_gh, "w") as f:
                f.write(f"""#!/usr/bin/env bash
if [[ "$*" == *"release view"* ]]; then
    cat << 'EOF'
{view_json}
EOF
    exit 0
fi
""")
            os.chmod(self.mock_gh, 0o755)

            script = os.path.join(REPO_ROOT, "scripts/finalize-release.sh")
            env = os.environ.copy()
            env["GH_BIN"] = self.mock_gh
            env["KNOTREL_REPO_DIR"] = self.test_repo
            env["CRATES_IO_API_BASE"] = mock.url()
            res = subprocess.run([script, "0.1.0", self.head_sha, self.assets_dir], env=env, capture_output=True, text=True)
            self.assertEqual(res.returncode, 1)
            self.assertIn("Missing or invalid boolean isDraft", res.stderr)
        finally:
            mock.shutdown()


class TestMedium5PreflightBothCrates(unittest.TestCase):
    """MEDIUM 5: Preflight both crate versions before uploading either"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.assets_dir = os.path.join(self.temp_dir, "assets")
        create_release_test_assets(self.assets_dir, "0.1.0")

        self.test_repo = os.path.join(self.temp_dir, "test_repo")
        self.head_sha = setup_test_repo(self.test_repo)

        self.core_crate = os.path.join(self.assets_dir, "knotrel-core-0.1.0.crate")
        self.server_crate = os.path.join(self.assets_dir, "knotrel-server-0.1.0.crate")
        self.core_sha = compute_sha256(self.core_crate)
        self.server_sha = compute_sha256(self.server_crate)

        self.mock_cargo = os.path.join(self.temp_dir, "mock_cargo.sh")

    def tearDown(self):
        shutil.rmtree(self.temp_dir)

    def test_preflight_core_absent_server_conflict_aborts_before_core_upload(self):
        """Core is absent, Server is already published with conflicting checksum.
        Expected: fail immediately during preflight BEFORE uploading core."""
        mock = MockServer({
            "/knotrel-core/0.1.0": (404, {"Content-Type": "text/plain"}, "Not Found"),
            "/knotrel-server/0.1.0": (200, {"Content-Type": "application/json"}, json.dumps({
                "version": {"num": "0.1.0", "checksum": "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef"}
            })),
        })
        try:
            publish_calls_file = os.path.join(self.temp_dir, "publish_calls.log")
            with open(self.mock_cargo, "w") as f:
                f.write(f"""#!/usr/bin/env bash
if [[ "$1" == "fetch" ]]; then
    exit 0
fi
if [[ "$1" == "package" ]]; then
    mkdir -p target/package
    cp "{self.core_crate}" target/package/knotrel-core-0.1.0.crate
    cp "{self.assets_dir}/knotrel-storage-0.1.0.crate" target/package/
    cp "{self.assets_dir}/knotrel-cluster-0.1.0.crate" target/package/
    cp "{self.assets_dir}/knotrel-runtime-0.1.0.crate" target/package/
    cp "{self.assets_dir}/knotrel-client-0.1.0.crate" target/package/
    cp "{self.server_crate}" target/package/knotrel-server-0.1.0.crate
    exit 0
fi
if [[ "$1" == "publish" ]]; then
    echo "$@" >> "{publish_calls_file}"
    exit 0
fi
exit 0
""")
            os.chmod(self.mock_cargo, 0o755)

            script = os.path.join(REPO_ROOT, "scripts/publish-crates.sh")
            env = os.environ.copy()
            env["CARGO_REGISTRY_TOKEN"] = "token"
            env["CRATES_IO_API_BASE"] = mock.url()
            env["CARGO_BIN"] = self.mock_cargo
            env["KNOTREL_REPO_DIR"] = self.test_repo

            res = subprocess.run([script, "0.1.0", self.head_sha, self.assets_dir], env=env, capture_output=True, text=True)
            self.assertEqual(res.returncode, 1)
            self.assertIn("CONFLICT", res.stdout)
            self.assertIn("knotrel-server", res.stderr)
            self.assertFalse(os.path.exists(publish_calls_file), "cargo publish was called despite preflight conflict!")
        finally:
            mock.shutdown()


class TestMedium6RegistryReadinessAndProbe(unittest.TestCase):
    """MEDIUM 6: Verify actual registry and Cargo index readiness with real Cargo probe"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.temp_dir)

    def test_real_cargo_probe_manifest_validity(self):
        """Verify real Cargo fails on manifest without targets, but succeeds with src/lib.rs."""
        # 1. Without src/lib.rs -> must fail with 'no targets specified'
        d1 = os.path.join(self.temp_dir, "no_target")
        os.makedirs(d1)
        with open(os.path.join(d1, "Cargo.toml"), "w") as f:
            f.write('[package]\nname = "probe"\nversion = "0.0.0"\nedition = "2021"\n')
        res1 = subprocess.run(["cargo", "generate-lockfile"], cwd=d1, capture_output=True, text=True)
        self.assertNotEqual(res1.returncode, 0)
        self.assertIn("no targets specified", res1.stderr)

        # 2. With src/lib.rs -> real Cargo succeeds in creating Cargo.lock
        d2 = os.path.join(self.temp_dir, "with_target")
        os.makedirs(os.path.join(d2, "src"))
        with open(os.path.join(d2, "Cargo.toml"), "w") as f:
            f.write('[package]\nname = "probe"\nversion = "0.0.0"\nedition = "2021"\n')
        with open(os.path.join(d2, "src", "lib.rs"), "w") as f:
            f.write("pub fn probe() {}\n")
        res2 = subprocess.run(["cargo", "generate-lockfile"], cwd=d2, capture_output=True, text=True)
        self.assertEqual(res2.returncode, 0, f"Cargo generate-lockfile failed: {res2.stderr}")
        self.assertTrue(os.path.exists(os.path.join(d2, "Cargo.lock")))

    def test_tomllib_lockfile_resolution_check(self):
        """Verify tomllib parses exact package entry with name, version, source, and checksum."""
        import tomllib
        lock_content = b"""
version = 3
[[package]]
name = "other-pkg"
version = "0.1.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "wrong"

[[package]]
name = "knotrel-core"
version = "0.1.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "expected-sha256"
"""
        data = tomllib.loads(lock_content.decode("utf-8"))
        pkgs = data.get("package", [])
        found = any(
            p.get("name") == "knotrel-core"
            and p.get("version") == "0.1.0"
            and p.get("source", "").startswith("registry+")
            and p.get("checksum") == "expected-sha256"
            for p in pkgs
        )
        self.assertTrue(found)


class TestMedium7VerifySourcePackages(unittest.TestCase):
    """MEDIUM 7: Remove hardcoded version from source verification"""

    @classmethod
    def setUpClass(cls):
        import re

        with open(os.path.join(REPO_ROOT, "Cargo.toml")) as f:
            m = re.search(r'version\s*=\s*"([^"]+)"', f.read())
            cls.current_version = m.group(1) if m else "0.2.0"

    def test_dynamic_metadata_version_runs_successfully(self):
        script = os.path.join(REPO_ROOT, "scripts/verify-source-packages.sh")
        res = subprocess.run([script, self.current_version], capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, f"Failed: {res.stdout}\n{res.stderr}")
        self.assertIn(f"Candidate package version: {self.current_version}", res.stdout)
        self.assertIn("Cleaning stale package directory", res.stdout)
        self.assertIn("Source package verification succeeded!", res.stdout)

    def test_mismatched_requested_version_fails(self):
        script = os.path.join(REPO_ROOT, "scripts/verify-source-packages.sh")
        mismatched_version = "99.99.99"
        res = subprocess.run([script, mismatched_version], capture_output=True, text=True)
        self.assertEqual(res.returncode, 1)
        self.assertIn(
            f"Requested version {mismatched_version} does not match workspace metadata version {self.current_version}",
            res.stderr,
        )

    def test_version_with_leading_v_runs_successfully(self):
        script = os.path.join(REPO_ROOT, "scripts/verify-source-packages.sh")
        res = subprocess.run([script, f"v{self.current_version}"], capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, f"Failed: {res.stdout}\n{res.stderr}")
        self.assertIn(f"Candidate package version: {self.current_version}", res.stdout)
        self.assertIn("Source package verification succeeded!", res.stdout)


class TestTagResolutionUnified(unittest.TestCase):
    """
    Unified Tag Resolution Verification across release scripts:
    - Remote lightweight tag correct, not present locally -> SUCCESS
    - Remote annotated tag correct, not present locally -> SUCCESS
    - Remote tag absent -> FAILS
    - Remote query failure -> FAILS
    - Remote tag pointing to different SHA -> FAILS
    - Similar prefix tag (e.g. v0.1.0-rc1 vs v0.1.0) -> exact match required
    - Local tag mismatch -> FAILS
    """

    def setUp(self):
        self.td = tempfile.mkdtemp()
        self.origin = os.path.join(self.td, "origin.git")
        subprocess.check_call(["git", "init", "--bare", self.origin], stdout=subprocess.DEVNULL)

        self.work = os.path.join(self.td, "work")
        subprocess.check_call(["git", "clone", self.origin, self.work], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        subprocess.check_call(["git", "config", "user.name", "Test"], cwd=self.work)
        subprocess.check_call(["git", "config", "user.email", "test@example.com"], cwd=self.work)

        with open(os.path.join(self.work, "Cargo.toml"), "w") as f:
            f.write('[workspace]\nmembers = ["crates/*"]\n[workspace.package]\nversion = "0.1.0"\n')
        os.makedirs(os.path.join(self.work, "crates", "knotrel-core", "src"), exist_ok=True)
        with open(os.path.join(self.work, "crates", "knotrel-core", "src", "lib.rs"), "w") as f:
            f.write("pub fn core() {}\n")
        with open(os.path.join(self.work, "crates", "knotrel-core", "Cargo.toml"), "w") as f:
            f.write('[package]\nname = "knotrel-core"\nversion = "0.1.0"\nedition = "2021"\n')

        os.makedirs(os.path.join(self.work, "crates", "knotrel-server", "src"), exist_ok=True)
        with open(os.path.join(self.work, "crates", "knotrel-server", "src", "lib.rs"), "w") as f:
            f.write("pub fn server() {}\n")
        with open(os.path.join(self.work, "crates", "knotrel-server", "Cargo.toml"), "w") as f:
            f.write('[package]\nname = "knotrel-server"\nversion = "0.1.0"\nedition = "2021"\n')

        subprocess.check_call(["git", "add", "."], cwd=self.work)
        subprocess.check_call(["git", "commit", "-m", "commit 1"], cwd=self.work, stdout=subprocess.DEVNULL)
        self.c1 = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=self.work, text=True).strip()
        subprocess.check_call(["git", "push", "origin", "HEAD:main"], cwd=self.work, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        with open(os.path.join(self.work, "README.md"), "w") as f:
            f.write("# Knotrel\n")
        subprocess.check_call(["git", "add", "."], cwd=self.work)
        subprocess.check_call(["git", "commit", "-m", "commit 2"], cwd=self.work, stdout=subprocess.DEVNULL)
        self.c2 = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=self.work, text=True).strip()
        subprocess.check_call(["git", "push", "origin", "HEAD:main"], cwd=self.work, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        self.consumer = os.path.join(self.td, "consumer")
        subprocess.check_call(["git", "clone", "--no-tags", self.origin, self.consumer], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        subprocess.check_call(["git", "checkout", self.c1], cwd=self.consumer, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        self.assets_dir = os.path.join(self.td, "assets")
        create_release_test_assets(self.assets_dir, version="0.1.0")

        core_sha = compute_sha256(os.path.join(self.assets_dir, "knotrel-core-0.1.0.crate"))
        server_sha = compute_sha256(os.path.join(self.assets_dir, "knotrel-server-0.1.0.crate"))

        self.mock_registry = MockServer({
            "/knotrel-core/0.1.0": (200, {"Content-Type": "application/json"}, json.dumps({"version": {"num": "0.1.0", "checksum": core_sha}})),
            **published_routes(self.assets_dir, "0.1.0"),
            "/knotrel-server/0.1.0": (200, {"Content-Type": "application/json"}, json.dumps({"version": {"num": "0.1.0", "checksum": server_sha}})),
        })

        mock_cargo = os.path.join(self.td, "mock_cargo.sh")
        with open(mock_cargo, "w") as f:
            f.write(f"""#!/usr/bin/env bash
if [[ "$1" == "metadata" ]]; then
    echo '{{"packages": [{{"name": "knotrel-core", "version": "0.1.0"}}, {{"name": "knotrel-storage", "version": "0.1.0"}}, {{"name": "knotrel-cluster", "version": "0.1.0"}}, {{"name": "knotrel-runtime", "version": "0.1.0"}}, {{"name": "knotrel-client", "version": "0.1.0"}}, {{"name": "knotrel-server", "version": "0.1.0"}}]}}'
    exit 0
fi
if [[ "$1" == "fetch" ]]; then
    exit 0
fi
if [[ "$1" == "package" ]]; then
    mkdir -p target/package
    for crate in knotrel-core knotrel-storage knotrel-cluster knotrel-runtime knotrel-client knotrel-server; do
        cp "{self.assets_dir}/$crate-0.1.0.crate" target/package/
    done
    exit 0
fi
exit 0
""")
        os.chmod(mock_cargo, 0o755)

        self.env = os.environ.copy()
        self.env["CRATES_IO_TOKEN"] = "test_token_123"
        self.env["CARGO_REGISTRY_TOKEN"] = "test_token_123"
        self.env["KNOTREL_REPO_DIR"] = self.consumer
        self.env["CARGO_BIN"] = mock_cargo
        self.env["CARGO_EXEC"] = mock_cargo
        self.env["CRATES_IO_API_BASE"] = self.mock_registry.url()

    def tearDown(self):
        self.mock_registry.shutdown()
        shutil.rmtree(self.td)

    def test_remote_lightweight_tag_not_present_locally_succeeds(self):
        subprocess.check_call(["git", "tag", "v0.1.0", self.c1], cwd=self.work)
        subprocess.check_call(["git", "push", "origin", "refs/tags/v0.1.0"], cwd=self.work, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        tag_check = subprocess.run(["git", "rev-parse", "refs/tags/v0.1.0^{commit}"], cwd=self.consumer, capture_output=True)
        self.assertNotEqual(tag_check.returncode, 0)

        script = os.path.join(REPO_ROOT, "scripts/publish-crates.sh")
        res = subprocess.run([script, "0.1.0", self.c1, self.assets_dir], cwd=self.consumer, env=self.env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, f"Expected clean exit 0, got {res.returncode}:\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}")
        self.assertIn(f"Confirmed: Tag 'v0.1.0' points exactly to candidate commit {self.c1}", res.stdout)
        self.assertIn("No uploads necessary. Release artifacts already published.", res.stdout)

    def test_remote_annotated_tag_not_present_locally_succeeds(self):
        subprocess.check_call(["git", "tag", "-a", "v0.1.0", "-m", "annotated release tag", self.c1], cwd=self.work)
        subprocess.check_call(["git", "push", "origin", "refs/tags/v0.1.0"], cwd=self.work, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        script = os.path.join(REPO_ROOT, "scripts/publish-crates.sh")
        res = subprocess.run([script, "0.1.0", self.c1, self.assets_dir], cwd=self.consumer, env=self.env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, f"Expected clean exit 0, got {res.returncode}:\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}")
        self.assertIn(f"Confirmed: Tag 'v0.1.0' points exactly to candidate commit {self.c1}", res.stdout)
        self.assertIn("No uploads necessary. Release artifacts already published.", res.stdout)

    def test_remote_tag_absent_fails(self):
        script = os.path.join(REPO_ROOT, "scripts/publish-crates.sh")
        res = subprocess.run([script, "0.1.0", self.c1, self.assets_dir], cwd=self.consumer, env=self.env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 1)
        self.assertIn("ERROR: Tag 'v0.1.0' not found on remote origin!", res.stderr)

    def test_remote_query_failure_fails(self):
        subprocess.check_call(["git", "remote", "set-url", "origin", "/nonexistent/path/repo.git"], cwd=self.consumer)
        script = os.path.join(REPO_ROOT, "scripts/publish-crates.sh")
        res = subprocess.run([script, "0.1.0", self.c1, self.assets_dir], cwd=self.consumer, env=self.env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 1)
        self.assertIn("ERROR: Failed to query remote origin for tag 'v0.1.0':", res.stderr)

    def test_remote_tag_wrong_sha_fails(self):
        subprocess.check_call(["git", "tag", "v0.1.0", self.c2], cwd=self.work)
        subprocess.check_call(["git", "push", "origin", "refs/tags/v0.1.0"], cwd=self.work, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        script = os.path.join(REPO_ROOT, "scripts/publish-crates.sh")
        res = subprocess.run([script, "0.1.0", self.c1, self.assets_dir], cwd=self.consumer, env=self.env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 1)
        self.assertIn(f"ERROR: Remote tag 'v0.1.0' on origin resolves to {self.c2}, expected candidate SHA {self.c1}!", res.stderr)

    def test_similar_prefix_tag_does_not_falsely_match(self):
        subprocess.check_call(["git", "tag", "v0.1.0-rc1", self.c1], cwd=self.work)
        subprocess.check_call(["git", "push", "origin", "refs/tags/v0.1.0-rc1"], cwd=self.work, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        script = os.path.join(REPO_ROOT, "scripts/publish-crates.sh")
        res = subprocess.run([script, "0.1.0", self.c1, self.assets_dir], cwd=self.consumer, env=self.env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 1)
        self.assertIn("ERROR: Tag 'v0.1.0' not found on remote origin!", res.stderr)

        subprocess.check_call(["git", "tag", "-d", "v0.1.0-rc1"], cwd=self.work)
        subprocess.check_call(["git", "push", "origin", ":refs/tags/v0.1.0-rc1"], cwd=self.work, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        subprocess.check_call(["git", "tag", "v0.1.0", self.c1], cwd=self.work)
        subprocess.check_call(["git", "tag", "v0.1.0-rc1", self.c2], cwd=self.work)
        subprocess.check_call(["git", "push", "origin", "refs/tags/v0.1.0", "refs/tags/v0.1.0-rc1"], cwd=self.work, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        # Checkout c2 in consumer so HEAD matches candidate sha c2
        subprocess.check_call(["git", "checkout", self.c2], cwd=self.consumer, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        res = subprocess.run([script, "0.1.0", self.c2, self.assets_dir], cwd=self.consumer, env=self.env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 1)
        self.assertIn(f"ERROR: Remote tag 'v0.1.0' on origin resolves to {self.c1}, expected candidate SHA {self.c2}!", res.stderr)

        # Checking with candidate c1 and checkout c1 succeeds completely with returncode 0
        subprocess.check_call(["git", "checkout", self.c1], cwd=self.consumer, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        res = subprocess.run([script, "0.1.0", self.c1, self.assets_dir], cwd=self.consumer, env=self.env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, f"Expected clean exit 0, got {res.returncode}:\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}")
        self.assertIn(f"Confirmed: Tag 'v0.1.0' points exactly to candidate commit {self.c1}", res.stdout)
        self.assertIn("No uploads necessary. Release artifacts already published.", res.stdout)

    def test_local_tag_wrong_sha_fails(self):
        subprocess.check_call(["git", "tag", "v0.1.0", self.c2], cwd=self.consumer)

        script = os.path.join(REPO_ROOT, "scripts/publish-crates.sh")
        res = subprocess.run([script, "0.1.0", self.c1, self.assets_dir], cwd=self.consumer, env=self.env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 1)
        self.assertIn(f"ERROR: Local tag 'v0.1.0' resolves to {self.c2}, expected candidate SHA {self.c1}!", res.stderr)

    def test_publish_crates_accepts_version_with_leading_v(self):
        subprocess.check_call(["git", "tag", "v0.1.0", self.c1], cwd=self.work)
        subprocess.check_call(["git", "push", "origin", "refs/tags/v0.1.0"], cwd=self.work, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        script = os.path.join(REPO_ROOT, "scripts/publish-crates.sh")
        res = subprocess.run([script, "v0.1.0", self.c1, self.assets_dir], cwd=self.consumer, env=self.env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, f"Expected clean exit 0 with v0.1.0, got {res.returncode}:\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}")
        self.assertIn(f"Confirmed: Tag 'v0.1.0' points exactly to candidate commit {self.c1}", res.stdout)
        self.assertIn("No uploads necessary. Release artifacts already published.", res.stdout)


class TestReleaseNotesFinal(unittest.TestCase):
    """scripts/check-release-notes.sh rejects notes that would publish a draft status."""

    SCRIPT = os.path.join(REPO_ROOT, "scripts", "check-release-notes.sh")

    def setUp(self):
        self.root = tempfile.mkdtemp()
        os.makedirs(os.path.join(self.root, "docs", "releases"))

    def tearDown(self):
        shutil.rmtree(self.root)

    def check(self, notes, version="9.9.0"):
        if notes is not None:
            path = os.path.join(self.root, "docs", "releases", f"v{version}-release-notes.md")
            with open(path, "w") as f:
                f.write(notes)
        return subprocess.run([self.SCRIPT, version, self.root], capture_output=True, text=True)

    def test_released_status_passes(self):
        res = self.check("# Notes\n\n**Status: released 2026-11-21** (signed tag).\n\n## Scope\n")
        self.assertEqual(res.returncode, 0, res.stderr)

    def test_leading_v_in_version_is_accepted(self):
        self.check("# Notes\n\n**Status: released 2026-11-21.**\n")
        res = subprocess.run([self.SCRIPT, "v9.9.0", self.root], capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr)

    def test_draft_status_fails(self):
        # The v0.8.0 notes as they were at the tag.
        res = self.check(
            "# Notes\n\n**Status: DRAFT, unreleased. No performance qualification\n"
            "(maintainer decision D2); release gates outstanding.** Nothing below\nis published.\n"
        )
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("does not start with", res.stderr)

    def test_unreleased_later_in_status_paragraph_fails(self):
        res = self.check("# Notes\n\n**Status: released, but parts\nremain unreleased.**\n")
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("draft or unreleased", res.stderr)

    def test_unreleased_outside_status_paragraph_is_allowed(self):
        res = self.check("# Notes\n\n**Status: released 2026-11-21.**\n\nThe v1.0 API stays unreleased.\n")
        self.assertEqual(res.returncode, 0, res.stderr)

    def test_missing_status_line_fails(self):
        res = self.check("# Notes\n\nNo status here.\n")
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("no '**Status:' line", res.stderr)

    def test_missing_notes_file_fails(self):
        res = self.check(None)
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("not found", res.stderr)


class TestPrereleaseVersions(unittest.TestCase):
    """Release candidates (X.Y.Z-rc.N): accepted, published as GitHub prereleases;
    malformed versions keep being rejected before any network or git access."""

    RC = "1.0.0-rc.1"
    MALFORMED = ["1.0.0-alpha", "1.0.0-rc.01", "1.0.0-rc.0", "1.0.0-rc", "1.0.0-rc.1.2", "1.0", "1.0.0+build"]

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.assets_dir = os.path.join(self.temp_dir, "assets")
        self.expected_files = create_release_test_assets(self.assets_dir, self.RC)
        self.mock_gh = os.path.join(self.temp_dir, "mock_gh.sh")
        self.gh_log = os.path.join(self.temp_dir, "gh_args.log")
        self.test_repo = os.path.join(self.temp_dir, "test_repo")
        self.head_sha = setup_test_repo(self.test_repo)
        subprocess.check_call(["git", "tag", f"v{self.RC}", self.head_sha], cwd=self.test_repo)

    def tearDown(self):
        shutil.rmtree(self.temp_dir)

    def write_mock_gh(self, view_json=None):
        """A gh that logs its arguments; `release view` returns view_json or 'not found'."""
        view = (f"cat << 'EOF'\n{view_json}\nEOF\n    exit 0" if view_json is not None
                else 'echo "release not found" >&2\n    exit 1')
        with open(self.mock_gh, "w") as f:
            f.write(f"""#!/usr/bin/env bash
echo "$@" >> "{self.gh_log}"
if [[ "$*" == *"release view"* ]]; then
    {view}
fi
if [[ "$*" == *"release download"* ]]; then
    DIR=""
    while [[ "$#" -gt 0 ]]; do
        if [[ "$1" == "--dir" ]]; then DIR="$2"; shift 2; else shift; fi
    done
    cp -r "{self.assets_dir}"/* "$DIR"/
    exit 0
fi
exit 0
""")
        os.chmod(self.mock_gh, 0o755)

    def view(self, **fields):
        assets = [{"name": f, "size": os.path.getsize(os.path.join(self.assets_dir, f))} for f in self.expected_files]
        data = {"isDraft": True, "tagName": f"v{self.RC}", "targetCommitish": self.head_sha, "assets": assets}
        data.update(fields)
        return json.dumps(data)

    def run_script(self, name, version, crates_api=None):
        env = os.environ.copy()
        env["GH_BIN"] = self.mock_gh
        env["KNOTREL_REPO_DIR"] = self.test_repo
        if crates_api:
            env["CRATES_IO_API_BASE"] = crates_api
        script = os.path.join(REPO_ROOT, "scripts", name)
        return subprocess.run([script, version, self.head_sha, self.assets_dir], env=env, capture_output=True, text=True)

    def gh_args(self):
        if not os.path.exists(self.gh_log):
            return ""
        with open(self.gh_log) as f:
            return f.read()

    def test_rc_draft_is_created_as_prerelease(self):
        self.write_mock_gh()
        res = self.run_script("create-or-verify-draft-release.sh", f"v{self.RC}")
        self.assertEqual(res.returncode, 0, f"{res.stdout}\n{res.stderr}")
        self.assertIn(f"Draft GitHub Release v{self.RC} created successfully", res.stdout)
        create = [line for line in self.gh_args().splitlines() if line.startswith("release create")]
        self.assertEqual(len(create), 1, self.gh_args())
        self.assertIn(f"release create v{self.RC} ", create[0])
        self.assertIn("--prerelease", create[0])
        self.assertIn("--draft", create[0])
        self.assertIn(f"knotrel-server-v{self.RC}-x86_64-unknown-linux-gnu.tar.gz", create[0])
        # The title names the published version, not the tag: "Knotrel 1.0.0-rc.1", never "v…" or "Preview".
        self.assertIn(f"--title Knotrel {self.RC} --draft", create[0])
        self.assertNotIn("Preview", create[0])

    def test_existing_rc_draft_must_be_a_prerelease(self):
        self.write_mock_gh(self.view(isPrerelease=True))
        res = self.run_script("create-or-verify-draft-release.sh", self.RC)
        self.assertEqual(res.returncode, 0, f"{res.stdout}\n{res.stderr}")
        self.assertIn("Safely reusing existing draft release", res.stdout)
        for flag in (False, None):
            fields = {} if flag is None else {"isPrerelease": flag}
            self.write_mock_gh(self.view(**fields))
            res = self.run_script("create-or-verify-draft-release.sh", self.RC)
            self.assertNotEqual(res.returncode, 0, flag)
            self.assertIn("Prerelease flag mismatch", res.stderr)

    def test_stable_release_must_not_be_a_prerelease(self):
        create_release_test_assets(self.assets_dir, "0.1.0")
        assets = [{"name": f, "size": os.path.getsize(os.path.join(self.assets_dir, f))}
                  for f in create_release_test_assets(self.assets_dir, "0.1.0")]
        self.write_mock_gh(json.dumps({"isDraft": True, "isPrerelease": True, "tagName": "v0.1.0",
                                       "targetCommitish": self.head_sha, "assets": assets}))
        res = self.run_script("create-or-verify-draft-release.sh", "0.1.0")
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("Prerelease flag mismatch: expected False, got True", res.stderr)

    def test_finalize_rc_requires_prerelease_and_publishes_it(self):
        core_sha = compute_sha256(os.path.join(self.assets_dir, f"knotrel-core-{self.RC}.crate"))
        server_sha = compute_sha256(os.path.join(self.assets_dir, f"knotrel-server-{self.RC}.crate"))
        mock = MockServer({
            f"/knotrel-core/{self.RC}": (200, {"Content-Type": "application/json"},
                                         json.dumps({"version": {"num": self.RC, "checksum": core_sha}})),
            f"/knotrel-server/{self.RC}": (200, {"Content-Type": "application/json"},
                                           json.dumps({"version": {"num": self.RC, "checksum": server_sha}})),
            **published_routes(self.assets_dir, self.RC),
        })
        try:
            self.write_mock_gh(self.view(isPrerelease=False))
            res = self.run_script("finalize-release.sh", self.RC, mock.url())
            self.assertNotEqual(res.returncode, 0)
            self.assertIn("Prerelease flag mismatch", res.stderr)
            self.assertNotIn("release edit", self.gh_args())

            # A prerelease draft passes every check and reaches the edit (the
            # mock keeps answering isDraft: true, so the post-check fails).
            self.write_mock_gh(self.view(isPrerelease=True))
            res = self.run_script("finalize-release.sh", self.RC, mock.url())
            self.assertIn("All 22 release asset digests verified byte-for-byte", res.stdout)
            self.assertIn(f"release edit v{self.RC} --draft=false", self.gh_args())
        finally:
            mock.shutdown()

    def test_malformed_versions_rejected(self):
        self.write_mock_gh()
        for version in self.MALFORMED:
            for name in ("create-or-verify-draft-release.sh", "finalize-release.sh"):
                res = self.run_script(name, version)
                self.assertEqual(res.returncode, 1, (name, version, res.stderr))
                self.assertIn("Invalid version format", res.stderr, (name, version))
            for name in ("publish-crates.sh", "verify-dry-run-publish.sh", "check-release-notes.sh"):
                res = subprocess.run([os.path.join(REPO_ROOT, "scripts", name), version, self.head_sha],
                                     cwd=self.test_repo, capture_output=True, text=True)
                self.assertNotEqual(res.returncode, 0, (name, version))
                self.assertIn("nvalid version", res.stderr, (name, version))
        self.assertEqual(self.gh_args(), "", "no gh call for a malformed version")

    def test_rc_passes_version_validation_of_publish_scripts(self):
        """publish-crates.sh gets past the version check (and stops at the SHA check)."""
        res = subprocess.run([os.path.join(REPO_ROOT, "scripts/publish-crates.sh"), self.RC, "not-a-sha"],
                             cwd=self.test_repo, capture_output=True, text=True)
        self.assertNotIn("Invalid version format", res.stderr)
        self.assertIn("Invalid commit SHA format", res.stderr)

    def test_release_notes_check_for_rc(self):
        """check-release-notes.sh reads docs/releases/vX.Y.Z-rc.N-release-notes.md."""
        script = os.path.join(REPO_ROOT, "scripts/check-release-notes.sh")
        notes = os.path.join(self.test_repo, "docs", "releases", f"v{self.RC}-release-notes.md")
        os.makedirs(os.path.dirname(notes))
        res = subprocess.run([script, f"v{self.RC}", self.test_repo], capture_output=True, text=True)
        self.assertEqual(res.returncode, 1)
        self.assertIn("not found", res.stderr)
        for status, ok in (("**Status: DRAFT, not released.**", False),
                           ("**Status: released 2026-11-30.** Release candidate.", True)):
            with open(notes, "w") as f:
                f.write(f"# Knotrel v{self.RC}\n\n{status}\n")
            res = subprocess.run([script, self.RC, self.test_repo], capture_output=True, text=True)
            self.assertEqual(res.returncode == 0, ok, res.stderr)


class TestCratePublication(unittest.TestCase):
    """#233: knotrel-core, knotrel-storage, knotrel-cluster, knotrel-runtime, knotrel-client and knotrel-server
    are published in dependency order, each after its predecessors are ready; dry runs follow
    dependencies."""

    CRATES = ["knotrel-core", "knotrel-storage", "knotrel-cluster", "knotrel-runtime", "knotrel-client", "knotrel-server"]

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.mock_cargo = os.path.join(self.temp_dir, "mock_cargo.sh")

    def tearDown(self):
        shutil.rmtree(self.temp_dir)

    def dry_run(self, published):
        """Runs verify-dry-run-publish.sh with `published` crates on the registry; returns
        the result and the crates whose dry run cargo was asked to execute, in order."""
        calls = os.path.join(self.temp_dir, "dry_run_calls.log")
        with open(self.mock_cargo, "w") as f:
            f.write(f"""#!/usr/bin/env bash
if [[ "$1" == "publish" ]]; then
    while [[ "$#" -gt 0 ]]; do
        if [[ "$1" == "-p" ]]; then echo "$2" >> "{calls}"; fi
        shift
    done
fi
exit 0
""")
        os.chmod(self.mock_cargo, 0o755)
        routes = {f"/{c}/0.1.0": (200, {"Content-Type": "application/json"}, '{"version": {"num": "0.1.0"}}')
                  for c in published}
        mock = MockServer(routes)
        try:
            env = os.environ.copy()
            env["CRATES_IO_API_BASE"] = mock.url()
            env["CARGO_BIN"] = self.mock_cargo
            res = subprocess.run([os.path.join(REPO_ROOT, "scripts/verify-dry-run-publish.sh"), "0.1.0"],
                                 env=env, capture_output=True, text=True)
        finally:
            mock.shutdown()
        ran = open(calls).read().split() if os.path.exists(calls) else []
        return res, ran

    def test_bootstrap_runs_core_and_storage_and_defers_the_others(self):
        res, ran = self.dry_run(published=[])
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertEqual(ran, ["knotrel-core", "knotrel-storage", "knotrel-client"])
        self.assertIn("Registry dry-run deferred for: knotrel-cluster knotrel-runtime knotrel-server.",
                      res.stdout)

    def test_cluster_and_runtime_are_mandatory_once_core_and_storage_exist(self):
        res, ran = self.dry_run(published=["knotrel-core", "knotrel-storage"])
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertEqual(ran, ["knotrel-core", "knotrel-storage", "knotrel-cluster", "knotrel-runtime",
                               "knotrel-client"])
        self.assertIn("DEFERRED: knotrel-cluster knotrel-runtime knotrel-client v0.1.0 not yet published", res.stdout)

    def test_cluster_and_runtime_are_deferred_while_storage_is_missing(self):
        res, ran = self.dry_run(published=["knotrel-core"])
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertEqual(ran, ["knotrel-core", "knotrel-storage", "knotrel-client"])
        self.assertIn("DEFERRED: knotrel-storage v0.1.0", res.stdout)
        self.assertIn("Registry dry-run deferred for: knotrel-cluster knotrel-runtime knotrel-server.",
                      res.stdout)

    def test_server_is_deferred_while_cluster_is_missing(self):
        res, ran = self.dry_run(published=["knotrel-core", "knotrel-storage", "knotrel-runtime",
                                           "knotrel-client"])
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertEqual(ran, ["knotrel-core", "knotrel-storage", "knotrel-cluster", "knotrel-runtime",
                               "knotrel-client"])
        self.assertIn("DEFERRED: knotrel-cluster v0.1.0 not yet published", res.stdout)

    def test_server_is_deferred_while_the_client_is_missing(self):
        res, ran = self.dry_run(published=["knotrel-core", "knotrel-storage", "knotrel-cluster",
                                           "knotrel-runtime"])
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertEqual(ran, self.CRATES[:-1])
        self.assertIn("DEFERRED: knotrel-client v0.1.0 not yet published", res.stdout)

    def test_all_dependencies_published_makes_every_dry_run_mandatory(self):
        res, ran = self.dry_run(published=["knotrel-core", "knotrel-storage", "knotrel-cluster",
                                           "knotrel-runtime", "knotrel-client"])
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertEqual(ran, self.CRATES)
        self.assertIn("All 6 crates passed the registry dry-run.", res.stdout)

    def test_dependency_table_matches_workspace_metadata(self):
        """The dry run's dependency table and the publication order follow the manifests."""
        raw = subprocess.check_output(["cargo", "metadata", "--format-version", "1", "--no-deps"],
                                      cwd=REPO_ROOT, text=True)
        actual = {}
        publishable = []
        for pkg in json.loads(raw)["packages"]:
            if pkg.get("publish") == []:
                continue
            publishable.append(pkg["name"])
            actual[pkg["name"]] = sorted({d["name"] for d in pkg["dependencies"]
                                          if d["name"].startswith("knotrel-") and d["name"] != pkg["name"]})
        self.assertEqual(sorted(publishable), sorted(self.CRATES))
        script = open(os.path.join(REPO_ROOT, "scripts/verify-dry-run-publish.sh")).read()
        for crate in self.CRATES:
            match = re.search(rf"^\s*{crate}\) echo \"([^\"]*)\" ;;$", script, re.M)
            self.assertIsNotNone(match, crate)
            self.assertEqual(sorted(match.group(1).split()), actual[crate], crate)
        # Every crate is published after all of its knotrel dependencies.
        for i, crate in enumerate(self.CRATES):
            for dep in actual[crate]:
                self.assertLess(self.CRATES.index(dep), i, f"{crate} needs {dep} first")
        for path in ("scripts/publish-crates.sh", "scripts/verify-dry-run-publish.sh", "scripts/finalize-release.sh"):
            text = open(os.path.join(REPO_ROOT, path)).read()
            self.assertIn("CRATES=(" + " ".join(self.CRATES) + ")", text, path)

    def test_publication_waits_for_each_crate_before_the_next(self):
        """All six crates absent: each is uploaded only after its predecessor is ready."""
        assets_dir = os.path.join(self.temp_dir, "assets")
        create_release_test_assets(assets_dir, "0.1.0")
        repo = os.path.join(self.temp_dir, "repo")
        head_sha = setup_test_repo(repo)
        published_dir = os.path.join(self.temp_dir, "published")
        os.makedirs(published_dir)
        events = os.path.join(self.temp_dir, "events.log")
        shas = {c: compute_sha256(os.path.join(assets_dir, f"{c}-0.1.0.crate")) for c in self.CRATES}

        class Registry(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                crate = next((c for c in shas if f"/{c}" in self.path), None)
                if crate is None or not os.path.exists(os.path.join(published_dir, crate)):
                    self.send_response(404)
                    self.end_headers()
                    return
                with open(events, "a") as f:
                    f.write(f"ready-check {crate}\n")
                if self.path.startswith("/api/"):
                    body = json.dumps({"version": {"num": "0.1.0", "checksum": shas[crate]}})
                else:
                    body = json.dumps({"vers": "0.1.0", "cksum": shas[crate]})
                self.send_response(200)
                self.end_headers()
                self.wfile.write(body.encode())

            def log_message(self, *args):
                pass

        httpd = socketserver.TCPServer(("127.0.0.1", 0), Registry)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{httpd.server_address[1]}"
        sha_table = " ".join(f"{c}={s}" for c, s in shas.items())
        with open(self.mock_cargo, "w") as f:
            f.write(f"""#!/usr/bin/env bash
case "$1" in
  metadata)
    echo '{{"packages": [{{"name": "knotrel-core", "version": "0.1.0"}}, {{"name": "knotrel-storage", "version": "0.1.0"}}, {{"name": "knotrel-cluster", "version": "0.1.0"}}, {{"name": "knotrel-runtime", "version": "0.1.0"}}, {{"name": "knotrel-client", "version": "0.1.0"}}, {{"name": "knotrel-server", "version": "0.1.0"}}]}}'
    ;;
  package)
    mkdir -p target/package
    cp "{assets_dir}"/*.crate target/package/
    ;;
  publish)
    crate="$3"
    for dep in knotrel-core knotrel-storage knotrel-cluster knotrel-runtime knotrel-client knotrel-server; do
      [[ "$dep" == "$crate" ]] && break
      [[ -e "{published_dir}/$dep" ]] || {{ echo "published $crate before $dep" >&2; exit 42; }}
    done
    echo "publish $crate" >> "{events}"
    touch "{published_dir}/$crate"
    ;;
  generate-lockfile)
    dep="$(sed -n 's/^\\(knotrel-[a-z]*\\) = .*/\\1/p' Cargo.toml)"
    for entry in {sha_table}; do
      if [[ "${{entry%%=*}}" == "$dep" ]]; then
        printf '[[package]]\\nname = "%s"\\nversion = "0.1.0"\\nsource = "registry+mock"\\nchecksum = "%s"\\n' "$dep" "${{entry#*=}}" > Cargo.lock
      fi
    done
    ;;
esac
exit 0
""")
        os.chmod(self.mock_cargo, 0o755)
        env = os.environ.copy()
        env.update({
            "CARGO_REGISTRY_TOKEN": "token",
            "KNOTREL_REPO_DIR": repo,
            "CARGO_BIN": self.mock_cargo,
            "CRATES_IO_API_BASE": base + "/api",
            "CRATES_IO_INDEX_BASE": base + "/index",
            "PUBLISH_POLL_INTERVAL_SECONDS": "1",
            "PUBLISH_MAX_WAIT_SECONDS": "30",
        })
        try:
            res = subprocess.run([os.path.join(REPO_ROOT, "scripts/publish-crates.sh"), "0.1.0", head_sha, assets_dir],
                                 env=env, capture_output=True, text=True, timeout=120)
        finally:
            httpd.shutdown()
            httpd.server_close()
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        uploads = [line.split()[1] for line in open(events) if line.startswith("publish ")]
        self.assertEqual(uploads, self.CRATES)
        # Each upload is preceded by a readiness check of the previous crate.
        log = [line.strip() for line in open(events)]
        for prev, crate in zip(self.CRATES, self.CRATES[1:]):
            self.assertLess(log.index(f"ready-check {prev}"), log.index(f"publish {crate}"))
        self.assertIn("All 6 crates successfully published and verified on crates.io.", res.stdout)


if __name__ == "__main__":
    unittest.main()
