#!/usr/bin/env bash

set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

cargo llvm-cov clean --workspace

# --remap-path-prefix is a build flag (relative paths in lcov.info), so the
# test runs carry it, not the report.
remap=()
if [[ "${1:-}" != "--html" && "${1:-}" != "--summary" ]]; then
    remap=(--remap-path-prefix)
fi
cargo llvm-cov --workspace --locked --all-features --no-report ${remap[@]+"${remap[@]}"}
# The in-memory control plane's tests again on layout 2 (ADR 0037,
# ADR 0045, ADR 0047), which `KNOTREL_TEST_CONTROL_PLANE_LAYOUT=2` selects:
# the per-node adapter runs only there.
KNOTREL_TEST_CONTROL_PLANE_LAYOUT=2 cargo llvm-cov --locked --all-features --no-report \
    ${remap[@]+"${remap[@]}"} -p knotrel-cluster --lib -- memory::tests::
# Tests that spawn processes run in a process of their own: a spawned child
# holds copies of this process's file descriptors, and with them the
# advisory locks of the data directories other tests use, until it execs.
# Each is ignored by default and named here. Without etcd it returns early.
cargo llvm-cov --locked --all-features --no-report ${remap[@]+"${remap[@]}"} -p knotrel-server --lib -- \
    --ignored --exact cluster::etcd_auth_tests::on_etcd_an_unexpected_disable_turns_ready_to_503_within_the_bound

if [[ "${1:-}" == "--html" ]]; then
    cargo llvm-cov report --html
    echo "Coverage HTML report generated at target/llvm-cov/html/index.html"
elif [[ "${1:-}" == "--summary" ]]; then
    cargo llvm-cov report
else
    cargo llvm-cov report --lcov --output-path lcov.info
    echo "Generated lcov.info successfully."
fi
