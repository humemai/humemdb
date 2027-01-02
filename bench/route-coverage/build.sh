#!/usr/bin/env bash
# Build the two runners as examples of `humemdb`, which they are only for the build, and print the paths to export.
# With --planner-flags, build the runner with the planner's flags printed (snb.py reads them; see the README).
set -euo pipefail
cd "$(dirname "$0")/../.."
target=${CARGO_TARGET_DIR:-$PWD/target}
[[ $target == /* ]] || target=$PWD/$target
examples=(crates/humemdb/examples/route_coverage_probe.rs crates/humemdb/examples/cov_runner.rs)
for f in "${examples[@]}"; do
    [[ ! -e $f ]] || { echo "$f exists: move it away first" >&2; exit 1; }
done
cleanup() {
    rm -f crates/humemdb/examples/route_coverage_probe.rs crates/humemdb/examples/cov_runner.rs
    if [[ -n ${patched:-} ]]; then git apply -R bench/route-coverage/planner-flags.patch; fi
}
trap cleanup EXIT
if [[ ${1:-} == --planner-flags ]]; then
    git apply bench/route-coverage/planner-flags.patch
    patched=1
fi
cp docs/research/experiments/route-coverage/probe.rs crates/humemdb/examples/route_coverage_probe.rs
cp bench/route-coverage/runner.rs crates/humemdb/examples/cov_runner.rs
cargo build -q -p humemdb --features analytics --example route_coverage_probe --example cov_runner
printf 'export PROBE=%q RUNNER=%q\n' "$target/debug/examples/route_coverage_probe" "$target/debug/examples/cov_runner"
