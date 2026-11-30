#!/usr/bin/env bash
# The timed study of the overhead harness (#96), for one Tower compare lane. The lane pins the
# cores; this script only runs the parts. Rules and pre-registered decisions:
# docs/research/cypher-overhead.md, "Timed study".
#
# Usage: bench/overhead/study.sh <out-dir> [repetitions, default 10]
# Then:  uv run --no-project python docs/research/experiments/overhead/report.py --study <out-dir>/rep-*
#        uv run --no-project python docs/research/experiments/overhead/report.py --study <out-dir>/aa-*
set -euo pipefail

out=${1:?usage: study.sh <out-dir> [repetitions]}
reps=${2:-10}
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
commit=$(git rev-parse HEAD)
cargo build --release --locked -p humemdb-overhead
bin="${CARGO_TARGET_DIR:-$root/target}/release/humemdb-overhead"
parts=(conformance tpch-small tpch-large ldbc-small ldbc-large labels-small labels-large)
mkdir -p "$out"
{
    echo "commit $commit"
    uname -a
    grep -m1 'model name' /proc/cpuinfo
    grep Cpus_allowed_list /proc/self/status
    echo "start $(date -u +%FT%TZ)"
} > "$out/host.txt"

for r in $(seq 1 "$reps"); do
    mkdir -p "$out/rep-$r" "$out/aa-$r"
    # each repetition is a fresh process per part, in a rotated order
    for i in "${!parts[@]}"; do
        p=${parts[$(((i + r) % ${#parts[@]}))]}
        "$bin" --part "$p" --out "$out/rep-$r/$p.jsonl" --budget-ms 1000 --commit "$commit" --dir "$out"
    done
    # A/A: the hand-written SQL on both sides; its ratios must sit at 1
    for p in tpch-large ldbc-large; do
        "$bin" --part "$p" --out "$out/aa-$r/$p.jsonl" --budget-ms 1000 --commit "$commit" --dir "$out" --aa 1
    done
done
echo "end $(date -u +%FT%TZ)" >> "$out/host.txt"
