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
# The facts the validity rule reads: the lane's cores, and the throttle counters of those cores
# and of the package at the start and the end (they must not grow during the run).
facts() {
    local span c f
    echo "lane ${HUMEM_HOST_LANE:-none} cpus ${HUMEM_HOST_CPUS:-none}"
    echo "no_turbo $(cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null || echo unknown)" \
        "governor $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)"
    for span in $(grep Cpus_allowed_list /proc/self/status | cut -f2 | tr ',' ' '); do
        for c in $(seq "${span%-*}" "${span#*-}"); do
            f=/sys/devices/system/cpu/cpu$c/thermal_throttle
            [ -d "$f" ] && echo "throttle cpu$c core $(cat "$f/core_throttle_count") package $(cat "$f/package_throttle_count")" \
                "core_ms $(cat "$f/core_throttle_total_time_ms" 2>/dev/null || echo na)" \
                "package_ms $(cat "$f/package_throttle_total_time_ms" 2>/dev/null || echo na)"
        done
    done
}
{
    echo "commit $commit"
    uname -a
    grep -m1 'model name' /proc/cpuinfo
    grep Cpus_allowed_list /proc/self/status
    facts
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
{
    facts
    echo "end $(date -u +%FT%TZ)"
} >> "$out/host.txt"
