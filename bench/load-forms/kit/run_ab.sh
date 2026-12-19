#!/usr/bin/env bash
# Kit humemdb-load-forms (humemai/humemdb#751, "To measure before building it"). The Worker starts it in the kit folder as
# `OUT=<label> bash ./run_ab.sh`; the output goes to results/<label>/.
#   build    untimed: cargo build --release --locked of src/bench/load-forms (SQLite only, no `analytics`), versions
#   smoke    untimed: the plan at scale smoke (a few hundred rows) with 2 repetitions; every cell must have scored runs on every arm
#            and the same work on every arm. A setup check, never a result.
#   r1 r2 r3 timed: the full plan with LF_REPS=5 repetitions per arm; one process per run; needs the cpus of config.env
#            and HUMEMOPS_RUN_SAMPLES: an attempt throttled for more than HUMEMOPS_THROTTLE_MAX_PCT percent of its wall time (1) is
#            INVALID (exit 3, results kept, never summarised)
#   summary  untimed: summarize.py over r1..r3 -> results/summary/summary.md
# Exit: 0 done, 2 usage / pin / setup wrong, 3 throttled (invalid), 4 run failed, 5 not confined to the cpus.
# KIT_DRYRUN=1 is for build and smoke on another host (it is refused for r1..r3); a dry run is never a result.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
OUT="${OUT:-}"
DRY="${KIT_DRYRUN:-0}"
case "$OUT" in build | smoke | r1 | r2 | r3 | summary) ;; *) echo "OUT must be build, smoke, r1, r2, r3 or summary (got '$OUT')" >&2; exit 2 ;; esac
case "$OUT" in r1 | r2 | r3) [ "$DRY" != 1 ] || { echo "KIT_DRYRUN is for build and smoke only: a timed label never runs dry" >&2; exit 2; } ;; esac
[ -s COMMIT ] || { echo "no COMMIT file: this folder was not made by make-kit.sh" >&2; exit 2; }
sha256sum --quiet -c SHA256SUMS || { echo "the files differ from SHA256SUMS: rebuild the folder, never edit it" >&2; exit 2; }
. ./config.env
O="$HERE/results/$OUT"
if [ -d "$O" ] && [ -n "$(ls -A "$O")" ]; then echo "refused: $O already holds a run; use a fresh kit folder" >&2; exit 2; fi
mkdir -p "$O" "$LF_ROOT"
BIN="$LF_ROOT/target/release/load-forms"
SUMMARIZE="$HERE/src/bench/load-forms/summarize.py"
summarize() { uv run --no-project python -I -B "$SUMMARIZE" "$@"; }
expand() { local part a b; for part in ${1//,/ }; do a=${part%-*}; b=${part#*-}; seq "$a" "$b"; done | tr '\n' ' '; }
throttle_ms() { # the throttled time of each counter of the cpus the run is pinned to (core and package apart), in ms since boot, space separated (sysfs); else the Worker's throttle_ms; else nothing
    local c v x all=""
    for c in $(expand "$LF_CPUS"); do
        for v in core package; do
            x="$(cat "/sys/devices/system/cpu/cpu$c/thermal_throttle/${v}_throttle_total_time_ms" 2>/dev/null || true)"
            case "$x" in '' | *[!0-9]*) all=""; break 2 ;; esac
            all="$all $x"
        done
    done
    all="${all# }"
    [ -n "$all" ] || all=$(tail -n 1 "${HUMEMOPS_RUN_SAMPLES:-/nonexistent}" 2>/dev/null | grep -o '"throttle_ms": *[0-9]*' | grep -o '[0-9]*$' || true)
    printf '%s' "$all"
}
# the largest growth of any one counter between two snapshots of throttle_ms; nothing when they differ in length
throttle_delta() { awk -v a="$1" -v b="$2" 'BEGIN { n = split(a, x, " "); m = split(b, y, " "); if (n == 0 || n != m) exit 1; d = 0; for (i = 1; i <= n; i++) { g = y[i] - x[i]; if (g < 0) { d = -1; break } if (g > d) d = g } print d }'; }
env_header() {
    printf 'started %s\nhost %s\nkernel %s\nlabel %s\ndry %s\ncommit %s\n' "$(date -Is)" "$(hostname)" "$(uname -srm)" "$OUT" "$DRY" "$(cat COMMIT)"
    printf 'Cpus_allowed_list %s\nnproc %s\nHUMEM_HOST_CPUS=%s HUMEM_HOST_CPU=%s HUMEM_HOST_MEMORY_GB=%s\n' \
        "$(sed -n 's/^Cpus_allowed_list:[[:space:]]*//p' /proc/self/status)" "$(nproc)" "${HUMEM_HOST_CPUS:-}" "${HUMEM_HOST_CPU:-}" "${HUMEM_HOST_MEMORY_GB:-}"
    printf 'governor %s\nno_turbo %s\n' "$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)" "$(cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null || echo unknown)"
    grep -m1 'model name' /proc/cpuinfo
    printf 'MemAvailable_kib %s\nwork filesystem %s\n' "$(awk '/MemAvailable/ {print $2}' /proc/meminfo)" "$(df -h --output=source,avail "$LF_ROOT" | tail -1)"
    printf 'kit sums:\n'
    cat "$HERE/SHA256SUMS"
}
need_bin() { [ -x "$BIN" ] || { echo "run OUT=build first (no $BIN)" >&2; exit 2; }; }
free_check() {
    local free
    free=$(df -BG --output=avail "$LF_ROOT" | tail -1 | tr -dc 0-9)
    [ "$free" -ge "$LF_MIN_FREE_GIB" ] || { echo "only $free GiB free in $LF_ROOT, $LF_MIN_FREE_GIB needed" >&2; exit 2; }
}
case "$OUT" in
build)
    env_header > "$O/env.txt"
    (cd src && cargo --version && rustc --version) > "$O/versions.txt"
    (cd src && cargo build -j 2 --release --locked --manifest-path bench/load-forms/Cargo.toml --target-dir "$LF_ROOT/target") > "$O/cargo.log" 2>&1 \
        || { tail -n 20 "$O/cargo.log" >&2; exit 4; }
    printf 'finished %s\n' "$(date -Is)" >> "$O/env.txt"
    ;;
smoke)
    need_bin; free_check
    env_header > "$O/env.txt"
    W="$LF_ROOT/work/smoke"; rm -rf -- "$W"; mkdir -p "$W"
    nice -n 10 "$BIN" run "$W" "$O/smoke.jsonl" smoke 2 > "$O/run.log" 2>&1 || { tail -n 20 "$O/run.log" >&2; exit 4; }
    rm -rf -- "$W"
    summarize --check "$O/smoke.jsonl" || { echo "smoke: not every cell has scored runs of the same work on every arm" >&2; exit 4; }
    summarize "$O/smoke.jsonl" > "$O/summary.md"
    echo "SMOKE ok: scored runs on every arm of every cell, the same work on every arm (the numbers are not a result)" | tee "$O/smoke.txt"
    printf 'finished %s\n' "$(date -Is)" >> "$O/env.txt"
    ;;
r1 | r2 | r3)
    need_bin; free_check
    allowed="$(sed -n 's/^Cpus_allowed_list:[[:space:]]*//p' /proc/self/status)"
    if [ "$DRY" != 1 ]; then
        samples="${HUMEMOPS_RUN_SAMPLES:-}"
        if [ -z "$samples" ] || [ ! -e "$samples" ]; then
            echo "refused: a timed run needs HUMEMOPS_RUN_SAMPLES (got '$samples')" | tee "$O/REFUSED.txt" >&2; exit 2
        fi
        if [ "$(expand "$allowed")" != "$(expand "$LF_CPUS")" ]; then
            printf 'refused: Cpus_allowed_list=%s, this kit needs %s\n' "$allowed" "$LF_CPUS" | tee "$O/REFUSED.txt" >&2; exit 5
        fi
    fi
    env_header > "$O/env.txt"
    ms0="$(throttle_ms)"; t0="$(date +%s%3N)"
    W="$LF_ROOT/work/$OUT"; rm -rf -- "$W"; mkdir -p "$W"
    trap 'rm -rf -- "$W"' EXIT
    rc=0
    "$BIN" run "$W" "$O/$OUT.jsonl" full "$LF_REPS" > "$O/run.log" 2>&1 || rc=4
    ms1="$(throttle_ms)"; t1="$(date +%s%3N)"
    bar="${HUMEMOPS_THROTTLE_MAX_PCT:-1}"
    printf 'throttled ms start=%s end=%s wall_ms=%s bar_pct=%s\n' "${ms0:-unavailable}" "${ms1:-unavailable}" "$((t1 - t0))" "$bar" >> "$O/env.txt"
    printf 'finished %s\n' "$(date -Is)" >> "$O/env.txt"
    [ "$rc" = 0 ] || { tail -n 20 "$O/run.log" >&2; exit 4; }
    if [ "$DRY" != 1 ]; then
        if [ -z "$ms0" ] || [ -z "$ms1" ]; then
            printf 'INVALID: no numeric throttle time for cpus %s (sysfs or the Worker samples)\n' "$LF_CPUS" | tee "$O/INVALID.txt" >&2; exit 3
        fi
        d="$(throttle_delta "$ms0" "$ms1")" || d=-1
        if ! awk -v d="$d" -v w="$((t1 - t0))" -v b="$bar" 'BEGIN { exit !(d >= 0 && 100 * d <= b * w) }'; then
            printf 'INVALID: a counter throttled %s ms of %s ms, the bar of the host is %s percent\n' "$d" "$((t1 - t0))" "$bar" | tee "$O/INVALID.txt" >&2; exit 3
        fi
    fi
    summarize --check "$O/$OUT.jsonl" || { echo "$OUT: the run is not complete or the arms did different work" >&2; exit 4; }
    summarize "$O/$OUT.jsonl" > "$O/summary.md"
    ;;
summary)
    for r in r1 r2 r3; do
        [ -s "$HERE/results/$r/$r.jsonl" ] && [ ! -e "$HERE/results/$r/INVALID.txt" ] && [ -s "$HERE/results/$r/summary.md" ] || { echo "no valid $r run: summary needs r1, r2 and r3" >&2; exit 2; }
        grep -q '"profile":"full","reps":5' "$HERE/results/$r/$r.jsonl" || { echo "$r is not a full run of 5 repetitions" >&2; exit 2; }
        summarize --check "$HERE/results/$r/$r.jsonl" || { echo "$r is incomplete: not pooled" >&2; exit 2; }
    done
    summarize "$HERE/results/r1/r1.jsonl" "$HERE/results/r2/r2.jsonl" "$HERE/results/r3/r3.jsonl" > "$O/summary.md"
    ;;
esac
