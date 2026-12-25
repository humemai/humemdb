#!/usr/bin/env bash
# humemai/humemdb#658, float16 against float32 vectors. The Worker starts this in the kit folder as `OUT=<label> bash ./run_ab.sh`.
# Output goes to results/<label>/. Everything comes from PyPI at the versions in config.env: nothing is built.
#   smoke    untimed: every step at a small scale (generated vectors when the public sets are not on the machine);
#            fails on an error or a missing or empty row. Never a result.
#   run-rN   timed: one repetition at full scale, order of float32 and float16 rotated by N-1. Needs HUMEMOPS_RUN_SAMPLES; an attempt in
#            which the cpus were throttled for more than HUMEMOPS_THROTTLE_MAX_PCT (default 1) percent of the time is
#            INVALID (exit 3, results kept, never summarised)
#   summary  untimed: the tables over run-r1..r3 -> results/summary/summary.md
# Exit: 0 done, 2 usage / setup wrong, 3 throttled (invalid), 4 the run failed.
# No particular cpus: the claim gives a core type and a number of cores. The databases are in $KIT_WORK (default work/ in
# the kit folder), which must be on a disk and not in RAM. The data folder $K_DATA is only read.
# KIT_DRYRUN=1 skips the Worker-only check (run samples) on another host; a dry run is never a result.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
export PATH="$HOME/.local/bin:$PATH"
. "$HERE/config.env"
OUT="${OUT:-}"
DRY="${KIT_DRYRUN:-0}"
case "$OUT" in smoke | run-r[123] | summary) ;; *) echo "OUT must be smoke, run-r1..r3 or summary (got '$OUT')" >&2; exit 2 ;; esac
sha256sum --quiet -c SHA256SUMS || { echo "the kit differs from SHA256SUMS" >&2; exit 2; }
O="$HERE/results/$OUT"
if [ "$OUT" != summary ] && [ -d "$O" ] && [ -n "$(ls -A "$O")" ]; then
    echo "refused: $O already holds a run; use a fresh kit folder" >&2
    exit 2
fi
mkdir -p "$O"
W="${KIT_WORK:-$HERE/work}"
mkdir -p "$W/tmp"
export TMPDIR="$W/tmp" SQLITE_TMPDIR="$W/tmp"
fs="$(findmnt -no FSTYPE -T "$W")"
# numpy's threads: the number of cores of the claim
threads="$(nproc)"
export OMP_NUM_THREADS="$threads" OPENBLAS_NUM_THREADS="$threads"
case "$fs" in tmpfs | ramfs) echo "refused: $W is in RAM ($fs); the database must be on a disk" >&2; exit 2 ;; esac
py() { uv run --no-project -p "$K_PYTHON" --with "humemdb==$K_HUMEMDB" --with "numpy==$K_NUMPY" python -I "$HERE/f16.py" "$@"; }
run_py() { py run --out "$O" --work "$W/data" --version "$K_HUMEMDB" --data "$K_DATA" --sums "$HERE/data.sha256" --sets "$K_SETS" "$@"; }
pkg_temp() {
    local z
    for z in /sys/class/thermal/thermal_zone*; do
        [ "$(cat "$z/type" 2>/dev/null)" = x86_pkg_temp ] && { cat "$z/temp"; return; }
    done
    echo unknown
}
expand() { local part a b; for part in ${1//,/ }; do a=${part%-*}; b=${part#*-}; seq "$a" "$b"; done | tr '\n' ' '; }
allowed() { sed -n 's/^Cpus_allowed_list:[[:space:]]*//p' /proc/self/status; }
throttle() { # throttle <tag>: throttled milliseconds of the allowed cpus (core and package), one line per cpu
    local c d
    for c in $(expand "$(allowed)"); do
        d=/sys/devices/system/cpu/cpu$c/thermal_throttle
        printf 'throttle %s cpu%s core_ms %s package_ms %s at_ms %s\n' "$1" "$c" "$(cat "$d/core_throttle_total_time_ms" 2>/dev/null || echo unknown)" \
            "$(cat "$d/package_throttle_total_time_ms" 2>/dev/null || echo unknown)" "$(date +%s%3N)"
    done
}
throttled_pct() { # the largest share of the wall time that one counter of one cpu grew by, in percent
    awk '$1 == "throttle" && $2 == "start" { c[$3] = $5; p[$3] = $7; t[$3] = $9 }
        $1 == "throttle" && $2 == "end" && ($3 in t) && $9 > t[$3] { see($5, c[$3], $9 - t[$3]); see($7, p[$3], $9 - t[$3]) }
        function see(now, then, wall, x) { if (now == "unknown" || then == "unknown") return; n++; x = (now - then) * 100 / wall; if (x > m) m = x }
        END { if (n) printf "%.3f\n", m; else print "unknown" }' "$1"
}
env_header() {
    printf 'started %s\nhost %s\nkernel %s\nlabel %s\ndry %s\n' "$(date -Is)" "$(hostname)" "$(uname -srm)" "$OUT" "$DRY"
    printf 'Cpus_allowed_list %s\nnproc %s\nHUMEM_HOST_CPUS=%s HUMEM_HOST_CPU=%s HUMEM_HOST_MEMORY_GB=%s\n' \
        "$(allowed)" "$(nproc)" "${HUMEM_HOST_CPUS:-}" "${HUMEM_HOST_CPU:-}" "${HUMEM_HOST_MEMORY_GB:-}"
    printf 'governor %s\nno_turbo %s\npkg_temp_milli_c %s\n' "$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)" \
        "$(cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null || echo unknown)" "$(pkg_temp)"
    grep -m1 'model name' /proc/cpuinfo
    grep MemTotal /proc/meminfo
    printf 'database folder %s\n' "$W"
    findmnt -no SOURCE,FSTYPE,OPTIONS -T "$W"
    df -h "$W"
    lsblk -dno NAME,MODEL,ROTA 2>/dev/null || true
    printf 'data folder %s\n' "$K_DATA"
    printf 'pins humemdb %s numpy %s python %s\nkit sums:\n' "$K_HUMEMDB" "$K_NUMPY" "$K_PYTHON"
    cat "$HERE/SHA256SUMS"
}
env_header >"$O/env.txt"
case "$OUT" in
smoke)
    run_py --scale smoke --rotation 0 >"$O/run.log" 2>&1 ||
        { tail -n 20 "$O/run.log" >&2; exit 4; }
    uv run --no-project -p "$K_PYTHON" python -I - "$O/results.jsonl" >>"$O/env.txt" <<'PY' || exit 4
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1])]
count = {w: sum(r["what"] == w for r in rows) for w in ("recall", "stored", "rerank", "scan", "misread")}
assert count == {"recall": 2, "stored": 4, "rerank": 4, "scan": 4, "misread": 2}, count
for r in rows:
    if r["what"] == "recall":
        assert len(r["recall"]) == 22 and all(x > 0 for x in r["recall"].values()), r["recall"]
    if r["what"] == "stored":
        assert r["table_bytes_per_row"] > 0 and r["db_bytes"] > 0, r
        assert r["form"] != "float32" or r["sql_recall"] > 0.99, r
    if r["what"] == "rerank":
        assert r["rerank_warm_200_ms"] > 0 and r["rerank_cold_20_ms"] > 0 and r["peak_rss_mib"] > 0, r
    if r["what"] == "scan":
        assert r["scan_ms"] > 0, r
print(f"smoke scored {len(rows)} rows: {count}; " + "; ".join(r["source"] for r in rows if r["what"] == "recall"))
PY
    py summary "$O" >"$O/summary.md" || exit 4
    ;;
run-r*)
    if [ "$DRY" != 1 ] && { [ -z "${HUMEMOPS_RUN_SAMPLES:-}" ] || [ ! -e "$HUMEMOPS_RUN_SAMPLES" ]; }; then
        echo "refused: a timed claim needs HUMEMOPS_RUN_SAMPLES" | tee "$O/REFUSED.txt" >&2
        exit 2
    fi
    # fetch the wheels before the timing
    uv run --no-project -p "$K_PYTHON" --with "humemdb==$K_HUMEMDB" --with "numpy==$K_NUMPY" python -I -c 'import humemdb, numpy'
    throttle start >>"$O/env.txt"
    rc=0
    run_py --scale full --rotation "$((${OUT#run-r} - 1))" >"$O/run.log" 2>&1 || rc=4
    sleep 5
    throttle end >>"$O/env.txt"
    printf 'finished %s rc %s pkg_temp_milli_c %s\n' "$(date -Is)" "$rc" "$(pkg_temp)" >>"$O/env.txt"
    if [ "$DRY" != 1 ]; then cp "$HUMEMOPS_RUN_SAMPLES" "$O/run-samples-at-end.jsonl" || true; fi
    if [ "$rc" != 0 ]; then
        echo "INVALID: the run failed, see run.log" >"$O/INVALID.txt"
        tail -n 20 "$O/run.log" >&2
        exit "$rc"
    fi
    max="${HUMEMOPS_THROTTLE_MAX_PCT:-1}"
    pct="$(throttled_pct "$O/env.txt")"
    printf 'throttled_pct %s max %s\n' "$pct" "$max" >>"$O/env.txt"
    if [ "$pct" != unknown ] && awk -v p="$pct" -v m="$max" 'BEGIN { exit !(p > m) }'; then
        printf 'INVALID: cpus %s were throttled for %s%% of this run (at most %s%%); redo it as a new kit folder\n' "$(allowed)" "$pct" "$max" | tee "$O/INVALID.txt" >&2
        exit 3
    fi
    exit 0
    ;;
summary)
    for r in 1 2 3; do
        d="$HERE/results/run-r$r"
        [ -e "$d/results.jsonl" ] || { echo "no results in $d" >&2; exit 2; }
        [ ! -e "$d/INVALID.txt" ] && [ ! -e "$d/REFUSED.txt" ] || { echo "$d is invalid" >&2; exit 2; }
        grep -q '^finished .* rc 0 ' "$d/env.txt" || { echo "$d did not finish" >&2; exit 2; }
        [ "$DRY" = 1 ] || ! grep -qx 'dry 1' "$d/env.txt" || { echo "$d is a dry run, never a result" >&2; exit 2; }
    done
    py summary "$HERE/results/run-r1" "$HERE/results/run-r2" "$HERE/results/run-r3" >"$O/summary.md.new" || exit 4
    mv "$O/summary.md.new" "$O/summary.md"
    ;;
esac
printf 'finished %s\n' "$(date -Is)" >>"$O/env.txt"
