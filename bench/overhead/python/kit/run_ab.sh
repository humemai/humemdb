#!/usr/bin/env bash
# The speed test of bench/overhead/python/audit.py on a bench host: every operation against plain sqlite3, for wheel B, and
# for wheel A too when the kit holds two commits (before and after). The Worker starts this in the kit folder as
# `OUT=<label> bash ./run_ab.sh`. Output goes to results/<label>/.
#   build    untimed: fetch the commit(s), build the abi3 wheel(s) with maturin (via uvx), write build-info.txt
#   smoke    untimed: the pass at scale smoke (with two commits A, B, B, A); fails on an error, an answer that differs, or no rows. Never a result.
#   audit-rN timed: the pass at full scale. Per operation of K_ONLY one process per wheel (with two commits four: A, B, B, A),
#            each wheel against its own sqlite3 baseline in the same process, so every ratio is a same-run ratio. Needs
#            HUMEMOPS_RUN_SAMPLES; an attempt in which the cpus were throttled for more than HUMEMOPS_THROTTLE_MAX_PCT
#            (default 1) percent of the time is INVALID (exit 3, results kept, never summarised)
#   summary  untimed: summary.py over audit-r1..r3 -> results/summary/summary.md, one table sorted by ratio
# Exit: 0 done, 2 usage / pin / setup wrong, 3 throttled (invalid), 4 audit failed.
# The kit asks for no particular cpus: the claim gives a core type and a number of cores.
# KIT_DRYRUN=1 skips the Worker-only check (run samples) for a smoke on another host; a dry run is never a result.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"
. "$HERE/config.env"
OUT="${OUT:-}"
DRY="${KIT_DRYRUN:-0}"
case "$OUT" in build | smoke | audit-r[123] | summary) ;; *) echo "OUT must be build, smoke, audit-r1..r3 or summary (got '$OUT')" >&2; exit 2 ;; esac
sha256sum --quiet -c SHA256SUMS || { echo "the kit differs from SHA256SUMS" >&2; exit 2; }
O="$HERE/results/$OUT"
if [ -e "$O/env.txt" ] || { [ -d "$O" ] && [ -n "$(ls -A "$O")" ]; }; then
    echo "refused: $O already holds a run; use a fresh kit folder" >&2
    exit 2
fi
mkdir -p "$O"
W="${KIT_WORK:-$HERE/work}"
mkdir -p "$W"
export TMPDIR="$W/tmp"
mkdir -p "$TMPDIR"
# the database files of audit.py, and SQLite's temporary files, stay in memory and off the host's disk
# A folder of this label's own, removed when the script ends, also after a killed pass
if [ -z "${AUDIT_DATA:-}" ]; then
    AUDIT_DATA="$(mktemp -d /dev/shm/humemdb-speed-XXXXXX)"
    export AUDIT_DATA
    trap 'rm -rf "$AUDIT_DATA"' EXIT
    trap 'exit 143' INT TERM
fi
mkdir -p "$AUDIT_DATA"
export SQLITE_TMPDIR="$AUDIT_DATA"
if [ -n "$K_COMMIT_A" ]; then WHEELS="A B" ORDER="A B B A"; else WHEELS=B ORDER=B; fi
expand() { local part a b; for part in ${1//,/ }; do a=${part%-*}; b=${part#*-}; seq "$a" "$b"; done | tr '\n' ' '; }
pkg_temp() {
    local z
    for z in /sys/class/thermal/thermal_zone*; do
        [ "$(cat "$z/type" 2>/dev/null)" = x86_pkg_temp ] && { cat "$z/temp"; return; }
    done
    echo unknown
}
allowed() { sed -n 's/^Cpus_allowed_list:[[:space:]]*//p' /proc/self/status; }
throttle() { # throttle <tag>: throttled milliseconds of the allowed cpus (core and package), one line per cpu, with the clock
    local c d
    for c in $(expand "$(allowed)"); do
        d=/sys/devices/system/cpu/cpu$c/thermal_throttle
        printf 'throttle %s cpu%s core_ms %s package_ms %s at_ms %s\n' "$1" "$c" "$(cat "$d/core_throttle_total_time_ms" 2>/dev/null || echo unknown)" \
            "$(cat "$d/package_throttle_total_time_ms" 2>/dev/null || echo unknown)" "$(date +%s%3N)"
    done
}
throttled_pct() { # throttled_pct <env file>: the largest share of the wall time that one counter of one cpu grew by, in percent; a counter that cannot be read is left out, unknown when none can
    awk '$1 == "throttle" && $2 == "start" { c[$3] = $5; p[$3] = $7; t[$3] = $9 }
        $1 == "throttle" && $2 == "end" && ($3 in t) && $9 > t[$3] { see($5, c[$3], $9 - t[$3]); see($7, p[$3], $9 - t[$3]) }
        function see(now, then, wall, x) { if (now == "unknown" || then == "unknown") return; n++; x = (now - then) * 100 / wall; if (x > m) m = x }
        END { if (n) printf "%.3f\n", m; else print "unknown" }' "$1"
}
env_header() {
    printf 'started %s\nhost %s\nkernel %s\nlabel %s\ndry %s\ncommits A %s B %s\n' "$(date -Is)" "$(hostname)" "$(uname -srm)" "$OUT" "$DRY" "$K_COMMIT_A" "$K_COMMIT_B"
    printf 'Cpus_allowed_list %s\nnproc %s\nHUMEM_HOST_CPUS=%s HUMEM_HOST_CPU=%s HUMEM_HOST_MEMORY_GB=%s\n' \
        "$(allowed)" "$(nproc)" "${HUMEM_HOST_CPUS:-}" "${HUMEM_HOST_CPU:-}" "${HUMEM_HOST_MEMORY_GB:-}"
    printf 'governor %s\nno_turbo %s\npkg_temp_milli_c %s\n' "$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)" \
        "$(cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null || echo unknown)" "$(pkg_temp)"
    grep -m1 'model name' /proc/cpuinfo
    printf 'kit sums:\n'
    cat "$HERE/SHA256SUMS"
}
wheel() { # wheel <A|B>: the path of a verified wheel
    local w d="$W/wheel-$1" c
    c="K_COMMIT_$1"
    w="$(ls "$d"/humemdb-*.whl 2>/dev/null | head -1 || true)"
    [ -n "$w" ] || { echo "no wheel in $d: run OUT=build first" >&2; exit 2; }
    [ "$(cat "$d/COMMIT" 2>/dev/null)" = "${!c}" ] || { echo "the wheel $1 was not built from ${!c}" >&2; exit 2; }
    [ "$(sha256sum "$w" | cut -d' ' -f1)" = "$(cat "$d/WHEEL.sha256")" ] || { echo "the wheel $1 differs from build-info" >&2; exit 2; }
    printf '%s' "$w"
}
# one audit process: the wheel A or B, the same extras as bench/overhead/python/README.md, isolated mode
run_audit() { # run_audit <A|B> <scale> <op> <out dir> [wrapper...]
    local arm="$1" scale="$2" only="$3" out="$4" w
    shift 4
    w="$(wheel "$arm")"
    if [[ $only == server ]]; then
        mkdir "$out"
        local clients mode
        for clients in 1 4; do
            for mode in embedded http; do
                "$@" uv run --no-project -p "$K_PYTHON" --with "$w" --with httpx2==2.18.4 \
                    python -I "$HERE/server.py" --scale "$scale" --clients "$clients" --mode "$mode" \
                    >>"$out/results.jsonl" || return 4
            done
        done
        return
    fi
    "$@" uv run --no-project -p "$K_PYTHON" --with "$w" --with numpy --with sqlite-vec --with pyarrow \
        python -I "$HERE/audit.py" --out "$out" --scale "$scale" --only "$only"
}
# the wheels of ORDER over the operations: results go to $1/<op>-<pos>-<arm>/
abba() { # abba <out> <scale> [wrapper...]
    local o="$1" scale="$2" op pos arm
    shift 2
    for op in ${K_ONLY//,/ }; do
        pos=0
        for arm in $ORDER; do
            pos=$((pos + 1))
            printf 'pass %s %s %s at %s\n' "$op" "$pos" "$arm" "$(date -Is)" >>"$o/run.log"
            run_audit "$arm" "$scale" "$op" "$o/$op-$pos-$arm" "$@" >>"$o/run.log" 2>&1 || return 4
        done
    done
}
case "$OUT" in
build)
    command -v cargo >/dev/null && command -v uvx >/dev/null || { echo "needs cargo and uvx on PATH" >&2; exit 2; }
    env_header >"$O/env.txt"
    : >"$O/build-info.txt"
    for arm in $WHEELS; do
        c="K_COMMIT_$arm"
        src="$W/src-$arm"
        d="$W/wheel-$arm"
        rm -rf "$src" "$d"
        mkdir -p "$src" "$d"
        git -C "$src" init -q
        git -C "$src" fetch -q --depth 1 "$K_REPO" "${!c}"
        git -C "$src" checkout -q --detach FETCH_HEAD
        [ "$(git -C "$src" rev-parse HEAD)" = "${!c}" ] || { echo "fetched tree is not ${!c}" >&2; exit 2; }
        # the toolchain is the one rust-toolchain.toml of the commit pins; a laptop build sets BUILD_WRAP (systemd-run, nice, flock)
        (cd "$src" && ${BUILD_WRAP:-nice -n 10} uvx "maturin==$K_MATURIN" build --release --locked \
            --manifest-path crates/humemdb-python/Cargo.toml --out "$d") >"$O/build-$arm.log" 2>&1 || { tail -n 20 "$O/build-$arm.log" >&2; exit 4; }
        w="$(ls "$d"/humemdb-*.whl)"
        printf '%s' "${!c}" >"$d/COMMIT"
        sha256sum "$w" | cut -d' ' -f1 >"$d/WHEEL.sha256"
        {
            printf 'arm %s\ncommit %s\nwheel %s\nsha256 %s\n' "$arm" "${!c}" "$(basename "$w")" "$(cat "$d/WHEEL.sha256")"
            (cd "$src" && rustc -vV)
            uvx "maturin==$K_MATURIN" --version
            echo
        } >>"$O/build-info.txt"
    done
    printf 'finished %s\n' "$(date -Is)" >>"$O/env.txt"
    ;;
smoke)
    env_header >"$O/env.txt"
    abba "$O" smoke nice -n 10 || { tail -n 20 "$O/run.log" >&2; exit 4; }
    for d in "$O"/*-?-[AB]; do
        n="$(wc -l <"$d/results.jsonl")"
        if [[ $K_ONLY == server && $n != 4 ]]; then
            echo "smoke: expected four server cases in $d" >&2
            exit 4
        fi
        [ "$n" -gt 0 ] || { echo "smoke: 0 rows scored in $d" >&2; exit 4; }
        printf 'smoke rows %s %s\n' "$(basename "$d")" "$n" >>"$O/env.txt"
    done
    printf 'finished %s\n' "$(date -Is)" >>"$O/env.txt"
    ;;
audit-r*)
    if [ "$DRY" != 1 ]; then
        samples="${HUMEMOPS_RUN_SAMPLES:-}"
        if [ -z "$samples" ] || [ ! -e "$samples" ]; then
            echo "refused: a timed claim needs HUMEMOPS_RUN_SAMPLES (got '$samples')" | tee "$O/REFUSED.txt" >&2
            exit 2
        fi
    fi
    env_header >"$O/env.txt"
    throttle start >>"$O/env.txt"
    rc=0
    abba "$O" "$K_SCALE" || rc=4
    # the kernel adds the time of a throttle when it ends: without the load one that is still active ends within seconds
    sleep 5
    throttle end >>"$O/env.txt"
    printf 'finished %s rc %s pkg_temp_milli_c %s\n' "$(date -Is)" "$rc" "$(pkg_temp)" >>"$O/env.txt"
    if [ "$DRY" != 1 ] && [ -n "${HUMEMOPS_RUN_SAMPLES:-}" ] && [ -e "$HUMEMOPS_RUN_SAMPLES" ]; then cp "$HUMEMOPS_RUN_SAMPLES" "$O/run-samples-at-end.jsonl"; fi
    if [ "$rc" != 0 ]; then
        echo "INVALID: a pass failed, see run.log" >"$O/INVALID.txt"
        tail -20 "$O/run.log" >&2
        exit "$rc"
    fi
    # heat: an attempt in which one counter of the cpus was throttled for more than this share of the wall time is void
    max="${HUMEMOPS_THROTTLE_MAX_PCT:-1}"
    pct="$(throttled_pct "$O/env.txt")"
    printf 'throttled_pct %s max %s\n' "$pct" "$max" >>"$O/env.txt"
    if [ "$pct" != unknown ] && awk -v p="$pct" -v m="$max" 'BEGIN { exit !(p > m) }'; then
        printf 'INVALID: cpus %s were throttled for %s%% of this run (at most %s%%); redo it as a new kit folder\n' "$(allowed)" "$pct" "$max" | tee "$O/INVALID.txt" >&2
        exit 3
    fi
    ;;
summary)
    env_header >"$O/env.txt"
    for r in 1 2 3; do
        d="$HERE/results/audit-r$r"
        ls "$d"/*-?-[AB]/results.jsonl >/dev/null 2>&1 || { echo "no results in $d" >&2; exit 2; }
        [ ! -e "$d/INVALID.txt" ] && [ ! -e "$d/REFUSED.txt" ] || { echo "$d is invalid" >&2; exit 2; }
        grep -q '^finished .* rc 0 ' "$d/env.txt" || { echo "$d did not finish" >&2; exit 2; }
    done
    uv run --no-project -p "$K_PYTHON" python -I "$HERE/summary.py" \
        "$HERE/results/audit-r1" "$HERE/results/audit-r2" "$HERE/results/audit-r3" >"$O/summary.md.new"
    mv "$O/summary.md.new" "$O/summary.md"
    printf 'finished %s\n' "$(date -Is)" >>"$O/env.txt"
    ;;
esac
