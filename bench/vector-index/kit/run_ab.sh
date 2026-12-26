#!/usr/bin/env bash
# The measurements of the vector index (humemai/humemdb#1081) on a bench host: A = HumemDB 0.7.0 (vec1), B = the new index.
# The Worker starts this in the kit folder as `OUT=<label> bash ./run_ab.sh`. Output goes to results/<label>/.
#   build    untimed: fetch the published wheel of A and the commit of B, build the wheel of B, check the data files
#   smoke    untimed: every cell at small sizes, with one table past 100,000 rows so that the graph is walked; fails on an
#            error, a wrong answer, or a cell without rows. Never a result.
#   m-rN     timed, N = 1..3: every cell at full size, each in its own process. r2 runs B before A.
#   summary  untimed: summary.py over m-r1..r3 -> results/summary/summary.md
# A timed label needs HUMEMOPS_RUN_SAMPLES, and an attempt in which the cpus were throttled for more than
# HUMEMOPS_THROTTLE_MAX_PCT (default 1) percent of the time is INVALID (exit 3, results kept, never summarised).
# Exit: 0 done, 2 usage / pin / setup wrong, 3 throttled (invalid), 4 a cell failed.
# The kit asks for no particular cpus: the claim gives a core type and a number of cores.
# KIT_DRYRUN=1 skips the Worker-only check (run samples) on another machine; a dry run is never a result.
# KIT_CASES replaces the tables of m-rN (dry runs only).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"
. "$HERE/config.env"
OUT="${OUT:-}"
DRY="${KIT_DRYRUN:-0}"
case "$OUT" in build | smoke | m-r[123] | summary) ;; *) echo "OUT must be build, smoke, m-r1..r3 or summary (got '$OUT')" >&2; exit 2 ;; esac
sha256sum --quiet -c SHA256SUMS || { echo "the kit differs from SHA256SUMS" >&2; exit 2; }
O="$HERE/results/$OUT"
if [ -d "$O" ] && [ -n "$(ls -A "$O")" ]; then echo "refused: $O already holds a run; use a fresh kit folder" >&2; exit 2; fi
mkdir -p "$O"
# wheels, uv's cache, and the files that the write cells change: on the disk of the kit folder
W="${KIT_WORK:-$HERE/work}"
mkdir -p "$W/tmp" "$W/disk"
export TMPDIR="$W/tmp" UV_CACHE_DIR="$W/uv-cache"
# tables, built indexes, and converted files stay in memory, in a folder of this label's own that goes when the script ends
M=""
if [[ "$OUT" == smoke || "$OUT" == m-r* ]]; then
    M="$(mktemp -d /dev/shm/humemdb-vector-XXXXXX)"
    trap 'rm -rf "${M:?}" "${W:?}/disk/${OUT:?}"' EXIT
    trap 'exit 143' INT TERM
fi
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
throttled_pct() { # throttled_pct <env file>: the largest share of the wall time that one counter of one cpu grew by, in percent
    awk '$1 == "throttle" && $2 == "start" { c[$3] = $5; p[$3] = $7; t[$3] = $9 }
        $1 == "throttle" && $2 == "end" && ($3 in t) && $9 > t[$3] { see($5, c[$3], $9 - t[$3]); see($7, p[$3], $9 - t[$3]) }
        function see(now, then, wall, x) { if (now == "unknown" || then == "unknown") return; n++; x = (now - then) * 100 / wall; if (x > m) m = x }
        END { if (n) printf "%.3f\n", m; else print "unknown" }' "$1"
}
env_header() {
    printf 'started %s\nhost %s\nkernel %s\nlabel %s\ndry %s\ncommit B %s\n' "$(date -Is)" "$(hostname)" "$(uname -srm)" "$OUT" "$DRY" "$K_COMMIT_B"
    printf 'Cpus_allowed_list %s\nnproc %s\nHUMEM_HOST_CPUS=%s HUMEM_HOST_CPU=%s HUMEM_HOST_MEMORY_GB=%s\n' \
        "$(allowed)" "$(nproc)" "${HUMEM_HOST_CPUS:-}" "${HUMEM_HOST_CPU:-}" "${HUMEM_HOST_MEMORY_GB:-}"
    printf 'governor %s\nno_turbo %s\npkg_temp_milli_c %s\n' "$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)" \
        "$(cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null || echo unknown)" "$(pkg_temp)"
    grep -m1 'model name' /proc/cpuinfo
    printf 'disk of the written files %s\n' "$(df -PT "$W" | awk 'NR == 2 { print $2 }')"
    printf 'kit sums:\n'
    cat "$HERE/SHA256SUMS"
}
wheel() { # wheel <A|B>: the path of a verified wheel
    local w d="$W/wheel-$1"
    w="$(ls "$d"/humemdb-*.whl 2>/dev/null | head -1 || true)"
    [ -n "$w" ] || { echo "no wheel in $d: run OUT=build first" >&2; return 2; }
    [ "$(sha256sum "$w" | cut -d' ' -f1)" = "$(cat "$d/WHEEL.sha256")" ] || { echo "the wheel $1 differs from build-info" >&2; return 2; }
    printf '%s' "$w"
}
py() { # py <A|B> <measure.py arguments>: one process with the wheel of that arm
    local arm="$1" w
    shift
    w="$(wheel "$arm")" || return 2
    uv run --no-project -q -p "$K_PYTHON" --with "$w" --with "numpy==$K_NUMPY" python -I "$HERE/measure.py" "$@" --arm "$arm" \
        --rows-file "$O/rows.jsonl" --data "$M/data" --source "$K_DATA"
}
cell() { # as py, noted in run.log
    printf 'cell %s at %s\n' "$*" "$(date -Is)" >>"$O/run.log"
    py "$@" >>"$O/run.log" 2>&1 || { echo "failed: $*" >>"$O/run.log"; return 4; }
}
# The tables are rows:dim:metric. CASES_WRITE get the write cells (on disk), CASES_CHURN the searches beside a writer,
# CASE_CONVERT is the file of 0.7.0 that is converted.
run_cases() { # run_cases <arm order> <seconds per timed loop> <single> <batch> <batches>
    local order="$1" secs="$2" single="$3" batch="$4" batches="$5"
    local c n dim metric arm mode work="$W/disk/$OUT" max point frac t suffix
    mkdir -p "$M/data" "$work"
    for dim in $(printf '%s\n' $CASES | cut -d: -f2 | sort -u); do
        max="$(printf '%s\n' $CASES | awk -F: -v d="$dim" '$2 == d && $1 + 0 > m { m = $1 + 0 } END { print m }')"
        cell A data --n "$max" --dim "$dim" || return 4
    done
    for c in $CASES; do
        IFS=: read -r n dim metric <<<"$c"
        local args=(--n "$n" --dim "$dim" --metric "$metric" --seconds "$secs")
        for arm in $order; do
            cell "$arm" build "${args[@]}" --db "$M/$arm.db" || return 4
        done
        for arm in $order; do
            cell "$arm" search "${args[@]}" --db "$M/$arm.db" || return 4
        done
        if [[ " $CASES_WRITE " == *" $c "* ]]; then
            for mode in index plain; do
                for arm in $order; do
                    cell "$arm" write "${args[@]}" --db "$M/$arm.db" --work "$work" --mode "$mode" \
                        --single "$single" --batch "$batch" --batches "$batches" || return 4
                done
            done
        fi
        if [[ " $CASES_CHURN " == *" $c "* ]]; then
            for arm in $order; do
                cell "$arm" churn "${args[@]}" --db "$M/$arm.db" --work "$work" || return 4
            done
        fi
        if [ "$c" = "$CASE_CONVERT" ]; then
            cell A answers "${args[@]}" --db "$M/A.db" --answers "$M/answers.json" || return 4
            cell B convert "${args[@]}" --db "$M/A.db" --work "$M" --answers "$M/answers.json" || return 4
            t="$(cat "$M/convert-seconds")"
            for point in half:0.5 late:0.9; do
                frac="${point#*:}" point="${point%:*}"
                cell B kill "${args[@]}" --db "$M/A.db" --work "$M" --point "$point" \
                    --after "$(awk -v t="$t" -v f="$frac" 'BEGIN { printf "%.3f", t * f }')" || return 4
                # a copy of the file as the kill left it, for the new version: opening with 0.7.0 rolls the other back
                for suffix in "" -wal -journal -shm; do
                    rm -f "${M:?}/left.db$suffix"
                    if [ "$suffix" != -shm ] && [ -e "$M/kill.db$suffix" ]; then cp "$M/kill.db$suffix" "$M/left.db$suffix"; fi
                done
                # 0.7.0 still answers from the file; a late kill may come after the commit, and then only the new version can
                if ! cell A answers "${args[@]}" --db "$M/kill.db" --answers "$M/answers.json" --point "$point"; then
                    [ "$point" = late ] || return 4
                    echo "late kill: 0.7.0 cannot answer; the new version must, from the converted file" >>"$O/run.log"
                fi
                cell B answers "${args[@]}" --db "$M/left.db" --answers "$M/answers.json" --point "$point" || return 4
            done
        fi
        rm -f "${M:?}"/*.db* "${work:?}"/*.db*
    done
}
check_rows() { # zero rows, or a cell without rows, is a failure
    local c arm
    for c in build first_search search write_single write_batch write_end churn convert kill after_kill; do
        grep -q "\"cell\": \"$c\"" "$O/rows.jsonl" || { echo "no row of cell $c" >>"$O/run.log"; return 4; }
    done
    for arm in A B; do
        printf 'rows of arm %s %s\n' "$arm" "$(grep -c "\"arm\": \"$arm\"" "$O/rows.jsonl")" >>"$O/env.txt"
    done
}
summary() { uv run --no-project -q -p "$K_PYTHON" python -I "$HERE/summary.py" "$@"; }

case "$OUT" in
build)
    command -v cargo >/dev/null && command -v uvx >/dev/null || { echo "needs cargo and uvx on PATH" >&2; exit 2; }
    env_header >"$O/env.txt"
    printf '%s  %s\n%s  %s\n' "$K_BASE_SHA256" "$K_DATA/wikipedia_base_prefix1M.bin" "$K_QUERIES_SHA256" "$K_DATA/wikipedia_query.bin" |
        sha256sum -c --quiet || { echo "the data files are missing or differ" >&2; exit 2; }
    rm -rf "${W:?}/wheel-A" "${W:?}/wheel-B" "${W:?}/src"
    mkdir -p "$W/wheel-A" "$W/wheel-B" "$W/src"
    curl -sSfL -o "$W/wheel-A/${K_WHEEL_A_URL##*/}" "$K_WHEEL_A_URL"
    printf '%s' "$K_WHEEL_A_SHA256" >"$W/wheel-A/WHEEL.sha256"
    git -C "$W/src" init -q
    git -C "$W/src" fetch -q --depth 1 "$K_REPO" "$K_COMMIT_B"
    git -C "$W/src" checkout -q --detach FETCH_HEAD
    [ "$(git -C "$W/src" rev-parse HEAD)" = "$K_COMMIT_B" ] || { echo "fetched tree is not $K_COMMIT_B" >&2; exit 2; }
    # a laptop build sets BUILD_WRAP (a memory cap and nice)
    (cd "$W/src" && ${BUILD_WRAP:-nice -n 10} uvx "maturin==$K_MATURIN" build --release --locked \
        --manifest-path crates/humemdb-python/Cargo.toml --out "$W/wheel-B") >"$O/build.log" 2>&1 || { tail -n 20 "$O/build.log" >&2; exit 4; }
    sha256sum "$W"/wheel-B/humemdb-*.whl | cut -d' ' -f1 >"$W/wheel-B/WHEEL.sha256"
    {
        printf 'A %s sha256 %s\n' "$(basename "$(wheel A)")" "$K_WHEEL_A_SHA256"
        printf 'B commit %s\nB %s sha256 %s\n' "$K_COMMIT_B" "$(basename "$(wheel B)")" "$(cat "$W/wheel-B/WHEEL.sha256")"
        (cd "$W/src" && rustc -vV)
    } >"$O/build-info.txt"
    # fill uv's cache now, so that no timed label downloads
    for arm in A B; do
        uv run --no-project -q -p "$K_PYTHON" --with "$(wheel "$arm")" --with "numpy==$K_NUMPY" python -I -c 'import humemdb, numpy'
    done
    printf 'finished %s rc 0\n' "$(date -Is)" >>"$O/env.txt"
    ;;
smoke)
    env_header >"$O/env.txt"
    CASES="3000:768:cosine 3000:16:l2 101000:16:cosine"
    CASES_WRITE="3000:768:cosine 101000:16:cosine"
    CASES_CHURN="101000:16:cosine"
    CASE_CONVERT="3000:768:cosine"
    { run_cases "A B" 1 20 100 2 && check_rows && summary "$O" >"$O/summary.md" 2>>"$O/run.log"; } || { tail -n 20 "$O/run.log" >&2; exit 4; }
    printf 'finished %s rc 0\n' "$(date -Is)" >>"$O/env.txt"
    ;;
summary)
    env_header >"$O/env.txt"
    for r in 1 2 3; do
        d="$HERE/results/m-r$r"
        [ -s "$d/rows.jsonl" ] && [ ! -e "$d/INVALID.txt" ] && grep -q '^finished .* rc 0 ' "$d/env.txt" || { echo "$d is missing or invalid" >&2; exit 2; }
    done
    summary "$HERE/results/m-r1" "$HERE/results/m-r2" "$HERE/results/m-r3" >"$O/summary.md.new"
    mv "$O/summary.md.new" "$O/summary.md"
    printf 'finished %s rc 0\n' "$(date -Is)" >>"$O/env.txt"
    ;;
m-r*)
    if [ "$DRY" != 1 ]; then
        samples="${HUMEMOPS_RUN_SAMPLES:-}"
        if [ -z "$samples" ] || [ ! -e "$samples" ]; then
            echo "refused: a timed claim needs HUMEMOPS_RUN_SAMPLES (got '$samples')" | tee "$O/REFUSED.txt" >&2
            exit 2
        fi
        [ -z "${KIT_CASES:-}" ] || { echo "KIT_CASES is for dry runs" >&2; exit 2; }
    fi
    CASES="${KIT_CASES:-$K_CASES}"
    CASES_WRITE="$K_CASES_WRITE"
    CASES_CHURN="$K_CASES_CHURN"
    CASE_CONVERT="$K_CASE_CONVERT"
    order="A B"
    [ "$OUT" != m-r2 ] || order="B A"
    env_header >"$O/env.txt"
    throttle start >>"$O/env.txt"
    rc=0
    run_cases "$order" "$K_SECONDS" 500 1000 5 || rc=4
    # the kernel adds the time of a throttle when it ends: without the load one that is still active ends within seconds
    sleep 5
    throttle end >>"$O/env.txt"
    printf 'finished %s rc %s pkg_temp_milli_c %s\n' "$(date -Is)" "$rc" "$(pkg_temp)" >>"$O/env.txt"
    if [ "$DRY" != 1 ]; then cp "$HUMEMOPS_RUN_SAMPLES" "$O/run-samples-at-end.jsonl"; fi
    if [ "$rc" != 0 ]; then
        echo "INVALID: a cell failed, see run.log" >"$O/INVALID.txt"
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
    ;;
esac
