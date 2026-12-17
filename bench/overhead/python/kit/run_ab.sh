#!/usr/bin/env bash
# Rerun of the Python overhead audit of #575 (bench/overhead/python/audit.py) on a pinned main commit.
# The Worker starts this in the kit folder as `OUT=<label> bash ./run_ab.sh`. Output goes to results/<label>/.
#   build    untimed: fetch the pinned commit, build the abi3 wheel with maturin (via uvx), write build-info.txt
#   smoke    untimed: the audit at scale smoke; asserts every operation wrote rows. A setup check, never a result.
#   audit-rN timed: the audit at full scale on two P cores (K_CPUS, 0-1 of EX63); needs HUMEMOPS_RUN_SAMPLES; an attempt in
#            which the throttle counters of those cpus grew is INVALID (exit 3, results kept, never summarised)
#   summary  untimed: summary.py over audit-r1..r3 -> results/summary/summary.md
# Exit: 0 done, 2 usage / pin / setup wrong, 3 throttled (invalid), 4 audit failed, 5 not confined to the cpus.
# KIT_DRYRUN=1 skips the Worker-only checks (cpus, run samples) for a smoke on another host; a dry run is never a result.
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
src="$W/src"
wheel_dir="$W/wheel"
expand() { local part a b; for part in ${1//,/ }; do a=${part%-*}; b=${part#*-}; seq "$a" "$b"; done | tr '\n' ' '; }
pkg_temp() {
    local z
    for z in /sys/class/thermal/thermal_zone*; do
        [ "$(cat "$z/type" 2>/dev/null)" = x86_pkg_temp ] && { cat "$z/temp"; return; }
    done
    echo unknown
}
throttle() { # throttle <tag>: counters of the pinned cpus, one line per cpu
    local c d
    for c in $(expand "$K_CPUS"); do
        d=/sys/devices/system/cpu/cpu$c/thermal_throttle
        printf 'throttle %s cpu%s core %s package %s\n' "$1" "$c" "$(cat "$d/core_throttle_count" 2>/dev/null || echo unknown)" \
            "$(cat "$d/package_throttle_count" 2>/dev/null || echo unknown)"
    done
}
env_header() {
    printf 'started %s\nhost %s\nkernel %s\nlabel %s\ndry %s\ncommit %s\n' "$(date -Is)" "$(hostname)" "$(uname -srm)" "$OUT" "$DRY" "$K_COMMIT"
    printf 'Cpus_allowed_list %s\nnproc %s\nHUMEM_HOST_CPUS=%s HUMEM_HOST_CPU=%s HUMEM_HOST_MEMORY_GB=%s\n' \
        "$(sed -n 's/^Cpus_allowed_list:[[:space:]]*//p' /proc/self/status)" "$(nproc)" "${HUMEM_HOST_CPUS:-}" "${HUMEM_HOST_CPU:-}" "${HUMEM_HOST_MEMORY_GB:-}"
    printf 'governor %s\nno_turbo %s\npkg_temp_milli_c %s\n' "$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)" \
        "$(cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null || echo unknown)" "$(pkg_temp)"
    grep -m1 'model name' /proc/cpuinfo
    printf 'kit sums:\n'
    cat "$HERE/SHA256SUMS"
}
wheel() {
    local w
    w="$(ls "$wheel_dir"/humemdb-*.whl 2>/dev/null | head -1 || true)"
    [ -n "$w" ] || { echo "no wheel in $wheel_dir: run OUT=build first" >&2; exit 2; }
    [ "$(cat "$wheel_dir/COMMIT" 2>/dev/null)" = "$K_COMMIT" ] || { echo "the wheel was not built from $K_COMMIT" >&2; exit 2; }
    [ "$(sha256sum "$w" | cut -d' ' -f1)" = "$(cat "$wheel_dir/WHEEL.sha256")" ] || { echo "the wheel differs from build-info" >&2; exit 2; }
    printf '%s' "$w"
}
# the audit through uv: the wheel, the same extras as bench/overhead/python/README.md, isolated mode
run_audit() { # run_audit <scale> <only> <out dir> [wrapper...]
    local scale="$1" only="$2" out="$3" w
    shift 3
    w="$(wheel)"
    "$@" uv run --no-project -p "$K_PYTHON" --with "$w" --with numpy --with sqlite-vec --with pyarrow \
        python -I "$HERE/audit.py" --out "$out" --scale "$scale" --only "$only"
}
case "$OUT" in
build)
    command -v cargo >/dev/null && command -v uvx >/dev/null || { echo "needs cargo and uvx on PATH" >&2; exit 2; }
    env_header >"$O/env.txt"
    rm -rf "$src" "$wheel_dir"
    mkdir -p "$src" "$wheel_dir"
    git -C "$src" init -q
    git -C "$src" fetch -q --depth 1 "$K_REPO" "$K_COMMIT"
    git -C "$src" checkout -q --detach FETCH_HEAD
    [ "$(git -C "$src" rev-parse HEAD)" = "$K_COMMIT" ] || { echo "fetched tree is not $K_COMMIT" >&2; exit 2; }
    # the toolchain is the one rust-toolchain.toml of the commit pins; a laptop build sets BUILD_WRAP (systemd-run, nice, flock)
    (cd "$src" && ${BUILD_WRAP:-nice -n 10} uvx "maturin==$K_MATURIN" build --release --locked \
        --manifest-path crates/humemdb-python/Cargo.toml --out "$wheel_dir") >"$O/build.log" 2>&1 || { tail -20 "$O/build.log" >&2; exit 4; }
    w="$(ls "$wheel_dir"/humemdb-*.whl)"
    printf '%s' "$K_COMMIT" >"$wheel_dir/COMMIT"
    sha256sum "$w" | cut -d' ' -f1 >"$wheel_dir/WHEEL.sha256"
    {
        printf 'commit %s\nwheel %s\nsha256 %s\n' "$K_COMMIT" "$(basename "$w")" "$(cat "$wheel_dir/WHEEL.sha256")"
        (cd "$src" && rustc -vV)
        uvx "maturin==$K_MATURIN" --version
    } >"$O/build-info.txt"
    printf 'finished %s\n' "$(date -Is)" >>"$O/env.txt"
    ;;
smoke)
    env_header >"$O/env.txt"
    run_audit smoke "$K_SMOKE_ONLY" "$O/audit" nice -n 10 >"$O/run.log" 2>&1 || { tail -20 "$O/run.log" >&2; exit 4; }
    rows="$(wc -l <"$O/audit/results.jsonl")"
    [ "$rows" -gt 0 ] || { echo "smoke: 0 rows scored" >&2; exit 4; }
    for op in cypher_create_node_in_txn cypher_unwind_create_10k; do
        grep -q "\"op\": \"$op\"" "$O/audit/results.jsonl" || { echo "smoke: no row for $op" >&2; exit 4; }
    done
    printf 'smoke rows %s\nfinished %s\n' "$rows" "$(date -Is)" >>"$O/env.txt"
    ;;
audit-r*)
    allowed="$(sed -n 's/^Cpus_allowed_list:[[:space:]]*//p' /proc/self/status)"
    if [ "$DRY" != 1 ]; then
        samples="${HUMEMOPS_RUN_SAMPLES:-}"
        if [ -z "$samples" ] || [ ! -e "$samples" ]; then
            echo "refused: a timed claim needs HUMEMOPS_RUN_SAMPLES (got '$samples')" | tee "$O/REFUSED.txt" >&2
            exit 2
        fi
        if [ "$(expand "$allowed")" != "$(expand "$K_CPUS")" ]; then
            printf 'refused: Cpus_allowed_list=%s, this kit needs %s (the claim sets cpus)\n' "$allowed" "$K_CPUS" | tee "$O/REFUSED.txt" >&2
            exit 5
        fi
    fi
    env_header >"$O/env.txt"
    throttle start >>"$O/env.txt"
    rc=0
    run_audit "$K_SCALE" "$K_ONLY" "$O/audit" >"$O/run.log" 2>&1 || rc=4
    throttle end >>"$O/env.txt"
    printf 'finished %s rc %s pkg_temp_milli_c %s\n' "$(date -Is)" "$rc" "$(pkg_temp)" >>"$O/env.txt"
    if [ "$DRY" != 1 ] && [ -n "${HUMEMOPS_RUN_SAMPLES:-}" ] && [ -e "$HUMEMOPS_RUN_SAMPLES" ]; then cp "$HUMEMOPS_RUN_SAMPLES" "$O/run-samples-at-end.jsonl"; fi
    [ "$rc" = 0 ] || { tail -20 "$O/run.log" >&2; exit "$rc"; }
    # throttle counters of the cpus: any growth between start and end voids the attempt
    if [ "$(grep '^throttle start' "$O/env.txt" | sed 's/^throttle start //')" != "$(grep '^throttle end' "$O/env.txt" | sed 's/^throttle end //')" ]; then
        printf 'INVALID: the throttle counters of cpus %s grew during this run; redo it as a new kit folder\n' "$K_CPUS" | tee "$O/INVALID.txt" >&2
        exit 3
    fi
    ;;
summary)
    env_header >"$O/env.txt"
    for r in 1 2 3; do
        d="$HERE/results/audit-r$r"
        [ -s "$d/audit/results.jsonl" ] || { echo "no results in $d" >&2; exit 2; }
        [ ! -e "$d/INVALID.txt" ] && [ ! -e "$d/REFUSED.txt" ] || { echo "$d is invalid" >&2; exit 2; }
    done
    uv run --no-project -p "$K_PYTHON" python -I "$HERE/summary.py" --prior "$HERE/prior-r2.jsonl" \
        "$HERE/results/audit-r1/audit" "$HERE/results/audit-r2/audit" "$HERE/results/audit-r3/audit" >"$O/summary.md.new" &&
        mv "$O/summary.md.new" "$O/summary.md"
    printf 'finished %s\n' "$(date -Is)" >>"$O/env.txt"
    ;;
esac
