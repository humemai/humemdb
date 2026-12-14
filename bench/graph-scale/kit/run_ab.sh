#!/usr/bin/env bash
# hdb429 graph storage study, one question per kit (kit.env: designs, sizes, A/A designs, type counts), humemai/humemdb#429,
# part of #430, on one laptop compare lane, bench/graph-scale of the pinned checkout. The pre-registration is the comment on #429; the validity rules V1 to V5 are in
# bench/graph-scale/README.md and report.py of the pin, written before any run.
# The Worker starts this in the study folder as `bash ./run_ab.sh` with OUT=smoke or OUT=main; output goes to night.log. main runs
# G_REPS (default 7) repetitions (main-N) of every design of kit.env, the A/A arm (aa-N), and the type-count arm, then report.py: analysis.txt.
# smoke (kit.env G_SMOKE_*): the first size only, one repetition, 5 percent of the samples. A setup check, never a result.
# Every repetition copies the master fixture (read-only, sha256 in fixtures.sha256) to $G_WORK and runs on the copy:
# the run writes the file it opens. Within a repetition the designs run in turn, so drift is spread over them.
# The binary was built from G_COMMIT by pin.sh (cores 0-3, nice 10, the Rust release of rust-toolchain.toml;
# build-info.txt) and is checked against G_BIN_SHA256. Fixtures are built by `graph-scale make` (make_fixtures.sh), not here.
# Runs beside other laptop lanes (owner 2026-12-04: run side by side, measure the noise). The lane check at the start and
# the end only records what else ran (lanes_idle.py; lanes-start.txt, lanes-end.txt, co_runners_at_start and co_runners_at_end
# in env.txt); it refuses nothing, and the A/A arm is the noise check. Throttle counters of the lane's cpus go to env.txt
# at the start and the end.
# Exit: 0 done (analysis.txt written), 2 usage, a sum, a pin or the setup is wrong, 4 a repetition or the report failed,
# 5 not confined to the lane's cores.
# G_DRYRUN=1 skips the lane confinement (G_OUT_ROOT holds the output).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"
set -a
# shellcheck source=config.env
. "$HERE/config.env"
set +a
OUT="${OUT:-}"
case "$OUT" in smoke | main) ;; *) echo "OUT must be smoke or main (got '$OUT')" >&2; exit 2 ;; esac
DRY="${G_DRYRUN:-0}"
O="$HERE/$OUT"
[ "$DRY" != 1 ] || O="${G_OUT_ROOT:?a dry run needs G_OUT_ROOT}/$OUT"
mkdir -p "$O"
(cd "$HERE" && sha256sum --quiet -c SHA256SUMS) || { echo "the kit differs from SHA256SUMS" >&2; exit 2; }
bin="$G_TARGET/release/graph-scale"
[ -x "$bin" ] || { echo "no prebuilt $bin" >&2; exit 2; }
[ "$(sha256sum "$bin" | cut -d' ' -f1)" = "$G_BIN_SHA256" ] || { echo "$bin is not the binary that pin.sh built" >&2; exit 2; }
report="$G_TREE/bench/graph-scale/report.py"
[ "$(git -C "$G_TREE" rev-parse HEAD)" = "$G_COMMIT" ] && [ -z "$(git -C "$G_TREE" status --porcelain)" ] || { echo "$G_TREE is not clean at $G_COMMIT" >&2; exit 2; }
(cd "$G_DATA" && sha256sum --quiet -c "$HERE/fixtures.sha256") || { echo "a fixture differs from fixtures.sha256" >&2; exit 2; }
# One run at a time per G_WORK (humemdb#429: six kits shared work/run.db on four lanes and replaced each other's file).
# The operating system holds the lock (flock on fd 8) for the whole run and drops it when the process ends, so two launches
# cannot both take over a dead holder's lock. The file only names the holder for the refusal message.
mkdir -p "$G_WORK"
kit="$(basename "$HERE")"
lockf="$G_WORK/.kit.lock"
exec 8>>"$lockf"
if ! flock -n 8; then
    echo "refused: $G_WORK is in use by '$(cat "$lockf" 2>/dev/null || echo unknown)' ($lockf)" >&2
    exit 2
fi
printf '%s %s\n' "$kit" "$$" >"$lockf"
# A fresh output folder per invocation, checked under the lock so two launches cannot both pass it: a retry would append to results.jsonl and the report pools by the label prefix.
if [ -s "$O/results.jsonl" ] || [ -e "$O/env.txt" ]; then
    echo "refused: $O already holds a run (results.jsonl or env.txt); move it away or use a fresh kit folder" >&2
    exit 2
fi

expand() { local part a b; for part in ${1//,/ }; do a=${part%-*}; b=${part#*-}; seq "$a" "$b"; done | tr '\n' ' '; }
allowed="$(sed -n 's/^Cpus_allowed_list:[[:space:]]*//p' /proc/self/status)"
lane="${HUMEM_HOST_LANE:-}"
cpus="${HUMEM_HOST_CPUS:-}"
if [ "$DRY" != 1 ]; then
    if [ -z "$cpus" ] || [ "$(expand "$allowed")" != "$(expand "$cpus")" ] || [ "$(nproc)" != 2 ]; then
        printf 'refused: Cpus_allowed_list=%s HUMEM_HOST_CPUS=%s HUMEM_HOST_LANE=%s nproc=%s; %s needs a compare lane with 2 cpus\n' \
            "$allowed" "$cpus" "$lane" "$(nproc)" "$OUT" | tee "$O/REFUSED.txt" >&2
        exit 5
    fi
fi
throttle() {
    local c d
    for c in $(expand "${cpus:-$allowed}"); do
        d=/sys/devices/system/cpu/cpu$c/thermal_throttle
        printf 'throttle %s cpu%s core %s package %s core_ms %s package_ms %s\n' "$1" "$c" \
            "$(cat "$d/core_throttle_count" 2>/dev/null || echo unknown)" "$(cat "$d/package_throttle_count" 2>/dev/null || echo unknown)" \
            "$(cat "$d/core_throttle_total_time_ms" 2>/dev/null || echo unknown)" "$(cat "$d/package_throttle_total_time_ms" 2>/dev/null || echo unknown)"
    done
}
lanes_check() {
    local units
    units="$(systemctl --user list-units --state=active --no-legend --plain 'humem-job-*' 2>/dev/null | awk '{print $1}' | tr '\n' ' ')"
    printf 'lane check %s at %s, lane %s, unit %s\n' "$1" "$(date -u +%FT%TZ)" "${lane:-none}" "${HUMEMOPS_JOB:-none}"
    # shellcheck disable=SC2086
    (cd "$HOME/.local/share/controlplane/app/current" && UV_NO_SYNC=1 UV_NO_DEV=1 uv run controlplane worker status --json) |
        uv run --no-project python -I "$HERE/lanes_idle.py" "$lane" "${HUMEMOPS_JOB:-}" $units
}
lrc=0
lanes_check start >"$O/lanes-start.txt" 2>&1 || lrc=$?
printf 'co_runners_at_start %s (lane check rc %s; 0 = no other job), see lanes-start.txt\n' \
    "$(grep -c '^busy: lane' "$O/lanes-start.txt" || true)" "$lrc" >>"$O/env.txt"
pkg_temp() {
    local z
    for z in /sys/class/thermal/thermal_zone*; do
        [ "$(cat "$z/type" 2>/dev/null)" = x86_pkg_temp ] && { cat "$z/temp"; return; }
    done
    echo unknown
}
{
    printf 'started %s\nhost %s\nkernel %s\nlabel %s\ndry %s\n' "$(date -Is)" "$(hostname)" "$(uname -srm)" "$OUT" "$DRY"
    printf 'nproc %s\nCpus_allowed_list %s\n' "$(nproc)" "$allowed"
    printf 'HUMEM_HOST_LANE=%s HUMEM_HOST_CPUS=%s HUMEM_HOST_LANE_CLASS=%s HUMEM_HOST_CELL_CLASS=%s HUMEM_HOST_MEMORY_GB=%s\n' \
        "$lane" "$cpus" "${HUMEM_HOST_LANE_CLASS:-}" "${HUMEM_HOST_CELL_CLASS:-}" "${HUMEM_HOST_MEMORY_GB:-}"
    printf 'humemdb %s\nbinary sha256 %s\n' "$G_COMMIT" "$(sha256sum "$bin" | cut -d' ' -f1)"
    printf 'governor %s\nno_turbo %s\npkg_temp_milli_c %s\n' "$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)" \
        "$(cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null || echo unknown)" "$(pkg_temp)"
    grep -m1 'model name' /proc/cpuinfo
    mkdir -p "$G_WORK"
    df -h "$G_WORK" | tail -1
    printf 'kit sums:\n'
    cat "$HERE/SHA256SUMS"
    throttle start
} >>"$O/env.txt"

# the question of this kit (kit.env): designs, A/A designs, sizes, the type-count arm, the superseded arm, the hdb arm
set -a
# shellcheck source=kit.env
. "$HERE/kit.env"
set +a
if [ "$OUT" = smoke ]; then
    sizes="${G_SMOKE_SIZES:-100000}"; reps=1; ks=0.05; gtypes="${G_SMOKE_GROWTH:-}"; greps=1
else
    sizes="$G_SIZES"; reps="${G_REPS:-7}"; ks=1; gtypes="${G_GROWTH:-}"; greps="${G_REPS:-7}"
fi
res="$O/results.jsonl"
: >>"$res"
gres="$O/growth.jsonl"
rc=0
work="$G_WORK"
mkdir -p "$work"
one() { # one <label> <design> <fixture> <size> <arm>
    local f="$work/run.db"
    rm -f "$f" "$f-wal" "$f-shm"
    cp --reflink=never --no-preserve=mode "$G_DATA/$3-$4.db" "$f"
    "$bin" run "$f" "$2" "$4" "$5" "$1" "$res" --k-scale "$ks" >>"$O/log.txt" 2>&1 || rc=4
    rm -f "$f" "$f-wal" "$f-shm"
}
# a design name of the kit, one fixture, and the designs that run on it (b-sup-P: a full and a partial index)
runs() { # runs <label> <design> <size> <arm>
    case "$2" in
    b-sup-*) one "$1" "$2-full" "$2" "$3" "$4"; one "$1" "$2-partial" "$2" "$3" "$4" ;;
    *) one "$1" "$2" "$2" "$3" "$4" ;;
    esac
}
# a reference engine outside HumemDB (references.py, versions pinned in kit.env), on a copy of the fixture of design a
reference() { # reference <label> <engine> <size>
    local f="$work/run.db"
    rm -f "$f" "$f-wal" "$f-shm"
    cp --reflink=never --no-preserve=mode "$G_DATA/a-$3.db" "$f"
    uv run --no-project --python 3.12 --with "ladybug==$G_LADYBUG" --with "duckdb==$G_DUCKDB" python -I -B "$G_TREE/bench/graph-scale/references.py" \
        "$f" "$3" "$2" "$1" "$res" --k-scale "$ks" >>"$O/log.txt" 2>&1 || rc=4
    rm -f "$f" "$f-wal" "$f-shm"
}
run_all() {
    local r s d t f
    for r in $(seq 1 "$reps"); do
        for s in $sizes; do
            for d in $G_DESIGNS; do runs "main-$r" "$d" "$s" sql; done
            if [ "${G_ANALYZE:-0}" = 1 ]; then for d in $G_DESIGNS; do runs "main-$r" "$d" "$s" sqla; done; fi
            [ "${G_HDB:-0}" != 1 ] || one "main-$r" a a "$s" hdb
            for e in ${G_REFS:-}; do reference "main-$r" "$e" "$s"; done
        done
        if [ "$OUT" != smoke ] || [ "${G_SMOKE_AA:-1}" = 1 ]; then
            for s in $sizes; do
                for d in ${G_AA-$G_DESIGNS}; do
                    runs "aa-$r" "$d" "$s" sql
                    if [ "${G_ANALYZE:-0}" = 1 ]; then runs "aa-$r" "$d" "$s" sqla; fi
                done
            done
        fi
    done
    for r in $(seq 1 "$greps"); do
        for t in $gtypes; do
            for d in a b-json c c2; do
                f="$work/growth.db"
                rm -f "$f" "$f-wal" "$f-shm"
                cp --reflink=never --no-preserve=mode "$G_DATA/growth-$d-$t-100000.db" "$f"
                "$bin" growth "$f" "$d" "$t" 100000 "main-$r" "$gres" >>"$O/log.txt" 2>&1 || rc=4
                rm -f "$f" "$f-wal" "$f-shm"
            done
        done
    done
}
run_all
# The end counters and lanes are captured before the report, which reads the start and end pair from env.txt.
throttle end >>"$O/env.txt"
erc=0
lanes_check end >"$O/lanes-end.txt" 2>&1 || erc=$?
printf 'co_runners_at_end %s (lane check rc %s), see lanes-end.txt\n' "$(grep -c '^busy: lane' "$O/lanes-end.txt" || true)" "$erc" >>"$O/env.txt"
if [ "$rc" = 0 ]; then
    py=(uv run --no-project --python 3.12 python -I -B)
    {
        printf 'humemdb#429 graph storage designs at scale, label %s, humemdb %s, lane %s cpus %s\n\n' "$OUT" "$G_COMMIT" "$lane" "$cpus"
        [ -f "$gres" ] || : >"$gres"
        "${py[@]}" "$report" "$res" --growth "$gres" --env "$O/env.txt" --lanes "$O/lanes-start.txt"
    } >"$O/analysis.txt.new" && mv "$O/analysis.txt.new" "$O/analysis.txt" || rc=4
fi
printf 'finished %s rc %s pkg_temp_milli_c %s\n' "$(date -Is)" "$rc" "$(pkg_temp)" >>"$O/env.txt"
exit "$rc"
