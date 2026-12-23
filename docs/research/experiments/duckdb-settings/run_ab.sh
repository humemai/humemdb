#!/usr/bin/env bash
# What the DuckDB copy costs while it is built and caught up, under DuckDB's defaults and under the proposed settings
# (humemai/humemdb#839). The Worker starts it as `bash ./run_ab.sh` with OUT=<label>:
#   build                  clone at the pin and build the program in release (untimed)
#   smoke                  3,000 rows, every arm and one forced build failure; fails unless rows were scored (untimed)
#   1m-r<k>, 10m-r<k>      timed, k = 1 to 3: the arms `default` and `proposed`, one after the other
#   tight-1m-r<k>, tight-10m-r<k>   the same two arms under a memory cap of 2 GB and of 1 GB (a systemd scope)
#   summary                the tables over every label that has results
# Odd rounds run `default` first and 2 GB first, even rounds the other way round.
# Results: results/$OUT/{result.jsonl, console.txt, env.txt}; summary: results/summary/table.md.
# Exit: 0 ran, 2 usage or SHA256SUMS, 3 the program failed, 4 precondition. In a tight label an arm that is killed or
# times out is a result (the line says so), not a failure of the label.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"; cd "$HERE"
OUT="${OUT:?OUT names the label}"
sha256sum --quiet -c SHA256SUMS || { echo "the files differ from SHA256SUMS: make the kit again, never edit it" >&2; exit 2; }
set -a; . ./config.env; set +a
export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"
case "$OUT" in
    build | smoke | summary) ;;
    1m-r[1-3] | 10m-r[1-3] | tight-1m-r[1-3] | tight-10m-r[1-3]) ;;
    *) echo "unknown OUT $OUT" >&2; exit 2 ;;
esac
R="$HERE/results/$OUT"; mkdir -p "$R" "$WORK/tmp"
export TMPDIR="$WORK/tmp"
SRC="$WORK/src"; C="$SRC/docs/research/experiments/duckdb-settings"
TARGET="${KIT_TARGET_DIR:-$WORK/target}"
PROFILE="${KIT_PROFILE:-release}"
dir=release; [ "$PROFILE" = release ] || dir=debug
BIN="$TARGET/$dir/humemdb-duckdb-settings"
say() { echo "$*" | tee -a "$R/console.txt"; }
fail() { say "FINAL FAIL $1" >&2; exit "${2:-3}"; }
own_cgroup() { echo "/sys/fs/cgroup$(sed -n 's/^0:://p' /proc/self/cgroup)"; }
{ date -Is; hostname; uname -r; echo "label $OUT sha $HUMEMDB_SHA profile $PROFILE"; nproc; cat /proc/loadavg
  grep -E 'MemTotal|MemAvailable' /proc/meminfo; grep -E '^Cpus_allowed_list' /proc/self/status
  echo "memory.max $(cat "$(own_cgroup)/memory.max" 2> /dev/null) cpu.max $(cat "$(own_cgroup)/cpu.max" 2> /dev/null)"
  env | grep -E '^HUMEM' | sort || true; } >> "$R/env.txt"

if [ "$OUT" = build ]; then
    [ -d "$SRC/.git" ] || git clone -q "$HUMEMDB_REPO" "$SRC"
    git -C "$SRC" fetch -q origin; git -C "$SRC" checkout -q --detach "$HUMEMDB_SHA"
    [ -z "$(git -C "$SRC" status --porcelain --untracked-files=no)" ] || fail "edited files in $SRC: the build would not be the pin" 4
    rel=(); [ "$PROFILE" = release ] && rel=(--release)
    # from the checkout: its rust-toolchain.toml names the compiler
    (cd "$SRC" && CARGO_TARGET_DIR="$TARGET" cargo build ${rel[@]+"${rel[@]}"} --locked --manifest-path "$C/Cargo.toml") > "$R/build.log" 2>&1 || { tail -n 30 "$R/build.log"; fail build; }
    echo "$HUMEMDB_SHA $PROFILE" > "$WORK/BUILT"; say "FINAL PASS build"; exit 0
fi
[ "$(cat "$WORK/BUILT" 2> /dev/null)" = "$HUMEMDB_SHA $PROFILE" ] || fail "not built at $HUMEMDB_SHA: run OUT=build" 4

if [ "$OUT" = summary ]; then
    uv run --no-project python -I "$C/summarize.py" table "$HERE/results" > "$R/table.md" || fail summary
    cat "$R/table.md"; say "FINAL PASS summary"; exit 0
fi

# the cores this job may use: its CPU quota when it has one, else the cores it sees
cpus=$(nproc)
if read -r quota period < "$(own_cgroup)/cpu.max" 2> /dev/null && [ "$quota" != max ]; then
    q=$(((quota + period - 1) / period)); [ "$q" -lt "$cpus" ] && cpus=$q
fi
# the memory DuckDB sees without a setting: the machine's, or the cgroup's limit when that is smaller (KiB)
seen_kb() { # cap in bytes, or nothing
    local kb limit
    kb=$(awk '/^MemTotal:/{print $2}' /proc/meminfo)
    limit="${1:-$(cat "$(own_cgroup)/memory.max" 2> /dev/null || echo max)}"
    if [ "$limit" != max ] && [ $((limit / 1024)) -lt "$kb" ]; then kb=$((limit / 1024)); fi
    echo "$kb"
}
base() { # rows -> the base database, made once
    local b="$WORK/base-$HUMEMDB_SHA-$1.db"
    if [ ! -s "$b" ]; then
        rm -rf "$WORK/gen-$1"; mkdir -p "$WORK/gen-$1"
        "$BIN" gen "$WORK/gen-$1/base.db" "$1" >> "$R/console.txt" 2>&1 || fail "gen $1"
        [ "$(ls "$WORK/gen-$1")" = base.db ] || fail "gen $1 left more than the database file: $(ls "$WORK/gen-$1" | tr '\n' ' ')"
        mv "$WORK/gen-$1/base.db" "$b"; rmdir "$WORK/gen-$1"
    fi
    echo "$b"
}
arm() { # rows cap(none|2g|1g|<bytes>) arm(default|proposed|starved) round
    local rows=$1 cap=$2 name=$3 round=$4 bytes="" w="$WORK/run/$OUT" b rc=0 line mem
    b="$(base "$rows")"
    rm -rf "$w"; mkdir -p "$w"; cp "$b" "$w/a.db"
    case "$cap" in none) ;; 2g) bytes=2147483648 ;; 1g) bytes=1073741824 ;; *) bytes=$cap ;; esac
    local settings=(-u HUMEMDB_TEST_DUCKDB_THREADS -u HUMEMDB_TEST_DUCKDB_MEMORY_LIMIT -u HUMEMDB_TEST_DUCKDB_ASYNC_THREADS -u HUMEMDB_SHADOW)
    settings+=(BENCH_ARM="$name" BENCH_CAP="$cap" BENCH_ROUND="$round" BENCH_IDLE_S="$idle" BENCH_CHANGES="$changes")
    case "$name" in
        proposed)
            mem=$(($(seen_kb "$bytes") / 4))
            settings+=(HUMEMDB_TEST_DUCKDB_THREADS=$((cpus < THREADS_CAP ? cpus : THREADS_CAP))
                HUMEMDB_TEST_DUCKDB_MEMORY_LIMIT="${mem}KiB" HUMEMDB_TEST_DUCKDB_ASYNC_THREADS="$ASYNC_THREADS") ;;
        # the smoke only: a limit no build fits in, to see the fail-over to SQLite
        starved) settings+=(HUMEMDB_TEST_DUCKDB_MEMORY_LIMIT=1024KiB) ;;
    esac
    local wrap=()
    if [ -n "$bytes" ]; then
        # a scope leaves this job's cgroup, so the job's CPU quota is given to it again
        wrap=(systemd-run --user --scope -q -p MemoryMax="$bytes" -p MemorySwapMax=0 -p CPUQuota="$((cpus * 100))%")
    fi
    say "arm $name rows $rows cap $cap round $round"
    : > "$w/arm.jsonl"
    env "${settings[@]}" ${wrap[@]+"${wrap[@]}"} timeout -k 30 "$ARM_TIMEOUT_S" "$BIN" run "$w/a.db" "$rows" > "$w/arm.jsonl" 2>> "$R/console.txt" || rc=$?
    cat "$w/arm.jsonl" >> "$R/result.jsonl"
    line="{\"phase\":\"exit\",\"arm\":\"$name\",\"cap\":\"$cap\",\"round\":\"$round\",\"rows\":$rows,\"rc\":$rc}"
    echo "$line" >> "$R/result.jsonl"
    if [ -n "$bytes" ] && [ "$rc" = 0 ]; then
        grep -q "\"cgroup_memory_max\":\"$bytes\"" "$w/arm.jsonl" || fail "the cap $cap was not in force" 4
    fi
    rm -rf "$w"
    if [ "$rc" != 0 ]; then
        say "arm $name rows $rows cap $cap: exit $rc (124 timed out, 137 killed)"
        [ -n "$bytes" ] || fail "$name $rows exit $rc"
    fi
}

: > "$R/result.jsonl"
idle="$IDLE_S"; changes="1000,100000,1000000"
round="${OUT##*-r}"
arms=(default proposed); caps=(2g 1g)
if [ $((${round//[!0-9]/0} % 2)) = 0 ]; then arms=(proposed default); caps=(1g 2g); fi
case "$OUT" in
    tight-*) command -v systemd-run > /dev/null && systemd-run --user --scope -q -p MemoryMax=64M true || fail "no systemd-run --user scope with a memory limit on this host" 4 ;;
esac
case "$OUT" in
    smoke)
        idle=1; changes="10,100,$SMOKE_ROWS"
        for a in default proposed; do arm "$SMOKE_ROWS" none "$a" 0; done
        for a in default proposed; do arm "$SMOKE_ROWS" 1g "$a" 0; done
        arm "$SMOKE_ROWS" none starved 0
        uv run --no-project python -I "$C/summarize.py" check "$R/result.jsonl" scored 4 starved 1 | tee -a "$R/console.txt" || fail "smoke: rows not scored" ;;
    1m-r* | 10m-r*)
        rows=1000000; [[ "$OUT" = 10m-* ]] && rows=10000000
        for a in "${arms[@]}"; do arm "$rows" none "$a" "$round"; done
        uv run --no-project python -I "$C/summarize.py" check "$R/result.jsonl" scored 2 starved 0 | tee -a "$R/console.txt" || fail "rows not scored" ;;
    tight-*)
        rows=1000000; [[ "$OUT" = tight-10m-* ]] && rows=10000000
        for cap in "${caps[@]}"; do for a in "${arms[@]}"; do arm "$rows" "$cap" "$a" "$round"; done; done
        uv run --no-project python -I "$C/summarize.py" check "$R/result.jsonl" tight | tee -a "$R/console.txt" ;;
esac
say "FINAL PASS $OUT"
