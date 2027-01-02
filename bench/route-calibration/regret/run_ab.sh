#!/usr/bin/env bash
# How often the automatic engine choice is wrong, and what a model would do (humemai/humemdb#616). One claim per run:
# `OUT=<label> bash ./run_ab.sh` in the kit folder (made by ../make-regret-kit.sh).
#   build                       untimed: route-calibration and catchup-large, from src/
#   smoke                       untimed: every generated statement, the agent statements, and TPC-H at the smallest size. Never a result
#   data-<10k|100k|1m|10m>      untimed: the fixture, its copy, and what is known of it (stats.json)
#   data-tpch-<sf0.1|sf1>       untimed: TPC-H from DuckDB's dbgen (needs the network), its indexes, statements, and copy
#   data-agent                  untimed: the databases and statements of the agent tasks
#   shapes-<size>-t<1|4>-r<1|2|3>-<i>of<n>   timed: every n-th generated statement from the i-th, DuckDB on t threads
#   tpch-<sf0.1|sf1>-r<1|2|3>   timed: the TPC-H queries
#   agent-r<1|2|3>              timed: the agent statements
#   catchup-<100k|1m|10m>       timed: the build of the copy and its catch-up at 100 to 100,000 pending changes (catchup-large)
#   infer                       timed: what a tree model costs at query time (infer.py)
# Output: <label>/. Exit: 0 done, 2 usage or setup, 3 throttled (not valid), 4 a run failed.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"
OUT="${OUT:?OUT names the claim}"
SIZE='(10k|100k|1m|10m)'
[[ "$OUT" =~ ^(build|smoke|infer|data-agent|data-$SIZE|data-tpch-(sf0\.1|sf1)|shapes-$SIZE-t(1|4)-r[123]-[0-9]+of[0-9]+|tpch-(sf0\.1|sf1)-r[123]|agent-r[123]|catchup-(100k|1m|10m))$ ]] \
    || { echo "unknown claim OUT=$OUT" >&2; exit 2; }
sha256sum --quiet -c SHA256SUMS || { echo "the kit differs from SHA256SUMS" >&2; exit 2; }
O="$HERE/$OUT"
mkdir -p "$O"
[ ! -e "$O/done" ] || { echo "refused: $O already holds a run" >&2; exit 2; }
rm -f -- "$O"/*.jsonl "$O/INVALID.txt"
T="$HERE/target"
BIN="$T/release/route-calibration"
CATCHUP="$T/release/catchup-large"
B="$HERE/src/bench/route-calibration/regret"
rows_of() { case "$1" in 10k) echo 10000 ;; 100k) echo 100000 ;; 1m) echo 1000000 ;; 10m) echo 10000000 ;; esac; }
printf 'commit %s\nlabel %s\nstarted %s\nnproc %s\n' "$(cat COMMIT)" "$OUT" "$(date -Is)" "$(nproc)" >"$O/env.txt"
finish() { date -Is >"$O/done"; exit 0; }
py() { uv run --no-project python -I -B "$@"; }
pyduck() { uv run --no-project --with duckdb==2.0.1 python -I -B "$@"; }

if [ "$OUT" = build ]; then
    # rustup picks the toolchain from the working directory: cargo runs inside src/
    (cd src && cargo build -j "$(nproc)" --release --locked --manifest-path bench/route-calibration/Cargo.toml --target-dir "$T") >"$O/cargo.log" 2>&1 \
        || { tail -n 30 "$O/cargo.log" >&2; exit 4; }
    (cd src && cargo --version && rustc --version) >"$O/versions.txt"
    finish
fi
[ -x "$BIN" ] && [ -x "$CATCHUP" ] || { echo "run the claim build first" >&2; exit 2; }
WORK="$HERE/work/$OUT"
rm -rf -- "$WORK"
mkdir -p "$WORK"
trap 'rm -rf -- "$WORK"' EXIT
trap 'exit 143' INT TERM
export SQLITE_TMPDIR="$WORK"

# data_<what> <folder>: make a fixture in the folder
data_size() { "$BIN" shapes-list "$2" >"$1/statements.tsv"; "$BIN" shapes-make "$1/m.db" "$2"; py "$B/stats.py" "$1/m.db" "$1/stats.json"; }
data_tpch() {
    # dates as TEXT: a DATE column keeps 16 of the queries from the copy (amendment of 2027-01-02)
    pyduck src/bench/duckdb-rebuild/make_fixture.py "$1" 1000 "${2#sf}" TEXT
    pyduck "$B/tpch.py" "$1/tpch-$2.db" "$1/statements.tsv"
    : >"$1/empty.sql"
    "$BIN" shapes-load "$1/tpch-$2.db" "$1/empty.sql"
    rm -f -- "$1"/memories-*.db
    py "$B/stats.py" "$1/tpch-$2.db" "$1/stats.json"
}
data_agent() {
    py "$B/agent.py" src/bench/agent-tasks "$1"
    for s in "$1"/*.setup.sql; do
        name="${s%.setup.sql}"
        "$BIN" shapes-load "$name.db" "$s"
        py "$B/stats.py" "$name.db" "$name.stats.json"
    done
}
# run_agent <data-folder> <rep> <out.jsonl>, on a disposable copy
run_agent() {
    cp "$1"/* "$WORK/"
    for t in "$WORK"/*.tsv; do
        name="${t%.tsv}"
        "$BIN" shapes "$name.db" 0 0/1 4 "$2" "$3" "$t"
    done
}
scored() { grep -c '"eligible"' "$1" || true; }

if [ "$OUT" = smoke ]; then
    mkdir -p "$WORK/size" "$WORK/tpch" "$WORK/agent" "$WORK/c" "$WORK/infer"
    data_size "$WORK/size" 2000
    "$BIN" shapes "$WORK/size/m.db" 2000 0/1 4 1 "$O/shapes.jsonl"
    data_agent "$WORK/agent"
    mkdir -p "$O/data-agent"
    cp "$WORK"/agent/*.stats.json "$O/data-agent/"
    for t in "$WORK"/agent/*.tsv; do "$BIN" shapes "${t%.tsv}.db" 0 0/1 4 1 "$O/agent.jsonl" "$t"; done
    data_tpch "$WORK/tpch" sf0.1
    mkdir -p "$O/data-tpch-sf0.1"
    cp "$WORK/tpch/stats.json" "$O/data-tpch-sf0.1/"
    "$BIN" shapes "$WORK/tpch/tpch-sf0.1.db" 0 0/1 4 1 "$O/tpch.jsonl" "$WORK/tpch/statements.tsv"
    "$CATCHUP" "$WORK/c" 20000 both "$O/catchup.jsonl" 1 100,1000 4
    cp "$WORK/size/stats.json" "$O/stats.json"
    for f in shapes agent tpch; do
        echo "SCORE $f lines=$(wc -l <"$O/$f.jsonl") scored=$(scored "$O/$f.jsonl")"
        [ "$(scored "$O/$f.jsonl")" -gt 0 ] || { echo "no scored statement in $f" >&2; exit 4; }
    done
    finish
fi
if [[ "$OUT" == data-* ]]; then
    D="$HERE/data/${OUT#data-}"
    rm -rf -- "$D"
    mkdir -p "$D"
    case "$OUT" in
        data-agent) data_agent "$D" ;;
        data-tpch-*) data_tpch "$D" "${OUT#data-tpch-}" ;;
        *) data_size "$D" "$(rows_of "${OUT#data-}")" ;;
    esac
    cp "$D"/*stats.json "$D"/*.tsv "$O/" 2>/dev/null || true
    ls -l "$D" | tee "$O/files.txt"
    finish
fi

# the timed claims
[ -n "${HUMEMOPS_RUN_SAMPLES:-}" ] && [ -e "$HUMEMOPS_RUN_SAMPLES" ] || { echo "refused: a timed run needs HUMEMOPS_RUN_SAMPLES" >&2; exit 2; }
throttle_ms() {
    local v
    v="$(tail -n 1 "$HUMEMOPS_RUN_SAMPLES" | grep -o '"throttle_ms": *[0-9][0-9]*' | grep -o '[0-9][0-9]*$')" \
        || { echo "cannot read throttle_ms from $HUMEMOPS_RUN_SAMPLES" >&2; return 2; }
    printf '%s\n' "$v"
}
before="$(throttle_ms)"
t0="$(date +%s%3N)"
IFS=- read -r kind a b c d <<<"$OUT"
case "$kind" in
    shapes)
        [ -e "$HERE/data-$a/done" ] || { echo "run the claim data-$a first" >&2; exit 2; }
        cp "$HERE/data/$a"/m.db* "$WORK/"
        "$BIN" shapes "$WORK/m.db" "$(rows_of "$a")" "${d%of*}/${d#*of}" "${b#t}" "${c#r}" "$O/shapes.jsonl" | tee "$O/run.log"
        [ "$(scored "$O/shapes.jsonl")" -gt 0 ] || { echo "no scored statement" >&2; exit 4; }
        ;;
    tpch)
        [ -e "$HERE/data-tpch-$a/done" ] || { echo "run the claim data-tpch-$a first" >&2; exit 2; }
        cp "$HERE/data/tpch-$a"/* "$WORK/"
        "$BIN" shapes "$WORK/tpch-$a.db" 0 0/1 4 "${b#r}" "$O/tpch.jsonl" "$WORK/statements.tsv" | tee "$O/run.log"
        [ "$(scored "$O/tpch.jsonl")" -gt 0 ] || { echo "no scored statement" >&2; exit 4; }
        ;;
    agent)
        [ -e "$HERE/data-agent/done" ] || { echo "run the claim data-agent first" >&2; exit 2; }
        run_agent "$HERE/data/agent" "${a#r}" "$O/agent.jsonl" | tee "$O/run.log"
        [ "$(scored "$O/agent.jsonl")" -gt 0 ] || { echo "no scored statement" >&2; exit 4; }
        ;;
    catchup)
        "$CATCHUP" "$WORK" "$(rows_of "$a")" both "$O/catchup.jsonl" 3 100,1000,10000,100000 4 | tee "$O/run.log"
        ;;
    infer)
        # plain x86-64, no AVX: what a model may assume where HumemDB runs
        # from src/, where rust-toolchain.toml says which rustc: a host may have no default toolchain
        (cd src && py "$B/infer.py" "$WORK" "$O/infer.jsonl") | tee "$O/run.log"
        ;;
esac
t1="$(date +%s%3N)"
after="$(throttle_ms)"
max="${HUMEMOPS_THROTTLE_MAX_PCT:-5}"
pct="$(awk -v a="$after" -v b="$before" -v w="$((t1 - t0))" 'BEGIN { printf "%.3f", (a - b) * 100 / w }')"
echo "throttled_pct $pct max $max" | tee -a "$O/env.txt"
if awk -v p="$pct" -v m="$max" 'BEGIN { exit !(p > m) }'; then
    echo "INVALID: throttled" | tee "$O/INVALID.txt" >&2
    exit 3
fi
finish
