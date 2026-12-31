#!/usr/bin/env bash
# The calibration of the automatic engine choice (humemai/humemdb#616), one claim per run: `OUT=<label> bash ./run_ab.sh` in the kit folder.
#   build                          untimed: the two programs, route-calibration and route-cost, from src/
#   smoke                          untimed: 2,000 rows, every group, one repetition, and route-cost on 20,000 rows. Never a result
#   data-<size>                    untimed: the fixture and its DuckDB copy, kept in data/<size>/. size: 10k, 100k, 1m, 10m
#   cells-<size>-t<1|2|4>-<group>  timed: every read of the group, 3 processes, DuckDB on that many threads. group: point, agg, joinwin, held, all (the small sizes, whose groups take seconds)
#   choice                         timed: what the choice costs on a large read (route-cost, sections large and choice, 1,000,000 rows)
# Output: <label>/. Exit: 0 done, 2 usage or setup, 3 throttled (not valid), 4 a run failed.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"
# shellcheck source=config.env
. "$HERE/config.env"
# set in config.env
: "${K_REPS:?}" "${K_GROUPS:?}" "${K_READS_point:?}" "${K_READS_agg:?}" "${K_READS_joinwin:?}" "${K_READS_held:?}"
OUT="${OUT:?OUT names the claim}"
[[ "$OUT" =~ ^(build|smoke|choice|data-(10k|100k|1m|10m)|cells-(10k|100k|1m|10m)-t(1|2|4)-(point|agg|joinwin|held|all))$ ]] || { echo "unknown claim OUT=$OUT" >&2; exit 2; }
sha256sum --quiet -c SHA256SUMS || { echo "the kit differs from SHA256SUMS" >&2; exit 2; }
O="$HERE/$OUT"
mkdir -p "$O"
[ ! -e "$O/done" ] || { echo "refused: $O already holds a run" >&2; exit 2; }
# a run that was stopped and starts again begins empty
rm -f -- "$O/cells.jsonl" "$O/large.jsonl" "$O/INVALID.txt"
T="$HERE/target"
BIN="$T/release/route-calibration"
COST="$T/release/route-cost"
SUM="src/bench/route-calibration/summarize.py"
COSTSUM="src/bench/route-cost/summarize.py"
rows_of() { case "$1" in 10k) echo 10000 ;; 100k) echo 100000 ;; 1m) echo 1000000 ;; 10m) echo 10000000 ;; esac; }
need_bin() { [ -x "$BIN" ] && [ -x "$COST" ] || { echo "run the claim build first" >&2; exit 2; }; }
printf 'commit %s\nlabel %s\nstarted %s\nnproc %s\n' "$(cat COMMIT)" "$OUT" "$(date -Is)" "$(nproc)" >"$O/env.txt"
finish() { date -Is >"$O/done"; exit 0; }

if [ "$OUT" = build ]; then
    for m in route-calibration route-cost; do
        bin=(); [ "$m" != route-calibration ] || bin=(--bin route-calibration)
        # rustup picks the toolchain from the working directory: cargo runs inside src/
        (cd src && cargo build -j 8 --release --locked --manifest-path "bench/$m/Cargo.toml" "${bin[@]}" --target-dir "$T") >"$O/cargo-$m.log" 2>&1 \
            || { tail -n 30 "$O/cargo-$m.log" >&2; exit 4; }
    done
    (cd src && cargo --version && rustc --version) >"$O/versions.txt"
    finish
fi
need_bin
WORK="$HERE/work/$OUT"
rm -rf -- "$WORK"
mkdir -p "$WORK"
trap 'rm -rf -- "$WORK"' EXIT
trap 'exit 143' INT TERM
export SQLITE_TMPDIR="$WORK"

if [ "$OUT" = smoke ]; then
    "$BIN" make "$WORK/m.db" 2000
    for g in $K_GROUPS; do
        "$BIN" run "$WORK/m.db" 2000 "$g" 2 1 "$O/cells.jsonl" 2>&1 | tee -a "$O/run.log" | cut -c1-300
    done
    want=$((K_READS_point + K_READS_agg + K_READS_joinwin + K_READS_held))
    [ "$(wc -l <"$O/cells.jsonl")" = "$want" ] || { echo "not $want scored reads" >&2; exit 4; }
    uv run --no-project python -I -B "$SUM" "smoke=$O" >"$O/summary.md"
    mkdir -p "$WORK/cost"
    "$COST" "$WORK/cost" 20000 "$O/large.jsonl" 1 large,choice 0,1000 3,3,3 >"$O/cost.log" 2>&1 || { tail -n 20 "$O/cost.log" >&2; exit 4; }
    uv run --no-project python -I -B "$COSTSUM" --check large,choice --pending 0,1000 "$O/large.jsonl"
    echo "SMOKE ok: $want scored reads with equal answers, $(grep -c '"eligible":true' "$O/cells.jsonl") of them answered by the copy too"
    grep '"eligible":false' "$O/cells.jsonl" | grep -o '"query":"[^"]*"\|"duckdb_reason":".*' | cut -c1-200 || true
    finish
fi
if [[ "$OUT" == data-* ]]; then
    size="${OUT#data-}"
    D="$HERE/data/$size"
    rm -rf -- "$D"
    mkdir -p "$D"
    "$BIN" make "$D/m.db" "$(rows_of "$size")"
    ls -l "$D" | tee "$O/files.txt"
    finish
fi

# the timed claims
[ -n "${HUMEMOPS_RUN_SAMPLES:-}" ] && [ -e "$HUMEMOPS_RUN_SAMPLES" ] || { echo "refused: a timed run needs HUMEMOPS_RUN_SAMPLES" >&2; exit 2; }
# a claim without a reading of the throttle counter is not a result
throttle_ms() {
    local v
    v="$(tail -n 1 "$HUMEMOPS_RUN_SAMPLES" | grep -o '"throttle_ms": *[0-9][0-9]*' | grep -o '[0-9][0-9]*$')" \
        || { echo "cannot read throttle_ms from $HUMEMOPS_RUN_SAMPLES" >&2; return 2; }
    printf '%s\n' "$v"
}
before="$(throttle_ms)"
t0="$(date +%s%3N)"
if [ "$OUT" = choice ]; then
    "$COST" "$WORK" 1000000 "$O/large.jsonl" "$K_REPS" large,choice 0,10000 200,40,10 >"$O/run.log" 2>&1 || { tail -n 20 "$O/run.log" >&2; exit 4; }
    uv run --no-project python -I -B "$COSTSUM" --check large,choice --pending 0,10000 "$O/large.jsonl" || exit 4
    uv run --no-project python -I -B "$COSTSUM" "$O/large.jsonl" >"$O/summary.md"
    cat "$O/summary.md"
else
    IFS=- read -r _ size t group <<<"$OUT"
    [ -e "$HERE/data-$size/done" ] || { echo "run the claim data-$size first" >&2; exit 2; }
    cp "$HERE/data/$size"/m.db* "$WORK/"
    for rep in $(seq 1 "$K_REPS"); do
        "$BIN" run "$WORK/m.db" "$(rows_of "$size")" "$group" "${t#t}" "$rep" "$O/cells.jsonl" >>"$O/run.log" 2>&1 || { tail -n 20 "$O/run.log" >&2; exit 4; }
    done
    if [ "$group" = all ]; then
        want=$(((K_READS_point + K_READS_agg + K_READS_joinwin + K_READS_held) * K_REPS))
    else
        reads="K_READS_$group"
        want=$((${!reads} * K_REPS))
    fi
    [ "$(wc -l <"$O/cells.jsonl")" = "$want" ] || { echo "not $want scored lines" >&2; exit 4; }
    echo "SCORE lines=$want"
fi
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
