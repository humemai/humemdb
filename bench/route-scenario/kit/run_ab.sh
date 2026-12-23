#!/usr/bin/env bash
# The scenario study of the DuckDB path (humemai/humemdb#651), one claim per run. The Worker starts it as `bash ./run_ab.sh` with OUT=<claim>:
#   build                          cargo build --release --locked of src/bench/route-scenario twice: with DuckDB, and without it for the sqlite arm (untimed)
#   smoke                          20,000 rows, every trace and arm, one thread count; every model must print scored reads, no answer may differ (untimed, not a result)
#   <trace>-<size>-<arm>[-t<N>]-r<k>   a timed claim. trace: tune, held, series, series400; size: 1k, 10k, 100k, 1m, 10m; arm: sqlite (no thread suffix), duckdb or router (-t1, -t2 or -t4); run k: 1 to 3
#   smoke-states                   the smoke, then series400 at 1,000,000 rows: the states without a copy and with one must hold writes, the give-up is reported (untimed)
#   summary-r<k>                   the tables and verdicts of run k from the counted result files (untimed)
#   small-ops                      small reads and write transactions by state, the runs of each cell pooled, from all counted result files (untimed, humemdb#748)
# Every timed claim prints those rows for its own result and exits 1 when a state its arm needs has no rows: `none` for the sqlite arm,
# `present` and `running` (a build or a catch-up of the copy runs) for the router arm, for small reads and for write transactions.
# Heat rule (the amended rule of the calibration study, 2026-12-17): an attempt counts when the host's throttled time is at most 1% of its own wall time, read from
# $HUMEMOPS_RUN_SAMPLES (`throttle_ms`, cumulative); the first attempt that passes counts, at most three attempts, exit 3 when none passes. A timed claim without that file stops at once (exit 2).
# Each attempt keeps its folder $OUT/attempt-N/; the counting attempt's file is $OUT/<claim>.jsonl and a copy goes to $SCEN_ROOT/results/r<k>/.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
OUT="${OUT:?OUT names the claim}"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
sha256sum --quiet -c SHA256SUMS || { echo "the files differ from SHA256SUMS: rebuild the folder, never edit it" >&2; exit 2; }
set -a; . ./config.env; set +a
mkdir -p "$OUT" "$SCEN_ROOT" "$SCEN_ROOT/work"
# claims of this kit may run side by side: every claim owns its work folder and nothing else is shared while it runs
WORKDIR="$SCEN_ROOT/work/$OUT"
echo "COMMIT $(cat COMMIT) (the commit of humemai/humemdb that src/ is a git archive of)"
BIN="$SCEN_ROOT/target/release/route-scenario"
PLAIN="$SCEN_ROOT/target-plain/release/route-scenario"
need_bin() { [ -x "$BIN" ] && [ -x "$PLAIN" ] || { echo "run the claim build first" >&2; exit 2; }; }
case "$OUT" in
  build)
    # rustup picks the toolchain from the working directory: cargo runs inside src/
    (cd src && cargo build --release --locked --manifest-path bench/route-scenario/Cargo.toml --target-dir "$SCEN_ROOT/target") > "$OUT/cargo.log" 2>&1
    (cd src && cargo build --release --locked --no-default-features --manifest-path bench/route-scenario/Cargo.toml --target-dir "$SCEN_ROOT/target-plain") > "$OUT/cargo-plain.log" 2>&1
    (cd src && cargo --version && rustc --version) > "$OUT/versions.txt"
    exit 0 ;;
  smoke)
    need_bin
    ROUTE_SCENARIO_BIN="$BIN" ROUTE_SCENARIO_PLAIN_BIN="$PLAIN" bash src/bench/route-scenario/smoke.sh "$SCEN_ROOT/smoke-work" 20000 | tee "$OUT/smoke.txt"
    cp "$SCEN_ROOT/smoke-work/smoke/summary.md" "$OUT/summary.md"
    exit 0 ;;
  smoke-states)
    # untimed, about 6 minutes: series400 at 1,000,000 rows, sqlite and router arms; fails unless the states none and present each hold steady writes, and reports the give-up (humemdb#783)
    need_bin
    SMOKE_STATES=1 ROUTE_SCENARIO_BIN="$BIN" ROUTE_SCENARIO_PLAIN_BIN="$PLAIN" bash src/bench/route-scenario/smoke.sh "$SCEN_ROOT/smoke-states-work" 20000 | tee "$OUT/smoke.txt"
    exit 0 ;;
  summary-r[1-3])
    RUN="${OUT#summary-r}"
    [ -d "$SCEN_ROOT/results/r$RUN" ] || { echo "no counted result files of run $RUN" >&2; exit 2; }
    uv run --no-project python -I -B src/bench/route-scenario/summarize.py "$SCEN_ROOT/results/r$RUN" --threads 4 | tee "$OUT/summary.md"
    exit 0 ;;
  small-ops)
    uv run --no-project python -I -B src/bench/route-scenario/summarize.py --small-ops "$SCEN_ROOT/results" | tee "$OUT/small-ops.md"
    exit 0 ;;
esac
[[ "$OUT" =~ ^(tune|held|series|series400)-(1k|10k|100k|1m|10m)-(sqlite|duckdb|router)(-t(1|2|4))?-r([1-3])$ ]] || { echo "unknown claim OUT=$OUT" >&2; exit 2; }
TRACE="${BASH_REMATCH[1]}"; SIZE="${BASH_REMATCH[2]}"; ARM="${BASH_REMATCH[3]}"; THREADS="${BASH_REMATCH[5]:-}"; RUN="${BASH_REMATCH[6]}"
if [ "$ARM" = sqlite ]; then
  [ -z "$THREADS" ] || { echo "the sqlite arm has no thread count" >&2; exit 2; }
  THREADS=1; BIN="$PLAIN"
else
  [ -n "$THREADS" ] || { echo "the $ARM arm needs -t1, -t2 or -t4" >&2; exit 2; }
fi
{ [[ "$TRACE" != series* ]] || [ "$THREADS" = 4 ] || [ "$ARM" = sqlite ]; } || { echo "the series trace runs at 4 threads only" >&2; exit 2; }
{ [ "$TRACE" = tune ] || [ "$ARM" = sqlite ] || [ "$THREADS" = 4 ]; } || { echo "thread counts other than 4 are claims of the tune trace only" >&2; exit 2; }
case "$SIZE" in 1k) ROWS=1000 ;; 10k) ROWS=10000 ;; 100k) ROWS=100000 ;; 1m) ROWS=1000000 ;; 10m) ROWS=10000000 ;; esac
[ -n "${HUMEMOPS_RUN_SAMPLES:-}" ] || { echo "the Worker did not give HUMEMOPS_RUN_SAMPLES (a timed claim never starts without a heat check)" >&2; exit 2; }
need_bin
[[ "$OUT" =~ ^[A-Za-z0-9._-]+$ ]] || { echo "OUT is not a plain claim name" >&2; exit 2; }
free_gib=$(df -BG --output=avail "$SCEN_ROOT" | tail -1 | tr -dc 0-9)
MIN_FREE="$SCEN_MIN_FREE_GIB_10M"; [ "$SIZE" = 10m ] || MIN_FREE="$SCEN_MIN_FREE_GIB_1M"
[ "$free_gib" -ge "$MIN_FREE" ] || { echo "only $free_gib GiB free in $SCEN_ROOT, $MIN_FREE needed (room for the claims of this size that may run side by side, README "Side by side")" >&2; exit 2; }
CLAIM="${OUT%-r$RUN}"
# the trap removes this claim's own folder only (the name was checked above), on every exit
mkdir -p "$WORKDIR"
trap 'rm -rf -- "$WORKDIR"' EXIT
throttle() {
  local v
  v=$(tail -n 1 "$HUMEMOPS_RUN_SAMPLES" 2>/dev/null | grep -o '"throttle_ms": *[0-9]*' | grep -o '[0-9]*$') || true
  [ -n "$v" ] || { echo "cannot read throttle_ms from $HUMEMOPS_RUN_SAMPLES: no heat check, no timed claim" >&2; return 1; }
  printf '%s\n' "$v"
}
counted=""
for ATT in 1 2 3; do
  A="$OUT/attempt-$ATT"; mkdir -p "$A"
  before="$(throttle)" || exit 2; t0=$(date +%s%N)
  "$BIN" "$TRACE" "$ROWS" "$ARM" "$THREADS" "$WORKDIR/run.db" "$A/$CLAIM.jsonl" 2>&1 | tee "$A/run.log" | cut -c1-300
  t1=$(date +%s%N); after="$(throttle)" || exit 2
  rm -rf -- "$WORKDIR"; mkdir -p "$WORKDIR"
  grep -q '"k":"done".*"heavy_reads":[1-9]' "$A/$CLAIM.jsonl" || { echo "attempt $ATT has no scored reads: not a result" >&2; exit 1; }
  # throttled share of the attempt's own wall time, in parts per 100,000 (1% = 1000)
  share=$(awk -v b="$before" -v a="$after" -v s="$t0" -v e="$t1" 'BEGIN { w = (e - s) / 1e6; printf "%d", (w > 0 ? (a - b) / w * 100000 : 0) }')
  printf '%s\tattempt=%s\tstart_ns=%s\tend_ns=%s\tthrottle_before=%s\tthrottle_after=%s\tshare_per_1e5=%s\n' "$CLAIM" "$ATT" "$t0" "$t1" "$before" "$after" "$share" >> "$OUT/heat.tsv"
  if [ "$share" -le 1000 ]; then counted="$ATT"; break; fi
done
if [ -z "$counted" ]; then
  echo "$CLAIM not decided because of heat (throttled above 1% in all three attempts)" | tee "$OUT/ATTEMPT-COUNTS"; exit 3
fi
cp "$OUT/attempt-$counted/$CLAIM.jsonl" "$OUT/$CLAIM.jsonl"
mkdir -p "$SCEN_ROOT/results/r$RUN"
cp "$OUT/$CLAIM.jsonl" "$SCEN_ROOT/results/r$RUN/$CLAIM.jsonl"
echo "$CLAIM counts attempt $counted" | tee "$OUT/ATTEMPT-COUNTS"
# the last step, so that the counted result is kept whatever it says: the exit code is the claim's when a state has no rows
uv run --no-project python -I -B src/bench/route-scenario/summarize.py --small-ops "$OUT/$CLAIM.jsonl" | tee "$OUT/small-ops.md"
