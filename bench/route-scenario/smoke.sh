#!/usr/bin/env bash
# Untimed smoke of the scenario harness: both traces at a small size, all three arms, and the summary. It fails when an arm
# prints no heavy read for a model, when the arms did not replay the same trace, or when an answer differs from SQLite's.
# Not a result: nothing it prints is a time to quote. Usage: smoke.sh <work-folder> [rows]
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
WORK="${1:?a work folder}"
ROWS="${2:-20000}"
mkdir -p "$WORK/smoke"; rm -f "$WORK"/smoke/states-*.jsonl
BIN="${ROUTE_SCENARIO_BIN:-}"
PLAIN="${ROUTE_SCENARIO_PLAIN_BIN:-}"
# absolute, because the builds run in another folder
T="$(realpath -m "${CARGO_TARGET_DIR:-$HERE/target}")"
if [ -z "$BIN" ]; then
  (cd "$HERE" && cargo build --release --locked --target-dir "$T/analytics")
  BIN="$T/analytics/release/route-scenario"
fi
if [ -z "$PLAIN" ]; then
  (cd "$HERE" && cargo build --release --locked --no-default-features --target-dir "$T/plain")
  PLAIN="$T/plain/release/route-scenario"
fi
# each build refuses the arms of the other, so no arm can run on the wrong one
if "$BIN" tune 10 sqlite 1 "$WORK/smoke/run.db" "$WORK/smoke/refused.out" 2> /dev/null; then echo "smoke: the build with DuckDB ran the sqlite arm" >&2; exit 1; fi
if "$PLAIN" tune 10 router 1 "$WORK/smoke/run.db" "$WORK/smoke/refused.out" 2> /dev/null; then echo "smoke: the build without DuckDB ran the router arm" >&2; exit 1; fi
for trace in tune held series series400; do
  for arm in sqlite duckdb router; do
    exe="$BIN"; [ "$arm" != sqlite ] || exe="$PLAIN"
    "$exe" "$trace" "$ROWS" "$arm" 2 "$WORK/smoke/run.db" "$WORK/smoke/$trace-$arm.jsonl" > /dev/null
  done
done
for f in "$WORK"/smoke/*.jsonl; do
  classes="table_agg table_join table_intsum ts_hourly ts_series ts_hourly_wr ts_series_wr doc_total doc_avg graph_triangles graph_paths"
  # below 20,000 rows there is no ts_hourly (HOURLY_FROM_ROWS in main.rs)
  [ "$ROWS" -ge 20000 ] || classes="table_agg table_join table_intsum ts_series ts_series_wr doc_total doc_avg graph_triangles graph_paths"
  case "$f" in */series*) classes="series_bucket_one series_bucket_one_wr series_bucket_many series_bucket_many_wr" ;; esac
  for class in $classes; do
    grep -q "\"k\":\"heavy\".*\"class\":\"$class\"" "$f" || { echo "smoke: no scored read of $class in $f" >&2; exit 1; }
  done
  case "$f" in */*-duckdb.jsonl)
    bad=$(grep '"k":"heavy"' "$f" | grep '"avail":false' | grep -v '_wr"' | head -1 | cut -c1-400 || true)
    [ -z "$bad" ] || { echo "smoke: a read the copy should hold ran on SQLite: $bad" >&2; exit 1; } ;;
  esac
  # every write of a run is counted under the state of the copy it found (#783): a run without writes in its state is no smoke
  case "$f" in */*-sqlite.jsonl) st=none ;; *) st=present ;; esac
  grep -q "\"k\":\"write_state\".*\"state\":\"$st\",\"burst\":false,\"n\":[1-9]" "$f" || { echo "smoke: no steady write in the state $st in $f" >&2; exit 1; }
  # a `series` trace has its first small read at 1,000 points, so below 10,000 rows it may have none; `tune` and `held`
  # must have them at every size
  reads=1
  case "$f" in */series*) [ "$ROWS" -ge 10000 ] || reads=0 ;; esac
  [ "$reads" = 0 ] || grep -q "\"k\":\"read_state\".*\"state\":\"$st\",\"class\":\"all\",\"n\":[1-9]" "$f" || { echo "smoke: no small read in the state $st in $f" >&2; exit 1; }
  grep -q '"k":"done".*"heavy_reads":[1-9]' "$f" || { echo "smoke: $f did not finish" >&2; exit 1; }
done
uv run --no-project python -I -B "$HERE/summarize.py" "$WORK/smoke" --threads 2 --strict | tee "$WORK/smoke/summary.md"
# the give-up of the copy comes only after four unused background starts, which the 20,000-row runs never reach: with `SMOKE_STATES=1`
# (the claim `smoke-states`) series400 runs at 1,000,000 rows and the states without a copy and with one must hold steady writes, or this fails.
# The give-up is only reported: on a host where a read uses the copy in time, the copy stays, and that is right.
if [ "${SMOKE_STATES:-0}" = 1 ]; then
  for arm in sqlite router; do
    exe="$BIN"; [ "$arm" != sqlite ] || exe="$PLAIN"
    "$exe" series400 1000000 "$arm" 2 "$WORK/smoke/run.db" "$WORK/smoke/states-$arm.jsonl" > /dev/null
  done
  need() { grep -q "\"k\":\"write_state\".*\"state\":\"$2\",\"burst\":false,\"n\":[1-9]" "$1" || { echo "smoke-states: no steady write in the state $2 in $1" >&2; exit 1; }; }
  need "$WORK/smoke/states-sqlite.jsonl" none
  need "$WORK/smoke/states-router.jsonl" present
  if (need "$WORK/smoke/states-router.jsonl" given_up) 2>/dev/null; then up="given up"; else up="never given up on this host (that state is NOT covered by this run)"; fi
  grep -h '"k":"copy_state"' "$WORK/smoke/states-router.jsonl" | cut -c1-400
  echo "SMOKE-STATES ok: none and present hold steady writes; the copy was: $up"
fi
echo "SMOKE ok: scored reads for every model and arm, the same trace in all arms"
