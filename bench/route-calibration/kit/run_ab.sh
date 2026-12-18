#!/usr/bin/env bash
# The price of a large catch-up of the DuckDB copy (humemai/humemdb#688), one claim per run. The Worker starts it as `bash ./run_ab.sh` with OUT=<claim>:
#   build                          cargo build --release --locked of src/bench/route-calibration, the binary catchup-large (untimed)
#   smoke                          20,000 rows, pending 100 and 1,000, inserts, updates and a mix, one repetition; must show scored rows (untimed, not a result)
#   catchup-<size>-<op>            a timed claim. size: 1m, 10m; op: insert, update, mix (a third each of deletes, updates and inserts). Rebuild of the copy, then every pending level, CATCHUP_REPS times each from a fresh copy
# A timed claim needs the heat check of the Worker ($HUMEMOPS_RUN_SAMPLES, `throttle_ms`, cumulative): an attempt counts when the throttled time is at most 1% of its wall time;
# the first attempt that passes counts, at most three attempts, exit 3 when none passes. Each attempt keeps $OUT/attempt-N/; the counting one is copied to $OUT/<claim>.jsonl.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
OUT="${OUT:?OUT names the claim}"
[ -s COMMIT ] || { echo "no COMMIT file: this folder was not made by make-kit.sh, and a claim never runs on a source nobody can name" >&2; exit 2; }
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
sha256sum --quiet -c SHA256SUMS || { echo "the files differ from SHA256SUMS: rebuild the folder, never edit it" >&2; exit 2; }
set -a; . ./config.env; set +a
[[ "$OUT" =~ ^[A-Za-z0-9._-]+$ ]] || { echo "OUT is not a plain claim name" >&2; exit 2; }
mkdir -p "$OUT" "$CATCHUP_ROOT" "$CATCHUP_ROOT/work"
echo "COMMIT $(cat COMMIT) (the commit of humemai/humemdb that src/ is a git archive of)"
BIN="$CATCHUP_ROOT/target/release/catchup-large"
need_bin() { [ -x "$BIN" ] || { echo "run the claim build first" >&2; exit 2; }; }
# the smoke and every claim: the output must hold scored lines, or it is not a result
check_rows() { # file, ops (space separated), levels (comma separated)
  local f="$1" ops="$2" levels="$3" op lv
  grep -q '"kind":"done"' "$f" || { echo "$f did not finish" >&2; return 1; }
  grep -q '"kind":"rebuild".*"ns":[1-9]' "$f" || { echo "$f has no rebuild time" >&2; return 1; }
  grep -q '"kind":"writer_idle".*"writes":[1-9]' "$f" || { echo "$f has no idle writer time" >&2; return 1; }
  for k in writer_plain writer_logged lookup; do
    grep -q "\"kind\":\"$k\"" "$f" || { echo "$f has no $k line" >&2; return 1; }
  done
  for op in $ops; do
    for lv in ${levels//,/ }; do
      grep -q "\"kind\":\"catchup\".*\"op\":\"$op\",\"pending\":$lv,.*\"catchup_ns\":-\?[0-9]" "$f" || { echo "$f has no scored catch-up of $op at $lv pending" >&2; return 1; }
      grep "\"kind\":\"catchup\".*\"op\":\"$op\",\"pending\":$lv," "$f" | grep -q '"log_left":0' || { echo "$f: the log was not emptied after $op at $lv" >&2; return 1; }
      grep "\"kind\":\"catchup\".*\"op\":\"$op\",\"pending\":$lv," "$f" | grep -q '"writes":[1-9]' || { echo "$f: the writer made no write during $op at $lv" >&2; return 1; }
    done
  done
}
case "$OUT" in
  build)
    # rustup picks the toolchain from the working directory: cargo runs inside src/
    (cd src && cargo build --release --locked --manifest-path bench/route-calibration/Cargo.toml --bin catchup-large --target-dir "$CATCHUP_ROOT/target") > "$OUT/cargo.log" 2>&1
    (cd src && cargo --version && rustc --version) > "$OUT/versions.txt"
    exit 0 ;;
  smoke)
    need_bin
    W="$CATCHUP_ROOT/work/smoke"; rm -rf -- "$W"; mkdir -p "$W"
    "$BIN" "$W" 20000 both "$OUT/smoke.jsonl" 1 100,1000 "$CATCHUP_THREADS" 2>&1 | tee "$OUT/smoke.log" | cut -c1-300
    rm -rf -- "$W"
    uv run --no-project python -I -B src/bench/route-calibration/summarize_catchup.py "$OUT/smoke.jsonl" > "$OUT/summary.md"
    check_rows "$OUT/smoke.jsonl" "insert update mix" "100,1000"
    echo "SMOKE ok: scored catch-ups of inserts and updates, a rebuild, a writer line" | tee "$OUT/smoke.txt"
    exit 0 ;;
esac
[[ "$OUT" =~ ^catchup-(1m|10m)-(insert|update|mix)$ ]] || { echo "unknown claim OUT=$OUT" >&2; exit 2; }
SIZE="${BASH_REMATCH[1]}"; OP="${BASH_REMATCH[2]}"
ROWS=1000000; MIN_FREE="$CATCHUP_MIN_FREE_GIB_1M"
if [ "$SIZE" = 10m ]; then ROWS=10000000; MIN_FREE="$CATCHUP_MIN_FREE_GIB_10M"; fi
[ -n "${HUMEMOPS_RUN_SAMPLES:-}" ] || { echo "the Worker did not give HUMEMOPS_RUN_SAMPLES (a timed claim never starts without a heat check)" >&2; exit 2; }
need_bin
free_gib=$(df -BG --output=avail "$CATCHUP_ROOT" | tail -1 | tr -dc 0-9)
[ "$free_gib" -ge "$MIN_FREE" ] || { echo "only $free_gib GiB free in $CATCHUP_ROOT, $MIN_FREE needed" >&2; exit 2; }
WORKDIR="$CATCHUP_ROOT/work/$OUT"
# the trap removes this claim's own folder only (the name was checked above), on every exit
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
  rm -rf -- "$WORKDIR"; mkdir -p "$WORKDIR"
  before="$(throttle)" || exit 2; t0=$(date +%s%N)
  "$BIN" "$WORKDIR" "$ROWS" "$OP" "$A/$OUT.jsonl" "$CATCHUP_REPS" "$CATCHUP_LEVELS" "$CATCHUP_THREADS" 2>&1 | tee "$A/run.log" | cut -c1-300
  t1=$(date +%s%N); after="$(throttle)" || exit 2
  rm -rf -- "$WORKDIR"
  check_rows "$A/$OUT.jsonl" "$OP" "$CATCHUP_LEVELS" || { echo "attempt $ATT has no scored rows: not a result" >&2; exit 1; }
  # throttled share of the attempt's own wall time, in parts per 100,000 (1% = 1000)
  share=$(awk -v b="$before" -v a="$after" -v s="$t0" -v e="$t1" 'BEGIN { w = (e - s) / 1e6; printf "%d", (w > 0 ? (a - b) / w * 100000 : 0) }')
  printf '%s\tattempt=%s\tstart_ns=%s\tend_ns=%s\tthrottle_before=%s\tthrottle_after=%s\tshare_per_1e5=%s\n' "$OUT" "$ATT" "$t0" "$t1" "$before" "$after" "$share" >> "$OUT/heat.tsv"
  if [ "$share" -le 1000 ]; then counted="$ATT"; break; fi
done
if [ -z "$counted" ]; then
  echo "$OUT not decided because of heat (throttled above 1% in all three attempts)" | tee "$OUT/ATTEMPT-COUNTS"; exit 3
fi
cp "$OUT/attempt-$counted/$OUT.jsonl" "$OUT/$OUT.jsonl"
uv run --no-project python -I -B src/bench/route-calibration/summarize_catchup.py "$OUT/$OUT.jsonl" > "$OUT/summary.md"
echo "$OUT counts attempt $counted" | tee "$OUT/ATTEMPT-COUNTS"
