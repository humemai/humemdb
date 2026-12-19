#!/usr/bin/env bash
# The cost of the engine choice on a small lookup (humemai/humemdb#616), one claim per run. The Worker starts it as `bash ./run_ab.sh` with OUT=<claim>:
#   build          cargo build --release --locked of src/bench/route-lookup with 10 jobs (untimed)
#   smoke          20,000 rows, pending 0 and 1,000, 1 and 2 threads, one repetition; every arm must show scored rows (untimed, not a result)
#   lookup-<size>  a timed claim, size 1m or 10m: pending 0, 1,000, 10,000; 1 and 4 reader threads; 3 repetitions each from a fresh copy
# A timed claim needs the heat check of the Worker ($HUMEMOPS_RUN_SAMPLES, `throttle_ms`, cumulative): an attempt counts when the throttled time is at most 1% of its wall time;
# the first attempt that passes counts, at most three, exit 3 when none passes.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
OUT="${OUT:?OUT names the claim}"
[ -s COMMIT ] || { echo "no COMMIT file: this folder was not made by make-kit.sh, and a claim never runs on a source nobody can name" >&2; exit 2; }
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
sha256sum --quiet -c SHA256SUMS || { echo "the files differ from SHA256SUMS: rebuild the folder, never edit it" >&2; exit 2; }
set -a; . ./config.env; set +a
[[ "$OUT" =~ ^[A-Za-z0-9._-]+$ ]] || { echo "OUT is not a plain claim name" >&2; exit 2; }
mkdir -p "$OUT" "$LOOKUP_ROOT" "$LOOKUP_ROOT/work"
echo "COMMIT $(cat COMMIT) (the commit of humemai/humemdb that src/ is a git archive of)"
BIN="$LOOKUP_ROOT/target/release/route-lookup"
need_bin() { [ -x "$BIN" ] || { echo "run the claim build first" >&2; exit 2; }; }
check_rows() { # file, levels, threads (comma separated)
  local f="$1" levels="$2" threads="$3" lv th arm
  grep -q '"kind":"done"' "$f" || { echo "$f did not finish" >&2; return 1; }
  for lv in ${levels//,/ }; do
    for th in ${threads//,/ }; do
      for arm in routed_first sqlite routed routed_long sqlite_inline routed_inline routed_inline_long; do
        grep "\"kind\":\"$arm\"" "$f" | grep -q "\"pending\":$lv,\"threads\":$th,.*\"p50_ns\":[1-9]" || { echo "$f has no scored $arm at $lv pending, $th threads" >&2; return 1; }
      done
    done
  done
}
case "$OUT" in
  build)
    (cd src && cargo build -j 10 --release --locked --manifest-path bench/route-lookup/Cargo.toml --target-dir "$LOOKUP_ROOT/target") > "$OUT/cargo.log" 2>&1
    (cd src && cargo --version && rustc --version) > "$OUT/versions.txt"
    exit 0 ;;
  smoke)
    need_bin
    W="$LOOKUP_ROOT/work/smoke"; rm -rf -- "$W"; mkdir -p "$W"
    "$BIN" "$W" 20000 "$OUT/smoke.jsonl" 1 0,1000 1,2 2>&1 | tee "$OUT/smoke.log" | cut -c1-300
    rm -rf -- "$W"
    check_rows "$OUT/smoke.jsonl" "0,1000" "1,2"
    uv run --no-project python -I -B src/bench/route-lookup/summarize.py "$OUT/smoke.jsonl" > "$OUT/summary.md"
    echo "SMOKE ok: scored lookups on every arm" | tee "$OUT/smoke.txt"
    exit 0 ;;
esac
[[ "$OUT" =~ ^lookup-(1m|10m)$ ]] || { echo "unknown claim OUT=$OUT" >&2; exit 2; }
SIZE="${BASH_REMATCH[1]}"
ROWS=1000000; MIN_FREE="$LOOKUP_MIN_FREE_GIB_1M"
if [ "$SIZE" = 10m ]; then ROWS=10000000; MIN_FREE="$LOOKUP_MIN_FREE_GIB_10M"; fi
[ -n "${HUMEMOPS_RUN_SAMPLES:-}" ] || { echo "the Worker did not give HUMEMOPS_RUN_SAMPLES (a timed claim never starts without a heat check)" >&2; exit 2; }
need_bin
free_gib=$(df -BG --output=avail "$LOOKUP_ROOT" | tail -1 | tr -dc 0-9)
[ "$free_gib" -ge "$MIN_FREE" ] || { echo "only $free_gib GiB free in $LOOKUP_ROOT, $MIN_FREE needed" >&2; exit 2; }
WORKDIR="$LOOKUP_ROOT/work/$OUT"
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
  "$BIN" "$WORKDIR" "$ROWS" "$A/$OUT.jsonl" "$LOOKUP_REPS" "$LOOKUP_LEVELS" "$LOOKUP_THREADS" 2>&1 | tee "$A/run.log" | cut -c1-300
  t1=$(date +%s%N); after="$(throttle)" || exit 2
  rm -rf -- "$WORKDIR"
  check_rows "$A/$OUT.jsonl" "$LOOKUP_LEVELS" "$LOOKUP_THREADS" || { echo "attempt $ATT has no scored rows: not a result" >&2; exit 1; }
  share=$(awk -v b="$before" -v a="$after" -v s="$t0" -v e="$t1" 'BEGIN { w = (e - s) / 1e6; printf "%d", (w > 0 ? (a - b) / w * 100000 : 0) }')
  printf '%s\tattempt=%s\tstart_ns=%s\tend_ns=%s\tthrottle_before=%s\tthrottle_after=%s\tshare_per_1e5=%s\n' "$OUT" "$ATT" "$t0" "$t1" "$before" "$after" "$share" >> "$OUT/heat.tsv"
  if [ "$share" -le 1000 ]; then counted="$ATT"; break; fi
done
if [ -z "$counted" ]; then
  echo "$OUT not decided because of heat (throttled above 1% in all three attempts)" | tee "$OUT/ATTEMPT-COUNTS"; exit 3
fi
cp "$OUT/attempt-$counted/$OUT.jsonl" "$OUT/$OUT.jsonl"
uv run --no-project python -I -B src/bench/route-lookup/summarize.py "$OUT/$OUT.jsonl" > "$OUT/summary.md"
echo "$OUT counts attempt $counted" | tee "$OUT/ATTEMPT-COUNTS"
