#!/usr/bin/env bash
# The first box of humemai/humemdb#695: the parts of a read answered from the DuckDB copy, timed apart. One claim per run; the
# Worker starts it as `bash ./run_ab.sh` with OUT=<claim>:
#   build   cargo build --release --locked of src/bench/sync-parts with 10 jobs (untimed)
#   smoke   20,000 rows, 0 and 1,000 changes pending, 40 calls, one repetition; every part must have rows (untimed, not a result)
#   1m      timed: 1,000,000 rows, 0 and 10,000 changes pending, 3 repetitions of 300 calls
#   10m     timed: 10,000,000 rows, the same arms
# A timed claim needs the heat check of the Worker ($HUMEMOPS_RUN_SAMPLES, `throttle_ms`, cumulative): an attempt counts when the
# throttled time is at most 1% of its wall time; the first attempt that passes counts, at most three, exit 3 when none passes.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
OUT="${OUT:?OUT names the claim}"
[ -s COMMIT ] || { echo "no COMMIT file: this folder was not made by make-kit.sh, and a claim never runs on a source nobody can name" >&2; exit 2; }
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
sha256sum --quiet -c SHA256SUMS || { echo "the files differ from SHA256SUMS: rebuild the folder, never edit it" >&2; exit 2; }
set -a; . ./config.env; set +a
[[ "$OUT" =~ ^[A-Za-z0-9._-]+$ ]] || { echo "OUT is not a plain claim name" >&2; exit 2; }
mkdir -p "$OUT" "$PARTS_ROOT" "$PARTS_ROOT/work"
echo "COMMIT $(cat COMMIT) (the commit of humemai/humemdb that src/ is a git archive of)"
BIN="$PARTS_ROOT/target/release/sync-parts"
SUMMARIZE=src/bench/sync-parts/summarize.py
summarize() { uv run --no-project python -I -B "$SUMMARIZE" "$@"; }
case "$OUT" in
  build)
    (cd src && cargo build -j 10 --release --locked --manifest-path bench/sync-parts/Cargo.toml --target-dir "$PARTS_ROOT/target") > "$OUT/cargo.log" 2>&1
    (cd src && cargo --version && rustc --version) > "$OUT/versions.txt"
    exit 0 ;;
  smoke)
    [ -x "$BIN" ] || { echo "run the claim build first" >&2; exit 2; }
    W="$PARTS_ROOT/work/smoke"; rm -rf -- "$W"; mkdir -p "$W"
    "$BIN" "$W" "$PARTS_SMOKE_ROWS" "$OUT/smoke.jsonl" 1 "$PARTS_SMOKE_PENDING" "$PARTS_SMOKE_CALLS" 2>&1 | tee "$OUT/smoke.log" | cut -c1-300
    rm -rf -- "$W"
    summarize --check "$PARTS_SMOKE_PENDING" "$OUT/smoke.jsonl"
    summarize "$OUT/smoke.jsonl" > "$OUT/summary.md"
    echo "SMOKE ok: every part has rows on every arm (the numbers are not a result)" | tee "$OUT/smoke.txt"
    exit 0 ;;
  1m)  ROWS=1000000;  NEED="$PARTS_MIN_FREE_GIB_1M" ;;
  10m) ROWS=10000000; NEED="$PARTS_MIN_FREE_GIB_10M" ;;
  *) echo "unknown claim OUT=$OUT" >&2; exit 2 ;;
esac
[ -n "${HUMEMOPS_RUN_SAMPLES:-}" ] || { echo "the Worker did not give HUMEMOPS_RUN_SAMPLES (a timed claim never starts without a heat check)" >&2; exit 2; }
[ -x "$BIN" ] || { echo "run the claim build first" >&2; exit 2; }
free_gib=$(df -BG --output=avail "$PARTS_ROOT" | tail -1 | tr -dc 0-9)
[ "$free_gib" -ge "$NEED" ] || { echo "only $free_gib GiB free in $PARTS_ROOT, $NEED needed" >&2; exit 2; }
WORKDIR="$PARTS_ROOT/work/$OUT"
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
  "$BIN" "$WORKDIR" "$ROWS" "$A/$OUT.jsonl" "$PARTS_REPS" "$PARTS_PENDING" "$PARTS_CALLS" 2>&1 | tee "$A/run.log" | cut -c1-300
  t1=$(date +%s%N); after="$(throttle)" || exit 2
  rm -rf -- "$WORKDIR"
  summarize --check "$PARTS_PENDING" "$A/$OUT.jsonl" || { echo "attempt $ATT has missing parts or a rebuild: not a result" >&2; exit 1; }
  share=$(awk -v b="$before" -v a="$after" -v s="$t0" -v e="$t1" 'BEGIN { w = (e - s) / 1e6; printf "%d", (w > 0 ? (a - b) / w * 100000 : 0) }')
  printf '%s\tattempt=%s\tstart_ns=%s\tend_ns=%s\tthrottle_before=%s\tthrottle_after=%s\tshare_per_1e5=%s\n' "$OUT" "$ATT" "$t0" "$t1" "$before" "$after" "$share" >> "$OUT/heat.tsv"
  if [ "$share" -le 1000 ]; then counted="$ATT"; break; fi
done
if [ -z "$counted" ]; then
  echo "$OUT not decided because of heat (throttled above 1% in all three attempts)" | tee "$OUT/ATTEMPT-COUNTS"; exit 3
fi
cp "$OUT/attempt-$counted/$OUT.jsonl" "$OUT/$OUT.jsonl"
summarize "$OUT/$OUT.jsonl" > "$OUT/summary.md"
echo "$OUT counts attempt $counted" | tee "$OUT/ATTEMPT-COUNTS"
