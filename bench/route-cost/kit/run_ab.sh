#!/usr/bin/env bash
# The overhead marks of humemai/humemdb#616 that no kit measured yet: Cypher against its SQL, a new Cypher text, the engine choice
# on a large read. One claim per run; the Worker starts it as `bash ./run_ab.sh` with OUT=<claim>:
#   build              cargo build --release --locked of src/bench/route-cost twice, with 10 jobs (untimed): with `analytics` and without
#   smoke              20,000 rows, one repetition, every section on every build; every arm must show scored rows (untimed, not a result)
#   cypher-plain       timed: the Cypher arms (repeated, first time) on the build without `analytics`, which is what ships today
#   cypher-analytics   timed: the same arms on the build with `analytics`
#   large-read         timed: the engine choice on a large read, 0 and 10,000 changes waiting, three statements of about 10 ms, 100 ms, 1 s
# A timed claim has 1,000,000 rows and 3 repetitions, each from a fresh copy of the files. It needs the heat check of the Worker
# ($HUMEMOPS_RUN_SAMPLES, `throttle_ms`, cumulative): an attempt counts when the throttled time is at most 1% of its wall time;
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
mkdir -p "$OUT" "$COST_ROOT" "$COST_ROOT/work"
echo "COMMIT $(cat COMMIT) (the commit of humemai/humemdb that src/ is a git archive of)"
BIN_AN="$COST_ROOT/target-analytics/release/route-cost"
BIN_PL="$COST_ROOT/target-plain/release/route-cost"
SUMMARIZE=src/bench/route-cost/summarize.py
need_bin() { [ -x "$BIN_AN" ] && [ -x "$BIN_PL" ] || { echo "run the claim build first" >&2; exit 2; }; }
summarize() { uv run --no-project python -I -B "$SUMMARIZE" "$@"; }
case "$OUT" in
  build)
    (cd src && cargo build -j 10 --release --locked --manifest-path bench/route-cost/Cargo.toml --target-dir "$COST_ROOT/target-analytics") > "$OUT/cargo-analytics.log" 2>&1
    (cd src && cargo build -j 10 --release --locked --no-default-features --manifest-path bench/route-cost/Cargo.toml --target-dir "$COST_ROOT/target-plain") > "$OUT/cargo-plain.log" 2>&1
    (cd src && cargo --version && rustc --version) > "$OUT/versions.txt"
    exit 0 ;;
  smoke)
    need_bin
    W="$COST_ROOT/work/smoke"; rm -rf -- "$W"; mkdir -p "$W"
    "$BIN_PL" "$W" 20000 "$OUT/smoke-plain.jsonl" 1 repeat,first 0 1,1,1 2>&1 | tee "$OUT/smoke-plain.log" | cut -c1-300
    "$BIN_AN" "$W" 20000 "$OUT/smoke-analytics.jsonl" 1 repeat,first,large,choice 0,1000 3,3,3 2>&1 | tee "$OUT/smoke-analytics.log" | cut -c1-300
    rm -rf -- "$W"
    summarize --check repeat,first "$OUT/smoke-plain.jsonl"
    summarize --check repeat,first,large,choice --pending 0,1000 "$OUT/smoke-analytics.jsonl"
    summarize "$OUT/smoke-plain.jsonl" "$OUT/smoke-analytics.jsonl" > "$OUT/summary.md"
    echo "SMOKE ok: scored rows on every arm of both builds (the numbers are not a result)" | tee "$OUT/smoke.txt"
    exit 0 ;;
esac
case "$OUT" in
  cypher-plain)     BIN="$BIN_PL"; SECTIONS="repeat,first" ;;
  cypher-analytics) BIN="$BIN_AN"; SECTIONS="repeat,first" ;;
  large-read)       BIN="$BIN_AN"; SECTIONS="large,choice" ;;
  *) echo "unknown claim OUT=$OUT" >&2; exit 2 ;;
esac
[ -n "${HUMEMOPS_RUN_SAMPLES:-}" ] || { echo "the Worker did not give HUMEMOPS_RUN_SAMPLES (a timed claim never starts without a heat check)" >&2; exit 2; }
need_bin
free_gib=$(df -BG --output=avail "$COST_ROOT" | tail -1 | tr -dc 0-9)
[ "$free_gib" -ge "$COST_MIN_FREE_GIB" ] || { echo "only $free_gib GiB free in $COST_ROOT, $COST_MIN_FREE_GIB needed" >&2; exit 2; }
WORKDIR="$COST_ROOT/work/$OUT"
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
  "$BIN" "$WORKDIR" "$COST_ROWS" "$A/$OUT.jsonl" "$COST_REPS" "$SECTIONS" "$COST_PENDING" "$COST_PAIRS" 2>&1 | tee "$A/run.log" | cut -c1-300
  t1=$(date +%s%N); after="$(throttle)" || exit 2
  rm -rf -- "$WORKDIR"
  summarize --check "$SECTIONS" --pending "$COST_PENDING" "$A/$OUT.jsonl" || { echo "attempt $ATT has no scored rows: not a result" >&2; exit 1; }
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
