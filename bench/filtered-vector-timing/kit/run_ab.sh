#!/usr/bin/env bash
# The timing study of the two plans of a filtered vector search (humemai/humemdb#160), one label per run:
#   `bash ./run_ab.sh LABEL` (the Worker gives the label as OUT instead).
#   build      cargo build --release --locked of the timing test from src/ (untimed)
#   smoke      2,000 rows, 10 queries; both plans must return the same rows and every timed call must return rows (untimed, not a result)
#   crossover  the registered run: 99,000 rows, 200 queries, timed (rules: src/bench/filtered-vector-timing/README.md)
#   summary    the table and the verdict of the registered rules, from the counted result file (untimed)
# Heat rule (Amendment 1 of the README): an attempt of `crossover` counts when the host's throttled time is at most 1% of its wall time,
# read from $HUMEMOPS_RUN_SAMPLES (`throttle_ms`, cumulative); the first attempt that passes counts, at most three, exit 3 when none passes.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
LABEL="${1:-${OUT:?give a label: build, smoke, crossover or summary}}"
case "$LABEL" in build|smoke|crossover|summary) ;; *) echo "unknown label $LABEL" >&2; exit 2 ;; esac
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
sha256sum --quiet -c SHA256SUMS || { echo "the files differ from SHA256SUMS: rebuild the folder, never edit it" >&2; exit 2; }
COMMIT="$(cat COMMIT)"
# one work root per harness commit, so two kits on one host never share a binary or a result
ROOT="$HOME/humem-drill/filtered-timing-${COMMIT:0:8}"
OUT="$LABEL"
mkdir -p "$OUT" "$ROOT"
echo "COMMIT $COMMIT (the commit of humemai/humemdb that src/ is a git archive of)"
BIN="$ROOT/filtered_vector_timing"
SUMMARIZE=src/bench/filtered-vector-timing/summarize.py
need_bin() { [ -x "$BIN" ] || { echo "run the label build first" >&2; exit 2; }; }
py() { uv run --no-project python -I -B "$@"; }
# every timed call of the four rounds returned rows: 4 rounds x 7 shares x queries, and every median is above zero
check_scored() {
  py -c 'import json,sys
d = json.load(open(sys.argv[1]))
want = 4 * len(d["shares"]) * d["queries"]
ok = d["scored"] == want > 0 and len(d["rounds"]) == 4 and all(m > 0 for r in d["rounds"] for m in r["median_us"])
print("scored timed calls: %d of %d" % (d["scored"], want))
sys.exit(0 if ok else 1)' "$1"
}
run_test() { # rows queries timed result-file
  local work="$ROOT/work-$LABEL"
  mkdir -p "$work"
  HUMEMDB_FVT_ROWS="$1" HUMEMDB_FVT_QUERIES="$2" HUMEMDB_FVT_TIMED="$3" HUMEMDB_FVT_OUT="$4" HUMEMDB_FVT_DIR="$work" \
    "$BIN" --ignored --nocapture
}
case "$LABEL" in
  build)
    # rustup picks the toolchain from the working directory: cargo runs inside src/
    (cd src && cargo build --release --locked -p humemdb --test filtered_vector_timing --target-dir "$ROOT/target" --message-format=json-render-diagnostics) > "$OUT/cargo.json" 2> "$OUT/cargo.log" \
      || { tail -n 40 "$OUT/cargo.log" >&2; exit 1; }
    exe="$(grep -o '"executable":"[^"]*filtered_vector_timing[^"]*"' "$OUT/cargo.json" | tail -n 1 | cut -d'"' -f4)"
    [ -x "$exe" ] || { echo "no test binary in the cargo output" >&2; exit 1; }
    cp "$exe" "$BIN.new" && mv "$BIN.new" "$BIN"
    (cd src && cargo --version && rustc --version) | tee "$OUT/versions.txt" ;;
  smoke)
    need_bin
    run_test 2000 10 0 "$PWD/$OUT/smoke.json" 2>&1 | tee "$OUT/run.log"
    py "$SUMMARIZE" "$OUT/smoke.json" --no-rules | tee "$OUT/summary.md"
    check_scored "$OUT/smoke.json" ;;
  crossover)
    need_bin
    [ -n "${HUMEMOPS_RUN_SAMPLES:-}" ] || { echo "the Worker did not give HUMEMOPS_RUN_SAMPLES (a timed run never starts without a heat check)" >&2; exit 2; }
    throttle() {
      local v
      v=$(tail -n 1 "$HUMEMOPS_RUN_SAMPLES" 2>/dev/null | grep -o '"throttle_ms": *[0-9]*' | grep -o '[0-9]*$') || true
      [ -n "$v" ] || { echo "cannot read throttle_ms from $HUMEMOPS_RUN_SAMPLES" >&2; return 1; }
      printf '%s\n' "$v"
    }
    case "$(df --output=fstype "$ROOT" | tail -n 1)" in tmpfs|ramfs) echo "$ROOT is not on a disk (rule 1)" >&2; exit 2 ;; esac
    counted=""
    for ATT in 1 2 3; do
      A="$OUT/attempt-$ATT"; mkdir -p "$A"
      { echo "cpus $(grep Cpus_allowed_list /proc/self/status | cut -f2)"; echo "loadavg_start $(cat /proc/loadavg)"
        echo "host $(uname -n)"; ps -eo pcpu,comm --sort=-pcpu | head -n 15; } > "$A/host.txt"
      before="$(throttle)" || exit 2; t0=$(date +%s%N)
      run_test 99000 200 1 "$PWD/$A/result.json" 2>&1 | tee "$A/run.log"
      t1=$(date +%s%N); after="$(throttle)" || exit 2
      { echo "loadavg_end $(cat /proc/loadavg)"; ps -eo pcpu,comm --sort=-pcpu | head -n 15; } >> "$A/host.txt"
      check_scored "$A/result.json" || { echo "attempt $ATT has no scored calls: not a result" >&2; exit 1; }
      share=$(awk -v b="$before" -v a="$after" -v s="$t0" -v e="$t1" 'BEGIN { w = (e - s) / 1e6; printf "%d", (w > 0 ? (a - b) / w * 100000 : 0) }')
      printf 'attempt=%s\tstart_ns=%s\tend_ns=%s\tthrottle_before=%s\tthrottle_after=%s\tshare_per_1e5=%s\n' "$ATT" "$t0" "$t1" "$before" "$after" "$share" >> "$OUT/heat.tsv"
      if [ "$share" -le 1000 ]; then counted="$ATT"; break; fi
    done
    [ -n "$counted" ] || { echo "not decided because of heat (throttled above 1% in all three attempts)" | tee "$OUT/ATTEMPT-COUNTS"; exit 3; }
    cp "$OUT/attempt-$counted/result.json" "$ROOT/result.json"
    cp "$OUT/attempt-$counted/host.txt" "$ROOT/host.txt"
    echo "attempt $counted counts" | tee "$OUT/ATTEMPT-COUNTS"
    py "$SUMMARIZE" "$ROOT/result.json" | tee "$OUT/summary.md" ;;
  summary)
    [ -f "$ROOT/result.json" ] || { echo "no counted result: run the label crossover first" >&2; exit 2; }
    cp "$ROOT/result.json" "$ROOT/host.txt" "$OUT/"
    py "$SUMMARIZE" "$ROOT/result.json" | tee "$OUT/summary.md" ;;
esac
