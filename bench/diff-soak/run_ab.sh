#!/usr/bin/env bash
# Kit humemdb-diff-soak: hours of the seeded differential fuzz of humemdb (#651), SQLite against the DuckDB copy.
# Untimed: nothing here is a time. The Worker starts `bash ./run_ab.sh` with OUT=<claim>; claims:
#   smoke        build (cached for the next claims) and a 2 minute run on one shard; shows batches and a FINAL line
#   g1 to g99    about 2 hours each on HUMEM_HOST_CPU shards, each with its own seeds (gN from N x 1,000,000)
# Every claim writes OUT/run.log (a BATCH line with the seed of every batch, MISMATCH lines, one FINAL line),
# OUT/findings.txt (each mismatch shrunk to the fewest rows, with its statement) and OUT/FINAL (the sum of the shards).
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=config.env
. "$HERE/config.env"
# the Worker starts jobs with a short PATH that does not hold cargo
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
CLAIM="${OUT:?OUT=<claim> (smoke, or g1 to g99)}"
# OUT names the claim and is the folder of its files; made absolute, because the build changes the directory
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"
[ -z "$(ls -A "$OUT")" ] || { echo "$OUT is not empty: a claim starts in an empty folder" >&2; exit 2; }
CLAIM="$(basename "$OUT")"
case "$CLAIM" in
  smoke) FIRST=1; SECONDS_PER_SHARD="$SOAK_SMOKE_SECONDS" ;;
  g[1-9]|g[1-9][0-9]) FIRST=$((${CLAIM#g} * 1000000)); SECONDS_PER_SHARD="$SOAK_SECONDS" ;;
  *) echo "unknown claim $CLAIM (smoke, g1 to g99)" >&2; exit 2 ;;
esac
# shards: one process each, as many as the claim has CPUs (at most 6); never more than the claim gave
CPUS="${HUMEM_HOST_CPU:-}"
if [ -z "$CPUS" ] && [ -n "${HUMEM_HOST_CPUS:-}" ]; then CPUS=$(printf '%s' "$HUMEM_HOST_CPUS" | tr ',' '\n' | grep -c .); fi
CPUS="${CPUS:-1}"
case "$CPUS" in ''|*[!0-9]*) echo "HUMEM_HOST_CPU is not a number: $CPUS" >&2; exit 2 ;; esac
SHARDS=$CPUS; [ "$SHARDS" -le 6 ] || SHARDS=6
[ "$CLAIM" != smoke ] || SHARDS=1
mkdir -p "$SOAK_WORK"
SOAK_WORK="$(cd "$SOAK_WORK" && pwd)"
export CARGO_TARGET_DIR="$SOAK_WORK/target"
# the build is part of the claim's memory: one compile job for each 3 GB (the DuckDB sources need about 2.5 GB each), never more than its CPUs
MEM="${HUMEM_HOST_MEMORY_GB:-6}"
JOBS=$((${MEM%%.*} / 3))
[ "$JOBS" -le "$CPUS" ] || JOBS=$CPUS
[ "$JOBS" -ge 1 ] || JOBS=1
# one log per claim: claims that start together share the target folder, and the second would empty the list of programs while
# the first reads it
BUILD_LOG="$SOAK_WORK/build-$CLAIM.log"
cd "$HERE/src"
cargo test -p humemdb --features analytics --locked -j "$JOBS" --test differential --no-run --message-format=json > "$BUILD_LOG.json" 2> "$BUILD_LOG"
BIN=$(grep -o '"executable":"[^"]*/differential-[^"]*"' "$BUILD_LOG.json" | tail -1 | sed 's/"executable":"//;s/"$//') || true # the next line says what is wrong
[ -x "$BIN" ] || { echo "no test binary for tests/differential.rs in $BUILD_LOG.json" >&2; exit 1; }
echo "built $BIN from $(cat "$HERE/COMMIT")" | tee "$OUT/run.log"
pids=()
for ((k = 0; k < SHARDS; k++)); do
  # each shard owns a block of 100,000 seeds, so that no two shards run the same batch
  HUMEMDB_SOAK_SECONDS="$SECONDS_PER_SHARD" HUMEMDB_SOAK_FIRST_SEED=$((FIRST + k * 100000)) \
    HUMEMDB_SOAK_STATEMENTS="$SOAK_STATEMENTS" HUMEMDB_SOAK_FINDINGS="$OUT/findings.shard$k.txt" \
    "$BIN" --ignored --exact --nocapture soak > "$OUT/shard$k.log" 2>&1 &
  pids+=($!)
done
fail=0
for pid in "${pids[@]}"; do wait "$pid" || fail=1; done
cat "$OUT"/shard*.log | grep -E '^(BATCH|MISMATCH|SHAPE)' >> "$OUT/run.log" || true
cat "$OUT"/findings.shard*.txt > "$OUT/findings.txt" 2>/dev/null || : > "$OUT/findings.txt"
# distinct mismatches: the union of the statement shapes of all shards, not the sum of the shards' counts
DISTINCT=$({ cat "$OUT"/shard*.log | grep -E '^SHAPE ' || true; } | sort -u | wc -l)
awk -v distinct="$DISTINCT" '/^FINAL /{ for (i = 2; i <= NF; i++) { split($i, a, "="); if (a[1] != "seeds") s[a[1]] += a[2] } n++ }
     END { printf "FINAL shards=%d cases=%d routed=%d batches=%d mismatches=%d distinct_mismatches=%d seconds=%d\n", n, s["cases"], s["routed"], s["batches"], s["mismatches"], distinct, s["seconds"] }' \
  "$OUT"/shard*.log | tee "$OUT/FINAL" | tee -a "$OUT/run.log"
[ "$fail" = 0 ] || { echo "a shard failed (see $OUT/shard*.log)" >&2; exit 1; }
grep -q 'cases=[1-9]' "$OUT/FINAL" || { echo "no cases ran: not a result" >&2; exit 1; }
# a wrong answer fails the claim, after every seed ran and every finding was written, so that it is told and not only counted
grep -q ' mismatches=0 ' "$OUT/FINAL" || { echo "wrong answers were found (see $OUT/findings.txt)" >&2; exit 1; }
if [ "$CLAIM" = smoke ]; then grep -q '^BATCH seed=' "$OUT/run.log" || { echo "smoke shows no batch" >&2; exit 1; }; fi
