#!/usr/bin/env bash
# soak.sh OUT SECONDS SEED_BASE KILLS CUTS ERRORS WRITES: one shard of the crash soak (#158, #18).
# A round is one new seed (SEED_BASE + round) of four tests that run side by side: the SIGKILL loop
# (`humemdb-crash run`, KILLS kills), power cuts (CUTS), I/O errors (ERRORS runs), and write patterns
# (WRITES statements); the last three are the tests `power`, `errors`, and `writes` of this crate.
# Rounds follow each other for SECONDS (at least one), and the shard stops at the first failing
# round and keeps what it needs to look at it: OUT/round-NNN/<step>.txt (the output of the step) and
# OUT/round-NNN/kill (the directory of the kill run). The steps are OUT/results.tsv (round, seed,
# step, exit code, seconds) and the totals OUT/shard.json. Exit 0: every round passed; 1: a round failed.
# The binaries are CRASH_BIN (humemdb-crash) and POWER_BIN, ERRORS_BIN, WRITES_BIN (the test
# executables of `cargo test --release --no-run -p humemdb-crash`). Used by
# .github/workflows/crash-soak.yml.
set -euo pipefail
out="$1" seconds="$2" base="$3" kills="$4" cuts="$5" errs="$6" writes="$7"
for v in CRASH_BIN POWER_BIN ERRORS_BIN WRITES_BIN; do
  [ -x "${!v:-}" ] || { echo "$v is not an executable file" >&2; exit 2; }
done
mkdir -p "$out"
: >"$out/results.tsv"
end=$(($(date +%s) + seconds))
r=0
failing=0
step() { # dir, name, command...: the exit code and the seconds go to <dir>/<name>.tsv
  local d=$1 name=$2 t0 rc
  shift 2
  t0=$(date +%s)
  set +e
  "$@" >"$d/$name.txt" 2>&1
  rc=$?
  set -e
  printf '%s\t%s\t%s\n' "$name" "$rc" "$(($(date +%s) - t0))" >"$d/$name.tsv"
}
while [ "$r" -eq 0 ] || [ "$(date +%s)" -lt "$end" ]; do
  r=$((r + 1))
  seed=$((base + r))
  d="$out/round-$(printf %03d "$r")"
  mkdir -p "$d/kill" "$d/power" "$d/errors" "$d/writes"
  step "$d" kill "$CRASH_BIN" run --kills "$kills" --seed "$seed" --dir "$d/kill" &
  step "$d" power env TMPDIR="$d/power" HUMEMDB_POWER_CUTS="$cuts" HUMEMDB_POWER_SEED="$seed" "$POWER_BIN" --nocapture --test-threads 1 &
  step "$d" errors env TMPDIR="$d/errors" HUMEMDB_ERROR_RUNS="$errs" HUMEMDB_ERROR_SEED="$seed" "$ERRORS_BIN" --nocapture --test-threads 1 &
  step "$d" writes env TMPDIR="$d/writes" HUMEMDB_WRITE_STATEMENTS="$writes" HUMEMDB_WRITE_SEED="$seed" "$WRITES_BIN" --nocapture --test-threads 1 &
  wait
  awk -v r="$r" -v s="$seed" -F'\t' '{print r "\t" s "\t" $1 "\t" $2 "\t" $3}' "$d"/*.tsv >>"$out/results.tsv"
  rm -rf "$d/power" "$d/errors" "$d/writes"
  if [ "$(awk -F'\t' '$2 != 0' "$d"/*.tsv | wc -l)" -eq 0 ]; then
    rm -rf "$d/kill"
  else
    failing=1
    break
  fi
done
jq -n --argjson seed "$base" --argjson rounds "$r" --argjson failing "$failing" --argjson kills "$((r * kills))" \
  --argjson cuts "$((r * cuts))" --argjson errs "$((r * errs))" --argjson writes "$((r * writes))" \
  '{seed: $seed, rounds: $rounds, failing: $failing, kills: $kills, cuts: $cuts, error_runs: $errs, write_statements: $writes}' >"$out/shard.json"
cat "$out/shard.json"
[ "$failing" -eq 0 ]
