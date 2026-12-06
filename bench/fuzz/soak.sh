#!/usr/bin/env bash
# soak.sh OUT SECONDS WORKERS CHUNK SEED_BASE [VMEM_KIB]: one shard of the fuzz soak (#107). WORKERS
# processes of humemdb-fuzz run side by side for SECONDS, each in chunks of CHUNK seconds with a new
# seed per chunk (SEED_BASE + worker * 100 + chunk), so that a process that aborts (out of memory at
# VMEM_KIB, a stack overflow) loses one chunk and not the run. Each chunk has its directory
# OUT/w<worker>/c<chunk>: findings.jsonl, summary.json, stderr.txt, and for an abort ABORT.txt
# (the exit code and the statement that was running). The totals are OUT/shard.json. Exit 0: no
# finding; 1: a panic, a hang, a slow input (2 s or more) or an abort. Used by
# .github/workflows/fuzz-soak.yml; runs the same on a laptop with FUZZ_BIN set.
set -euo pipefail
out="$1" seconds="$2" workers="$3" chunk="$4" base="$5" vmem="${6:-3145728}"
fuzz="${FUZZ_BIN:-target/fuzz/humemdb-fuzz}"
[ -x "$fuzz" ] || { echo "no $fuzz: cargo build --profile fuzz --locked -p humemdb-fuzz" >&2; exit 2; }
mkdir -p "$out"

worker() { # worker index
  local w=$1 c=0 end now sec d rc
  end=$(($(date +%s) + seconds))
  while now=$(date +%s) && [ "$now" -lt "$end" ]; do
    c=$((c + 1))
    d="$out/w$w/c$(printf %03d "$c")"
    mkdir -p "$d"
    sec=$((end - now))
    [ "$sec" -le "$chunk" ] || sec=$chunk
    set +e
    (ulimit -v "$vmem"; exec "$fuzz" --out "$d" --seed $((base + w * 100 + c)) --seconds "$sec") >"$d/stdout.txt" 2>"$d/stderr.txt"
    rc=$?
    set -e
    echo "$rc" >"$d/rc"
    case "$rc" in
    0 | 1 | 3) ;;
    *) { echo "rc=$rc"; cat "$d/current.txt" 2>/dev/null || true; } >"$d/ABORT.txt" ;;
    esac
  done
}

pids=()
for ((i = 0; i < workers; i++)); do
  worker "$i" &
  pids+=($!)
done
for p in "${pids[@]}"; do wait "$p"; done

# the totals of the shard
findings=$(find "$out" -name findings.jsonl -size +0 | sort)
aborts=$(find "$out" -name ABORT.txt | wc -l)
chunks=$(find "$out" -name rc | wc -l)
iters=$(find "$out" -name summary.json -exec jq -r '.iters' {} + | awk '{s += $1} END {print s + 0}')
count() { if [ -n "$findings" ]; then cat $findings | jq -r --arg k "$1" 'select(.kind == $k) | .kind' | wc -l; else echo 0; fi; }
panics=$(count panic) hangs=$(count hang) slow=$(count slow)
jq -n --argjson chunks "$chunks" --argjson iters "${iters:-0}" --argjson panics "$panics" --argjson hangs "$hangs" \
  --argjson slow "$slow" --argjson aborts "$aborts" --argjson seed "$base" \
  '{seed: $seed, chunks: $chunks, iters: $iters, panics: $panics, hangs: $hangs, slow: $slow, aborts: $aborts}' >"$out/shard.json"
cat "$out/shard.json"
[ $((panics + hangs + slow + aborts)) -eq 0 ]
