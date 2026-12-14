#!/usr/bin/env bash
# run.sh WHEEL OUTDIR [TASKS]: asks both models for every prompt of #480 three times, scores, and reports.
#   TASKS: optional comma-separated prompt ids, for the smoke run (then one run only).
# The key is read from ~/.tokens/anthropic_token into the environment of the one command that asks.
# Cost limits per call group: Sonnet 2.2 USD, Haiku 0.8 USD (six groups: at most 9 USD of the 15 USD stop).
set -euo pipefail
wheel=$(realpath "$1")
out=$(realpath -m "$2")
tasks="${3:-}"
here=$(cd "$(dirname "$0")" && pwd)
cd "$here"
mkdir -p "$out"
[ -z "$(ls -A "$out")" ] || { echo "$out is not empty" >&2; exit 1; }
uv run --no-project python mkprompts.py "$out/prompts.jsonl"
runs="1 2 3"
[ -z "$tasks" ] || runs="1"
for run in $runs; do
  for model in claude-sonnet-5-5 claude-haiku-5-5; do
    if [ "$model" = claude-sonnet-5-5 ]; then effort=(--effort high); limit=2.2; else effort=(); limit=0.8; fi
    extra=()
    [ -z "$tasks" ] || extra=(--tasks "$tasks")
    ANTHROPIC_API_KEY="$(tr -d '\n\r ' < ~/.tokens/anthropic_token)" uv run --no-project --with anthropic python ../ask_model.py \
      --prompts "$out/prompts.jsonl" --model "$model" "${effort[@]}" --run "$run" --out "$out/statements.jsonl" \
      --usage "$out/usage.jsonl" --max-cost "$limit" --workers 6 "${extra[@]}"
  done
done
nice -n 19 uv run --no-project --python 3.12 --with "$wheel" --with "psycopg[binary]==3.3.3" python score.py \
  --statements "$out/statements.jsonl" --out "$out/scores.jsonl"
uv run --no-project python report.py --scores "$out/scores.jsonl" --usage "$out/usage.jsonl" --md "$out/results.md"
echo "done: $out"
