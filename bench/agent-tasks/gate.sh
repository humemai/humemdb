#!/usr/bin/env bash
# gate.sh WHEEL COMMIT OUTDIR: the tasks gate of #226 in one command, as the protocol in README.md
# writes it: claude-sonnet-5-5 at high effort (GATE_MODEL and GATE_EFFORT change the model), the shared documentation cached, the prose rule
# (AGENT_TASKS_PROSE=1), three runs on each of the two sets, then the checkers on the wheel.
#
#   WHEEL   a wheel of humemdb built from COMMIT (a tag or main), for the Python version of this machine
#   COMMIT  the commit of docs_pin.json: the code under test and the documentation of the prompts. Set
#           it in docs_pin.json first and pre-register the run (preregistration-*.md), merged, before this
#   OUTDIR  an empty folder: first/ and heldout/ get statements.jsonl, usage.jsonl, results.*.jsonl,
#           score.json, score.md
#
# The key is read from ~/.tokens/anthropic_token (or the file ANTHROPIC_KEY_FILE names) into the
# environment of the one command that asks the model, and is never printed. The cost limit of a run is
# 25 percent over its estimate (estimate.py, from the token counts of the last Sonnet run). A Neo4j 2026.10.2
# container named agent-tasks-gate is started for the Cypher replies and stopped at the end; it needs docker.
set -euo pipefail
wheel=$(realpath "$1")
commit="$2"
out="$3"
here=$(cd "$(dirname "$0")" && pwd)
cd "$here"
export AGENT_TASKS_PROSE=1
# GATE_MAX_COST (USD of one run) replaces the 25 percent limit, for a model whose output is far from the Sonnet mean.
# GATE_MODEL / GATE_EFFORT: the model asked (default claude-sonnet-5-5 at high effort); an empty GATE_EFFORT
# leaves the effort out, the model default (claude-haiku-5-5 in the gate of 0.3.0)
model="${GATE_MODEL:-claude-sonnet-5-5}"
effort="${GATE_EFFORT-high}"
effort_args=()
[ -z "$effort" ] || effort_args=(--effort "$effort")
key_file="${ANTHROPIC_KEY_FILE:-$HOME/.tokens/anthropic_token}"
image=neo4j@sha256:eedb3acecd599df040cc3eef195f7b2bc723876b12dbef87de470989a3104bf0
password=agent-tasks-gate
# the earlier Sonnet run that the estimate is made from: its usage and the characters of its prompts
usage_ref=heldout/results/2026-12-03/claude-sonnet-5-5/usage.jsonl
usage_chars=7447280

pin=$(python3 -c "import json; print(json.load(open('docs_pin.json'))['commit'])")
[ "$pin" = "$commit" ] || { echo "docs_pin.json names $pin, not $commit" >&2; exit 1; }
[ ! -e "$out" ] || [ -z "$(ls -A "$out")" ] || { echo "$out is not empty" >&2; exit 1; }
[ -r "$key_file" ] || { echo "no key file $key_file" >&2; exit 1; }
mkdir -p "$out"
uv run --no-project --python 3.12 --with "$wheel" python -c "import humemdb; print('wheel', humemdb.__version__)"

docker rm -f agent-tasks-gate >/dev/null 2>&1 || true
docker run -d --rm --name agent-tasks-gate --memory 3g --cpus "${NEO4J_CPUS:-2}" -p 127.0.0.1:7687:7687 \
  -e NEO4J_AUTH="neo4j/$password" "$image" >/dev/null
trap 'docker stop agent-tasks-gate >/dev/null 2>&1 || true' EXIT
for _ in $(seq 1 90); do
  docker exec agent-tasks-gate cypher-shell -u neo4j -p "$password" 'RETURN 1' >/dev/null 2>&1 && break
  sleep 2
done
docker exec agent-tasks-gate cypher-shell -u neo4j -p "$password" 'RETURN 1' >/dev/null
export NEO4J_PASSWORD="$password"

for set in first heldout; do
  if [ "$set" = first ]; then export AGENT_TASKS_SET=; else export AGENT_TASKS_SET=heldout; fi
  d="$out/$set"
  mkdir -p "$d"
  uv run --no-project python prompt.py --out "$d/prompts.jsonl" >/dev/null
  limit=$(uv run --no-project python estimate.py --prompts "$d/prompts.jsonl" --usage "$usage_ref" \
    --usage-chars "$usage_chars" --model "$model" | tee "$d/estimate.json" | python3 -c "import json,sys; print(json.load(sys.stdin)['limit_usd'])")
  for run in 1 2 3; do
    # the key is in the environment of this one command only
    ANTHROPIC_API_KEY="$(cat "$key_file")" uv run --no-project --with anthropic python ask_model.py \
      --prompts "$d/prompts.jsonl" --model "$model" "${effort_args[@]}" --cache --run "$run" \
      --out "$d/statements.jsonl" --usage "$d/usage.jsonl" --max-cost "${GATE_MAX_COST:-$limit}" --workers "${WORKERS:-6}"
  done
  uv run --no-project --python 3.12 --with "$wheel" python run_humemdb.py \
    --statements "$d/statements.jsonl" --out "$d/results.humemdb.jsonl"
  uv run --no-project --python 3.12 --with neo4j==6.4.1 python run_neo4j.py \
    --statements "$d/statements.jsonl" --out "$d/results.neo4j.jsonl" --wipe
  uv run --no-project python score.py --statements "$d/statements.jsonl" --humemdb "$d/results.humemdb.jsonl" \
    --neo4j "$d/results.neo4j.jsonl" --out "$d/score.json" --md "$d/score.md"
  rm "$d/prompts.jsonl"
done
echo "done: $out"
