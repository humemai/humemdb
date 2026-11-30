#!/usr/bin/env bash
# Build the TCK cases (tck/cases.jsonl, tck/fixtures.jsonl) from an openCypher checkout at the commit
# of tools/tck_scope.py, with a throwaway Neo4j pinned by digest that only builds each scenario's
# graph; the container is removed whatever happens. Run from anywhere:
#   flock ~/build-scratch/heavy-0.lock nice -n 19 taskset -c 4-15 crates/humemdb-conformance/tools/tck_record.sh <checkout>
# The container gets 2 CPUs on cores 4-15, 4 GB of memory, and a 1 GB heap (as tools/record.sh).
set -euo pipefail
image=${NEO4J_IMAGE:-neo4j@sha256:eedb3acecd599df040cc3eef195f7b2bc723876b12dbef87de470989a3104bf0}
name=hdbconf-tck-neo4j
pass=hdbconf-pass
port=${NEO4J_PORT:-57689}
checkout=$(cd "$1" && pwd)
cd "$(dirname "$0")/.."
trap 'docker rm -f "$name" >/dev/null 2>&1 || true' EXIT
docker run -d --rm --name "$name" --cpus=2 --cpuset-cpus=4-15 --memory=4g \
  -p "127.0.0.1:$port:7687" \
  -e NEO4J_AUTH="neo4j/$pass" \
  -e NEO4J_server_memory_heap_initial__size=1G \
  -e NEO4J_server_memory_heap_max__size=1G \
  -e NEO4J_server_memory_pagecache_size=256M \
  "$image" >/dev/null
for _ in $(seq 90); do
  docker exec "$name" cypher-shell -u neo4j -p "$pass" 'RETURN 1' >/dev/null 2>&1 && break
  sleep 2
done
uv run --no-project --with neo4j==6.4.1 --with apsw python -I tools/tck_cases.py "$checkout" "bolt://127.0.0.1:$port" "$pass"
