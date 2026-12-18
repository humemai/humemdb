#!/usr/bin/env bash
# Record the paths fixtures and cases (#668) once from a throwaway Neo4j pinned by digest, and
# remove the container whatever happens. Run from anywhere:
#   flock ~/build-scratch/heavy-0.lock nice -n 19 taskset -c 4-15 crates/humemdb-conformance/tools/record_paths.sh
# The container gets 2 CPUs on cores 4-15, 4 GB of memory, and a 1 GB heap, as in record.sh.
set -euo pipefail
image=${NEO4J_IMAGE:-neo4j@sha256:eedb3acecd599df040cc3eef195f7b2bc723876b12dbef87de470989a3104bf0}
name=hdbconf-paths-neo4j
pass=hdbconf-pass
port=${NEO4J_PORT:-57690}
cd "$(dirname "$0")/.."
started=
trap '[ -z "$started" ] || docker rm -f "$name" >/dev/null 2>&1 || true' EXIT
docker run -d --rm --name "$name" --cpus=2 --cpuset-cpus=4-15 --memory=4g \
  -p "127.0.0.1:$port:7687" \
  -e NEO4J_AUTH="neo4j/$pass" \
  -e NEO4J_server_memory_heap_initial__size=1G \
  -e NEO4J_server_memory_heap_max__size=1G \
  -e NEO4J_server_memory_pagecache_size=256M \
  "$image" >/dev/null
started=1
for _ in $(seq 60); do
  docker logs "$name" 2>&1 | grep -q 'Started\.' && break
  sleep 2
done
uv run --no-project --with neo4j==6.4.1 python -I tools/record_paths.py "bolt://127.0.0.1:$port" "$pass"
