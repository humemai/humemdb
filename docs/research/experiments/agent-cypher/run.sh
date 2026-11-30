#!/usr/bin/env bash
# Start a throwaway Neo4j (community, APOC core from the image's labs folder), run the corpus on
# it, and remove the container whatever happens. Run from this directory:
#   flock ~/build-scratch/heavy-0.lock flock -s ~/build-scratch/laptop-timed.lock nice -n 19 taskset -c 8-15 ./run.sh
# The container gets 2 CPUs on cores 12-15, 4 GB of memory, and a 1 GB heap.
set -euo pipefail
image=${NEO4J_IMAGE:-neo4j:2026.10.2-community}
name=hdbcorpus-neo4j
pass=hdbcorpus-pass
port=57687
cd "$(dirname "$0")"
trap 'docker rm -f "$name" >/dev/null 2>&1 || true' EXIT
docker run -d --rm --name "$name" --cpus=2 --cpuset-cpus=12-15 --memory=4g \
  -p "127.0.0.1:$port:7687" \
  -e NEO4J_AUTH="neo4j/$pass" \
  -e NEO4J_PLUGINS='["apoc"]' \
  -e NEO4J_server_memory_heap_initial__size=1G \
  -e NEO4J_server_memory_heap_max__size=1G \
  -e NEO4J_server_memory_pagecache_size=256M \
  "$image" >/dev/null
docker image inspect "$image" --format '{{index .RepoDigests 0}}' > results/neo4j-image.txt
uv run --no-project --with neo4j python -I run_neo4j.py "bolt://127.0.0.1:$port" "$pass"
