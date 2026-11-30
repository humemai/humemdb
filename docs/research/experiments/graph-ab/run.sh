#!/usr/bin/env bash
# Run the arms in throwaway containers: no network, no host mounts beyond this directory (read-only)
# and the output directory, no capabilities. Build the images first (see the note).
#
#   run.sh /path/to/output [step ...]      steps: neo4j sql ladybug graphqlite c2s probes
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
research=$(dirname "$here")
out=$(cd "$1" && pwd)
shift
steps=("$@")
[ ${#steps[@]} -gt 0 ] || steps=(neo4j sql ladybug graphqlite c2s probes)

common=(--rm --cap-drop ALL --security-opt no-new-privileges --memory=4g --cpus=2 --cpuset-cpus=12-15 --pids-limit 1024
    --user "$(id -u):$(id -g)" -v "$research":/exp:ro -v "$out":/out
    -e PYTHONPATH=/exp/graph-ab -e NEO4J_HOST=hdbab-neo4j-server -w /tmp)
py() { local image=$1; shift; docker run "${common[@]}" --network "${NET:-none}" "hdbab-$image" python -B "$@"; }
node() { docker run "${common[@]}" --network "${NET:-none}" hdbab-c2s node "$@"; }

# Neo4j does not start with `--network none`, so the server and its client share an internal Docker
# network: it has no route out, and nothing but these two containers is on it.
neo4j_up() {
    docker network inspect hdbab-net >/dev/null 2>&1 || docker network create --internal hdbab-net >/dev/null
    docker run -d -i --rm --name hdbab-neo4j-server --network hdbab-net --memory=4g --cpus=2 --cpuset-cpus=12-15 \
        --security-opt no-new-privileges -e NEO4J_AUTH=none \
        -e NEO4J_server_memory_heap_initial__size=512m -e NEO4J_server_memory_heap_max__size=1g \
        -e NEO4J_server_memory_pagecache_size=256m -e NEO4J_db_transaction_timeout=60s \
        neo4j@sha256:eedb3acecd599df040cc3eef195f7b2bc723876b12dbef87de470989a3104bf0 >/dev/null
}
neo4j_down() { docker stop hdbab-neo4j-server >/dev/null; }

for step in "${steps[@]}"; do
    echo "== $step"
    case $step in
    neo4j)
        py sql /exp/graph-ab/cases.py
        neo4j_up
        trap neo4j_down EXIT
        NET=hdbab-net py neo4j /exp/graph-ab/arm_neo4j.py
        neo4j_down
        trap - EXIT
        ;;
    sql)
        py sql /exp/graph-ab/arm_sql.py
        py sql /exp/graph-ab/make_tables.py
        ;;
    ladybug) py ladybug /exp/graph-ab/arm_ladybug.py ;;
    graphqlite) py graphqlite /exp/graph-ab/arm_graphqlite.py ;;
    c2s) node /exp/graph-ab/arm_c2s.mjs ;;
    probes)
        py sql /exp/graph-ab/probes.py sql
        py graphqlite /exp/graph-ab/probes.py graphqlite
        py ladybug /exp/graph-ab/probes.py ladybug
        node /exp/graph-ab/probes_c2s.mjs
        neo4j_up
        trap neo4j_down EXIT
        NET=hdbab-net py neo4j /exp/graph-ab/probes.py neo4j
        neo4j_down
        trap - EXIT
        ;;
    probes-neo4j)
        neo4j_up
        trap neo4j_down EXIT
        NET=hdbab-net py neo4j /exp/graph-ab/probes.py neo4j
        neo4j_down
        trap - EXIT
        ;;
    *) echo "unknown step $step" >&2; exit 2 ;;
    esac
done
