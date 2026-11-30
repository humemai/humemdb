#!/usr/bin/env bash
# Facts that only the images know: digests of the base images, the two native files. Run after the build.
set -euo pipefail
for image in hdbab-ladybug hdbab-graphqlite hdbab-c2s; do docker image inspect "$image" --format "$image {{.Id}}"; done
docker image inspect neo4j@sha256:eedb3acecd599df040cc3eef195f7b2bc723876b12dbef87de470989a3104bf0 --format 'neo4j {{index .RepoDigests 0}}'
docker image inspect node@sha256:c3de60bf2f9dd0ac6370e6117950ff62d6e339527e7472301c9c78a017978392 --format 'node base {{index .RepoDigests 0}}'
echo 'uv base ghcr.io/astral-sh/uv@sha256:7cf77f594be8042dab6daa9fe326f90962252268b4f120a7f5dccce4d947e6c1'
docker run --rm --network none --cpus=2 --cpuset-cpus=12-15 --memory=4g hdbab-ladybug sh -c 'sha256sum /opt/home/.lbdb/extension/*/linux_amd64/sqlite/libsqlite.lbug_extension; find /app/.venv -name "*.so" -path "*ladybug*" | head -3 | xargs sha256sum'
docker run --rm --network none --cpus=2 --cpuset-cpus=12-15 --memory=4g hdbab-graphqlite sh -c 'sha256sum /app/.venv/lib/python3.14/site-packages/graphqlite/graphqlite.so'
