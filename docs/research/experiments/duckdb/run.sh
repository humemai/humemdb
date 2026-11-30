#!/usr/bin/env bash
# Run one half of the DuckDB integration experiments and keep the outputs.
# Usage: run.sh JOB WORKDIR OUTDIR SF N
#   JOB oracle: build.py, oracle.py, route_eval.py
#   JOB arms:   build.py, attach_arm.py, copy_apply.py, freshness.py
set -euo pipefail
cd "$(dirname "$0")"
job=$1 work=$2 out=$3 sf=$4 n=$5
mkdir -p "$out" "$work"
py=(uv run --no-project --python 3.13 --with apsw==3.54.1.0 --with duckdb==2.0.1 --with pyarrow python)
step() { local name=$1; shift; echo "== $name $(date -u +%FT%TZ)"; /usr/bin/time -v "$@" 2>"$out/$name.time" | tee "$out/$name.txt"; }
step build "${py[@]}" build.py "$work" "$sf" "$n"
cp "$work/build.json" "$out/build-$job.json"
if [ "$job" = oracle ]; then
  step oracle "${py[@]}" oracle.py "$work"
  cp "$work/oracle.json" "$out/"
  uv run --no-project --python 3.13 python route_eval.py "$out" 1000 600 | tee "$out/route_eval.txt"
else
  step attach "${py[@]}" attach_arm.py "$work"
  cp "$work/attach.json" "$out/"
  step copy "${py[@]}" copy_apply.py "$work"
  cp "$work/copy.json" "$out/"
  for store in file memory; do
    step "freshness-$store" "${py[@]}" freshness.py "$work" "$store"
    cp "$work/freshness-$store.json" "$out/"
  done
fi
ls -la "$work" | tee "$out/files-$job.txt"
