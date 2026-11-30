#!/usr/bin/env bash
# Timed study kit for the DuckDB integration questions. Not run yet: it goes through the Humem Tower queue on the
# mini's solo lane (cores 0-11, nothing beside it), never by hand. Rules, arms and repetitions:
# docs/research/duckdb-integration.md, section "Timed study kit".
# Usage: timed_study.sh WORKDIR OUTDIR [SF] [N] [REPS]
set -euo pipefail
cd "$(dirname "$0")"
work=$1 out=$2 sf=${3:-1} n=${4:-1000000} reps=${5:-5}
py=(uv run --no-project --python 3.13 --with apsw==3.54.1.0 --with duckdb==2.0.1 --with pyarrow python)
mkdir -p "$out"
{ date -u +%FT%TZ; uname -r; nproc; free -h; lscpu | grep 'Model name'; cat /proc/self/status | grep Cpus_allowed_list; } > "$out/machine.txt"
"${py[@]}" build.py "$work" "$sf" "$n" > "$out/build.txt"
cp "$work/build.json" "$out/"
for r in $(seq 1 "$reps"); do
  # A fresh process per repetition and arm; arms alternate their order between repetitions.
  if [ $((r % 2)) -eq 1 ]; then order="oracle attach"; else order="attach oracle"; fi
  for arm in $order; do
    if [ "$arm" = oracle ]; then
      "${py[@]}" oracle.py "$work" > "$out/oracle-$r.txt"
      cp "$work/oracle.json" "$out/oracle-$r.json"
    else
      "${py[@]}" attach_arm.py "$work" > "$out/attach-$r.txt"
      cp "$work/attach.json" "$out/attach-$r.json"
    fi
  done
done
for r in $(seq 1 3); do
  "${py[@]}" build.py "$work" "$sf" "$n" > "$out/rebuild-$r.txt"
  "${py[@]}" copy_apply.py "$work" > "$out/copy-$r.txt"
  cp "$work/copy.json" "$out/copy-$r.json"
  for store in file memory; do
    "${py[@]}" freshness.py "$work" "$store" > "$out/freshness-$store-$r.txt"
    cp "$work/freshness-$store.json" "$out/freshness-$store-$r.json"
  done
done
