#!/usr/bin/env bash
# Timed study kit for the DuckDB integration questions (#22, #11). It runs through the Humem Tower queue, never by
# hand. The lane is chosen when the study is queued, and this script records it (HUMEM_HOST_LANE, HUMEM_HOST_CPUS and
# the Cpus_allowed_list it runs with). DuckDB takes as many threads as the process may run on (so a two-core compare
# lane runs it with 2 threads); HUMEMDB_DUCKDB_THREADS and HUMEMDB_DUCKDB_MEMORY override threads and memory limit.
# Rules, arms and repetitions: docs/research/duckdb-integration.md, section "Timed study kit".
# Usage: timed_study.sh WORKDIR OUTDIR [SF] [N] [REPS] [COPY_REPS]
# The data is built once (build.py, about 4 GB of peak memory at SF1) and kept as WORKDIR.pristine; every arm of every
# repetition starts from a byte copy of it, because every arm changes the files (the oracle's short write transactions
# add a probe table to both, and the copy and freshness arms apply changes).
set -euo pipefail
cd "$(dirname "$0")"
work=$1 out=$2 sf=${3:-1} n=${4:-1000000} reps=${5:-5} creps=${6:-3}
py=(uv run --no-project --python 3.13 --with apsw==3.54.1.0 --with duckdb==2.0.1 --with pyarrow python)
mkdir -p "$out"
pkg_temp() {
  local z
  for z in /sys/class/thermal/thermal_zone*; do
    if [ "$(cat "$z/type" 2>/dev/null)" = x86_pkg_temp ]; then cat "$z/temp"; return; fi
  done
  echo unknown
}
throttle_ms() { cat /sys/devices/system/cpu/cpu0/thermal_throttle/package_throttle_total_time_ms 2>/dev/null || echo unknown; }
# one line before and after each arm: the package temperature and the throttle time (a run that throttled is repeated)
mark() { printf '%s %s temp_mC=%s package_throttle_ms=%s\n' "$(date -u +%FT%TZ)" "$1" "$(pkg_temp)" "$(throttle_ms)" >> "$out/arms.txt"; }
fresh() { rm -rf "$work" && cp -a "$work.pristine" "$work"; }
{
  date -u +%FT%TZ; uname -r; nproc; free -h; lscpu | grep 'Model name'; grep Cpus_allowed_list /proc/self/status
  echo "lane ${HUMEM_HOST_LANE:-none} cpus ${HUMEM_HOST_CPUS:-none}"
  echo "HUMEMDB_DUCKDB_THREADS=${HUMEMDB_DUCKDB_THREADS:-} HUMEMDB_DUCKDB_MEMORY=${HUMEMDB_DUCKDB_MEMORY:-}"
  echo "sf $sf n $n reps $reps copy_reps $creps"
  echo "turbo_off $(cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null || echo unknown)"
  echo "governor $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)"
} > "$out/machine.txt"
mark build
"${py[@]}" build.py "$work" "$sf" "$n" > "$out/build.txt"
mark build-end
cp "$work/build.json" "$out/"
rm -rf "$work.pristine"
cp -a "$work" "$work.pristine"
for r in $(seq 1 "$reps"); do
  # A fresh process per repetition and arm; arms alternate their order between repetitions.
  if [ $((r % 2)) -eq 1 ]; then order="oracle attach"; else order="attach oracle"; fi
  for arm in $order; do
    fresh
    mark "$arm-$r"
    if [ "$arm" = oracle ]; then
      "${py[@]}" oracle.py "$work" > "$out/oracle-$r.txt"
      cp "$work/oracle.json" "$out/oracle-$r.json"
    else
      "${py[@]}" attach_arm.py "$work" > "$out/attach-$r.txt"
      cp "$work/attach.json" "$out/attach-$r.json"
    fi
    mark "$arm-$r-end"
  done
done
for r in $(seq 1 "$creps"); do
  fresh
  mark "copy-$r"
  "${py[@]}" copy_apply.py "$work" > "$out/copy-$r.txt"
  mark "copy-$r-end"
  cp "$work/copy.json" "$out/copy-$r.json"
  # the two freshness arms (catch up before each query, apply in the background once a second) swap order each time
  if [ $((r % 2)) -eq 1 ]; then forder=catchup,background; else forder=background,catchup; fi
  for store in file memory; do
    fresh
    mark "freshness-$store-$r"
    "${py[@]}" freshness.py "$work" "$store" "$forder" > "$out/freshness-$store-$r.txt"
    mark "freshness-$store-$r-end"
    cp "$work/freshness-$store.json" "$out/freshness-$store-$r.json"
  done
done
rm -rf "$work.pristine"
echo "end $(date -u +%FT%TZ)" >> "$out/machine.txt"
