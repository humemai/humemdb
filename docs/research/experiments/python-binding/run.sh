#!/usr/bin/env bash
# Run every arm of bench.py with its pinned packages, one process per arm, on cores BENCH_CPUS.
#   ./run.sh WHEEL_DIR [ARM ...]      WHEEL_DIR is the OUT_DIR of build.sh
# Results go to results/<arm>.json (or BENCH_OUT) and the machine to machine.json there. On the laptop, run
# it in the heavy slot (see the note).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
wheels="${1:?wheel directory from build.sh}"
shift
if [ "$#" -gt 0 ]; then arms=("$@"); else arms=(sqlite3 apsw duckdb ladybug turso grafeo falkordblite probe probe-abi3); fi
export UV_PYTHON_PREFERENCE=only-managed
cpus="${BENCH_CPUS:-4-11}"
res="${BENCH_OUT:-$here/results}"
mkdir -p "$res"
uv run --no-project -p 3.14 python -I - "$cpus" > "$res/machine.json" <<'PY'
import json, glob, platform, sys, datetime
cpu = next((l.split(":", 1)[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name")), "?")
temps = [int(open(z + "/temp").read()) / 1000 for z in glob.glob("/sys/class/thermal/thermal_zone*")
         if open(z + "/type").read().strip() == "x86_pkg_temp"]
print(json.dumps({"date": datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d %H:%M UTC"), "cpu": cpu,
                  "cores": sys.argv[1], "kernel": platform.release(), "package_temp_c": temps}, indent=1))
PY
for arm in "${arms[@]}"; do
  case "$arm" in
    sqlite3) with=() ;;
    apsw) with=(--with apsw==3.54.1.0) ;;
    duckdb) with=(--with duckdb==2.0.1 --with pyarrow==26.0.1) ;;
    ladybug) with=(--with ladybug==0.23.1 --with pyarrow==26.0.1) ;;
    turso) with=(--with pyturso==0.8.4) ;;
    grafeo) with=(--with grafeo==0.6.3 --with pyarrow==26.0.1) ;;
    falkordblite) with=(--with falkordblite==0.13.0) ;;
    probe) with=(--with "$(ls "$wheels"/full/humemdb_probe-*.whl)" --with pyarrow==26.0.1) ;;
    probe-abi3) with=(--with "$(ls "$wheels"/abi3/humemdb_probe-*.whl)" --with pyarrow==26.0.1) ;;
    *) echo "unknown arm $arm" >&2; exit 2 ;;
  esac
  echo "== $arm" >&2
  if taskset -c "$cpus" uv run --no-project -p 3.14 "${with[@]}" python -I "$here/bench.py" "$arm" > "$res/$arm.json.new"; then
    mv "$res/$arm.json.new" "$res/$arm.json"
  else
    echo "arm $arm failed" >&2
    rm -f "$res/$arm.json.new"
  fi
done
