#!/usr/bin/env bash
# The calibration study of humemdb#616: TPC-H SF0.1, SF1, SF10 and one million agent memories, DuckDB on 1, 2 and 4
# threads, 0, 100 and 10000 changes pending, the cost terms of the rule each measured alone.
# Timed: run it on a host that has nothing else running (the Tower queue), not on the laptop.
# Usage: bench/route-calibration/run.sh <work-dir> <results-dir> [reps]
# Needs: uv, cargo, about 4 GiB of disk per SF1, 40 GiB for SF10. DuckDB's thread count is its own `SET threads`; the value
# read back is in every line. No core pinning.
set -euo pipefail
work=${1:?usage: run.sh <work-dir> <results-dir> [reps]}
res=${2:?usage: run.sh <work-dir> <results-dir> [reps]}
reps=${3:-5}
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$work" "$res"
cargo build --release --locked --manifest-path "$here/Cargo.toml"
bin="$here/target/release/route-calibration"
for sf in 0.1 1 10; do
    uv run --no-project --with duckdb==2.0.1 python -I -B "$here/../duckdb-rebuild/make_fixture.py" "$work" 1000000 "$sf"
    for threads in 1 2 4; do
        for case in "tpch:tpch-sf$sf.db" "memories:memories-1000000.db"; do
            kind=${case%%:*}
            [ "$kind" = memories ] && [ "$sf" != 1 ] && continue
            cp "$work/${case#*:}" "$work/run.db"
            rm -f "$work/run.db-duckdb"* "$work/run.db-wal" "$work/run.db-shm"
            "$bin" "$work/run.db" "$kind" "$kind-sf$sf-t$threads" "$res/$kind-sf$sf-t$threads.jsonl" "$reps" 0,100,10000 "$threads"
        done
    done
done
uv run --no-project python -I -B "$here/summarize.py" "$res" | tee "$res/summary.md"
