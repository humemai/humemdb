#!/usr/bin/env bash
# Untimed smoke of the calibration kit at the smallest scale (TPC-H SF0.01, 10000 memories), one repetition: asserts that
# scored cells exist. Not a result. Usage: bench/route-calibration/smoke.sh <work-dir>
set -euo pipefail
work=${1:?usage: smoke.sh <work-dir>}
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$work"
uv run --no-project --with duckdb==2.0.1 python -I -B "$here/../duckdb-rebuild/make_fixture.py" "$work" 10000 0.01
cargo build --release --locked --manifest-path "$here/Cargo.toml"
bin="$here/target/release/route-calibration"
for case in tpch:tpch-sf0.01.db memories:memories-10000.db; do
    kind=${case%%:*}
    cp "$work/${case#*:}" "$work/smoke.db"
    rm -f "$work"/smoke.db-duckdb* "$work/smoke.db-wal" "$work/smoke.db-shm"
    "$bin" "$work/smoke.db" "$kind" "$kind-smoke" "$work/$kind-smoke.jsonl" 1 0,100 2
done
grep -h '"kind":"done"' "$work"/*-smoke.jsonl
uv run --no-project python -I -B "$here/summarize.py" "$work/tpch-smoke.jsonl" "$work/memories-smoke.jsonl"
