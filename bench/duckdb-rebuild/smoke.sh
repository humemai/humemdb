#!/usr/bin/env bash
# Smallest-scale run of the cold-rebuild measurement (humemdb#22), the way CI runs it: tiny fixtures,
# one rebuild of each case, the row counts checked by the binary itself. Not a result.
# Usage: bench/duckdb-rebuild/smoke.sh <work-dir>
set -euo pipefail
work=${1:?usage: smoke.sh <work-dir>}
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$work"
uv run --no-project --with duckdb==2.0.1 python -I -B "$here/make_fixture.py" "$work" 10000 0.01
cargo build --release --locked --manifest-path "$here/Cargo.toml"
bin="$here/target/release"
for case in memories:memories-10000.db tpch:tpch-sf0.01.db; do
    "$bin/duckdb-rebuild" "$work/${case#*:}" "$work/${case%%:*}.duckdb" "${case%%:*}" "$work/${case%%:*}.json" 2
    cat "$work/${case%%:*}.json"
done
ls -l "$bin/duckdb-rebuild" "$bin/baseline"
