#!/usr/bin/env bash
# Smallest scale of the graph-scale harness (humemdb#429), the way CI runs it: 2,000 nodes, every design, one
# repetition with a few samples, the schema-growth arm at 100 types, then the report. It fails when the designs
# disagree on an answer (rule V5 of report.py). Not a result: no timing claim is made from it.
# Usage: bench/graph-scale/smoke.sh <work-dir>
set -euo pipefail
work=${1:?usage: smoke.sh <work-dir>}
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$work"
cargo build --release --locked --manifest-path "$here/Cargo.toml"
bin="$here/target/release/graph-scale"
res="$work/results.jsonl"
rm -f "$res" "$work/growth.jsonl"
for d in a b-json b-jsonb b-genstored b-genvirtual b-typed c c2 b-eav b-intern b-relprop b-first b-ml b-adj c-gid c2-adj b-sup-0 b-sup-50 b-sup-90; do
    "$bin" make "$d" 2000 "$work/$d.db"
    case "$d" in
    b-sup-*) variants="$d-full $d-partial" ;;
    *) variants="$d" ;;
    esac
    for v in $variants; do
        cp "$work/$d.db" "$work/run.db"
        "$bin" run "$work/run.db" "$v" 2000 sql main-1 "$res" --k-scale 0.02
        rm -f "$work/run.db" "$work/run.db-wal" "$work/run.db-shm"
    done
done
cp "$work/a.db" "$work/run.db"
"$bin" run "$work/run.db" a 2000 hdb main-1 "$res" --k-scale 0.02
rm -f "$work/run.db" "$work/run.db-wal" "$work/run.db-shm"
for d in a b-json c c2; do
    "$bin" make-growth "$d" 100 2000 "$work/g-$d.db"
    "$bin" growth "$work/g-$d.db" "$d" 100 2000 main-1 "$work/growth.jsonl"
done
uv run --no-project python -I -B "$here/report.py" "$res" --growth "$work/growth.jsonl" >"$work/report.md"
cat "$work/report.md"
grep -q '^V5 answers: all designs agree' "$work/report.md"
