#!/usr/bin/env bash
# The cost of the page map (#418), measured for two builds of humemdb-overhead (one from a tree
# without the page map, one with it), alternating the order in each repetition, on cores 0-3 at
# nice 10, with `perf stat` counting user and kernel instructions of each run.
#
#   bash bench/overhead/pagemap.sh OLD_BIN NEW_BIN WORKDIR OUTDIR [REPS]
#   uv run --no-project python bench/overhead/pagemap.py OUTDIR
#
# WORKDIR must be on a disk (not tmpfs): the commit and checkpoint cases sync. Both binaries are
# built from bench/overhead with the part `pagemap` (src/pagemap.rs).
set -euo pipefail

old=$1
new=$2
work=$3
out=$4
reps=${5:-5}
mkdir -p "$out" "$work"

bin() { if [ "$1" = old ]; then printf '%s' "$old"; else printf '%s' "$new"; fi; }

for b in old new; do
  rm -rf "$work/$b-pristine" "$work/$b-run"
  mkdir -p "$work/$b-pristine"
  taskset -c 0-3 nice -n 10 "$(bin "$b")" --part pagemap-setup --dir "$work/$b-pristine" --out "$out/setup-$b.jsonl"
done

# how much larger a file is with the checksums (the same rows, both ways; the build with the map)
mkdir -p "$work/size"
taskset -c 0-3 nice -n 10 "$new" --part pagemap-size --dir "$work/size" --out "$out/size-new.jsonl"
rm -rf "$work/size"

for case in ${CASES:-scan lookup commit checkpoint}; do
  for rep in $(seq 1 "$reps"); do
    if [ $((rep % 2)) -eq 0 ]; then order="old new"; else order="new old"; fi
    for b in $order; do
      rm -rf "$work/$b-run"
      cp -a "$work/$b-pristine" "$work/$b-run"
      sync
      perf stat -x, -e instructions:u,instructions:k,task-clock -o "$out/perf-$case-$b-$rep.txt" -- \
        taskset -c 0-3 nice -n 10 "$(bin "$b")" --part "pagemap-$case" --dir "$work/$b-run" --out "$out/$case-$b-$rep.jsonl"
    done
  done
done
rm -rf "$work/old-run" "$work/new-run"
