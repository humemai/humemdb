#!/usr/bin/env bash
# run.sh MINUTES OUT_DIR: the coverage-guided fuzz run of the target `compile` (#107). It builds the
# seed corpus from the conformance suites, fuzzes for MINUTES, and minimizes each crash that was
# found (a panic, an abort, a stack overflow, a hang of 10 s, or 3 GiB of memory) with `cargo fuzz
# tmin`. OUT_DIR gets `crashes/` (the minimized inputs and the originals), `corpus/`, and
# `fuzz.log`. Exit status 1 when there is a crash. Needs the nightly toolchain in $FUZZ_TOOLCHAIN
# and cargo-fuzz; the workflow installs both.
set -uo pipefail
minutes=${1:?minutes}
out=$(cd "$(dirname "${2:?out dir}")" && pwd)/$(basename "$2")
here=$(cd "$(dirname "$0")" && pwd)
tc=${FUZZ_TOOLCHAIN:?FUZZ_TOOLCHAIN, a nightly toolchain}
# nightly turns on the next trait solver, which does not compile diskann 0.64.0 (rust-lang/rust#160895). This is the
# solver of the stable compiler; it can go when a release of diskann compiles without it
export RUSTFLAGS="${RUSTFLAGS:-} -Znext-solver=coherence"
mkdir -p "$out/crashes" "$out/corpus"
( cd "$here" && cargo +"$tc" run -q --release --bin seed-corpus -- "$out/corpus" ) || exit 2
flags=(-timeout=10 -rss_limit_mb=3072 -max_len=4096)
cargo +"$tc" fuzz run --fuzz-dir "$here" compile "$out/corpus" -- "${flags[@]}" -max_total_time=$((minutes * 60)) \
  -artifact_prefix="$out/crashes/" > "$out/fuzz.log" 2>&1
status=$?
tail -n 5 "$out/fuzz.log"
found=0
for f in "$out"/crashes/crash-* "$out"/crashes/timeout-* "$out"/crashes/oom-* "$out"/crashes/slow-unit-*; do
  [ -f "$f" ] || continue
  found=$((found + 1))
  echo "crash: $f"
  # at most three are minimized, each for a minute at most (-max_len cannot be given to a minimization)
  if [ "$found" -le 3 ]; then
    # cargo-fuzz writes the result to artifacts/compile/minimized-from-<hash> in the fuzz directory
    cargo +"$tc" fuzz tmin --fuzz-dir "$here" compile "$f" -- -timeout=10 -rss_limit_mb=3072 -max_total_time=60 \
      >> "$out/fuzz.log" 2>&1 || true
    for m in "$here"/artifacts/compile/minimized-from-*; do
      [ -f "$m" ] && mv "$m" "$out/crashes/"
    done
  fi
done
[ "$found" -eq 0 ] && [ "$status" -eq 0 ]
