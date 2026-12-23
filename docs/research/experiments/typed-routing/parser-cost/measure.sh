#!/usr/bin/env bash
# Release build (fat LTO, one codegen unit, 2 jobs) from an empty target directory of a program that
# parses one statement and prints the tree, for each parser and for an empty program (base).
#   BUILD_DIR=... bash measure.sh > ../results/measure-N.log
# BUILD_DIR is where the targets go (default: ./target). Set WRAP to run each build under a wrapper.
cd "$(dirname "$0")" || exit 1
BUILD_DIR=${BUILD_DIR:-$PWD/target}
for n in base s3p sqlp syql; do
  uptime
  t=$BUILD_DIR/par-$n
  rm -rf "$t"
  # the time is measured inside the wrapper, so waiting for it does not count
  CARGO_TARGET_DIR=$t CARGO_BUILD_JOBS=2 ${WRAP:-} bash -c "cd $n && cargo fetch -q && s=\$(date +%s.%N) && cargo build --release -q && e=\$(date +%s.%N) && echo TIME $n \$(echo \"\$e - \$s\" | bc)" || exit 1
  b=$t/release/$n
  cp "$b" "$t/stripped" && strip "$t/stripped"
  echo "SIZE $n $(stat -c %s "$b") stripped $(stat -c %s "$t/stripped")"
done
