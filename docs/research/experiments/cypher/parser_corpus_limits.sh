#!/usr/bin/env bash
# Hostile inputs for the parser candidates, one process per (parser, input) on the default main
# thread stack, so a stack overflow is recorded as a crash and does not end the run.
# Usage: parser_corpus_limits.sh parser-corpus/target/release/parser-corpus > results/parser-corpus-limits.tsv
set -u
B=$1
printf 'parser\tinput\tsize\tverdict\n'
for p in decypher open-cypher opencypher relate-parser; do
  for spec in "nested 200" "nested 20000" "or 100" "or 500" "or 5000"; do
    set -- $spec
    out=$("$B" hostile "$p" "$1" "$2" 2>/dev/null)
    rc=$?
    if [ "$rc" -ne 0 ]; then
      printf '%s\t%s\t%s\tcrash (exit %s)\n' "$p" "$1" "$2" "$rc"
    else
      printf '%s\n' "$out" | head -n 1 | cut -f1-4
    fi
  done
done
