#!/usr/bin/env bash
# Copy sqlite3-parser 0.17.0 from the cargo registry to vendor/ and make its printer put brackets
# around every expression. Only the printer changes, never the parser.
set -euo pipefail
cd "$(dirname "$0")"
src=$(find "${CARGO_HOME:-$HOME/.cargo}/registry/src" -maxdepth 2 -type d -name sqlite3-parser-0.17.0 2>/dev/null | head -1 || true)
if [ -z "$src" ]; then
  echo "sqlite3-parser-0.17.0 is not in the cargo registry: run 'cargo fetch' in parser-cost/s3p first" >&2
  exit 1
fi
rm -rf vendor
mkdir -p vendor
cp -r "$src" vendor/sqlite3-parser
patch -s -d vendor/sqlite3-parser -p1 < s3p-parens.patch
