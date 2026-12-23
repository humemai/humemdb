#!/usr/bin/env bash
# Build SQLite's vec1 extension as a loadable extension for the search cases and tests (#85).
#
# vec1 is ext/vec1/vec1.c of the SQLite source release; it is not in the amalgamation that
# rusqlite bundles, so a library cannot build it into the caller's SQLite. This takes the release
# that libsqlite3-sys 0.40.0 bundles (3.54.1, see Cargo.lock), checks both archives against the
# hashes below, and writes target/vec1/vec1.so, which the conformance crate loads (or the path in
# HUMEMDB_VEC1). CI runs it the same way: bash crates/humemdb-conformance/tools/vec1.sh
set -euo pipefail

version=3540100 # SQLite 3.54.1
year=2026
src_sha=387e7f6cad4797b17848c07d453dc6606917bb356a6cfe5a3abafd38c240c71b
amalgamation_sha=0a9c8e34352dad46006aa82836d5383bff9dc6bc9ce5a60553c05aa30e6ad1f9

root=$(cd "$(dirname "$0")/../../.." && pwd)
out="$root/target/vec1"
if [ -f "$out/vec1.so" ] && [ "$(cat "$out/version" 2>/dev/null)" = "$version" ]; then
  echo "$out/vec1.so"
  exit 0
fi
mkdir -p "$out/dl"
cd "$out/dl"
for f in "sqlite-src-$version.zip" "sqlite-amalgamation-$version.zip"; do
  [ -f "$f" ] || curl -fsSLO --retry 5 --retry-all-errors --retry-delay 5 --connect-timeout 20 "https://sqlite.org/$year/$f"
done
printf '%s  %s\n%s  %s\n' \
  "$src_sha" "sqlite-src-$version.zip" \
  "$amalgamation_sha" "sqlite-amalgamation-$version.zip" | sha256sum -c --quiet
rm -rf "sqlite-src-$version" "sqlite-amalgamation-$version"
unzip -q "sqlite-src-$version.zip" "sqlite-src-$version/ext/vec1/vec1.c"
unzip -q "sqlite-amalgamation-$version.zip" "sqlite-amalgamation-$version/sqlite3.h" \
  "sqlite-amalgamation-$version/sqlite3ext.h"
cc -O2 -DNDEBUG -fPIC -shared -I"sqlite-amalgamation-$version" \
  "sqlite-src-$version/ext/vec1/vec1.c" -o "$out/vec1.so" -lm -lpthread
echo "$version" >"$out/version"
echo "$out/vec1.so"
