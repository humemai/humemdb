#!/usr/bin/env bash
# Build SQLite's vec1 extension as a loadable extension for the search cases and tests (#85).
#
# vec1 is ext/vec1/vec1.c of the SQLite source release; it is not in the amalgamation that
# rusqlite bundles, so a library cannot build it into the caller's SQLite. This takes the release
# that libsqlite3-sys 0.41.0 bundles (3.55.0, see Cargo.lock), checks both archives against the
# hashes below, and writes target/vec1/vec1.so, which the conformance crate loads (or the path in
# HUMEMDB_VEC1). CI runs it the same way: bash crates/humemdb-conformance/tools/vec1.sh
set -euo pipefail

version=3550000 # SQLite 3.55.0
year=2026
src_sha=253298b330bb5c78035db3334610b7aad3f03f92f6079a667ab22d58e3c91a8f
amalgamation_sha=c3408626159420e3096ff78825648787eb92e3e1250ecbae1ea096cfeb1fd782

root=$(cd "$(dirname "$0")/../../.." && pwd)
out="$root/target/vec1"
if [ -f "$out/vec1.so" ] && [ "$(cat "$out/version" 2>/dev/null)" = "$version" ]; then
  echo "$out/vec1.so"
  exit 0
fi
mkdir -p "$out/dl"
cd "$out/dl"
# A download goes to a .part file that is renamed when it is complete, so an interrupted download
# never keeps the final name. Five tries with a wait, as scripts/install-uv.sh does; the loop is
# here because curl older than 7.71 has no --retry-all-errors and this script runs on developers' machines.
fetch() {
  try=1
  while [ "$try" -le 5 ]; do
    if curl -fsSL --connect-timeout 20 --max-time 60 -o "$1.part" "https://sqlite.org/$year/$1"; then
      mv "$1.part" "$1"
      return 0
    fi
    rm -f "$1.part"
    if [ "$try" -lt 5 ]; then
      sleep $((try * 5))
    fi
    try=$((try + 1))
  done
  echo "vec1.sh: could not download $1 after 5 tries" >&2
  return 1
}
for f in "sqlite-src-$version.zip" "sqlite-amalgamation-$version.zip"; do
  [ -f "$f" ] || fetch "$f"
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
