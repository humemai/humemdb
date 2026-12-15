#!/usr/bin/env bash
# Fetch ext/vec1/vec1.c and ext/misc/cksumvfs.c again from the SQLite source release named in
# PIN, check the archive against its SHA-256 there (as crates/humemdb-conformance/tools/vec1.sh
# does), and compare the files with the copies here (vec1/vec1.c and ../cksumvfs/cksumvfs.c).
# With --write, replace the copies and print the SHA-256 to put in PIN (vec1_sha256 and
# cksumvfs_sha256) when the release changes together with libsqlite3-sys.
#
#   bash crates/humemdb/vec1/update.sh           # check the copy
#   bash crates/humemdb/vec1/update.sh --write   # replace it
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
pin() { sed -n "s/^$1=//p" "$here/PIN"; }
version=$(pin version)
year=$(pin year)
src_sha=$(pin src_sha256)
vec1_sha=$(pin vec1_sha256)
vec1_up_sha=$(pin vec1_upstream_sha256)
cksum_sha=$(pin cksumvfs_sha256)

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
curl -fsSLO "https://sqlite.org/$year/sqlite-src-$version.zip"
printf '%s  %s\n' "$src_sha" "sqlite-src-$version.zip" | sha256sum -c --quiet
unzip -q "sqlite-src-$version.zip" "sqlite-src-$version/ext/vec1/vec1.c" "sqlite-src-$version/ext/misc/cksumvfs.c"
fetched="sqlite-src-$version/ext/vec1/vec1.c"
cksum="sqlite-src-$version/ext/misc/cksumvfs.c"
printf '%s  %s\n' "$vec1_up_sha" "$fetched" | sha256sum -c --quiet
# vec1.c is the release file with underflow.patch applied (humemdb #601)
patched="$work/vec1.patched.c"
cp "$fetched" "$patched"
patch -s "$patched" "$here/underflow.patch"
if [ "${1:-}" = "--write" ]; then
  cp "$patched" "$here/vec1.c"
  cp "$cksum" "$here/../cksumvfs/cksumvfs.c"
  echo "vec1_sha256=$(sha256sum "$here/vec1.c" | cut -d' ' -f1)"
  echo "cksumvfs_sha256=$(sha256sum "$here/../cksumvfs/cksumvfs.c" | cut -d' ' -f1)"
  exit 0
fi
cmp "$patched" "$here/vec1.c"
printf '%s  %s\n' "$vec1_sha" "$here/vec1.c" | sha256sum -c --quiet
cmp "$cksum" "$here/../cksumvfs/cksumvfs.c"
printf '%s  %s\n' "$cksum_sha" "$here/../cksumvfs/cksumvfs.c" | sha256sum -c --quiet
echo "vec1/vec1.c is ext/vec1/vec1.c, and cksumvfs/cksumvfs.c is ext/misc/cksumvfs.c, of SQLite source release $version"
