#!/usr/bin/env bash
# Fetch ext/misc/cksumvfs.c again from the SQLite source release named in PIN, check the archive
# against its SHA-256 there, and compare the file with the copy here. With --write, replace the copy
# and print the SHA-256 to put in PIN (cksumvfs_sha256) when the release changes together with
# libsqlite3-sys.
#
#   bash crates/humemdb/cksumvfs/update.sh           # check the copy
#   bash crates/humemdb/cksumvfs/update.sh --write   # replace it
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
pin() { sed -n "s/^$1=//p" "$here/PIN"; }
version=$(pin version)
year=$(pin year)
src_sha=$(pin src_sha256)
cksum_sha=$(pin cksumvfs_sha256)

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
curl -fsSLO "https://sqlite.org/$year/sqlite-src-$version.zip"
printf '%s  %s\n' "$src_sha" "sqlite-src-$version.zip" | sha256sum -c --quiet
unzip -q "sqlite-src-$version.zip" "sqlite-src-$version/ext/misc/cksumvfs.c"
cksum="sqlite-src-$version/ext/misc/cksumvfs.c"
if [ "${1:-}" = "--write" ]; then
  cp "$cksum" "$here/cksumvfs.c"
  echo "cksumvfs_sha256=$(sha256sum "$here/cksumvfs.c" | cut -d' ' -f1)"
  exit 0
fi
cmp "$cksum" "$here/cksumvfs.c"
printf '%s  %s\n' "$cksum_sha" "$here/cksumvfs.c" | sha256sum -c --quiet
echo "cksumvfs/cksumvfs.c is ext/misc/cksumvfs.c of SQLite source release $version"
