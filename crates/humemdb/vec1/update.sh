#!/usr/bin/env bash
# Fetch ext/vec1/vec1.c and ext/misc/cksumvfs.c again from the SQLite source release named in
# PIN, check the archive against its SHA-256 there (as crates/humemdb-conformance/tools/vec1.sh
# does), and compare vec1/vec1.c with its copy here. ../cksumvfs/cksumvfs.c is the upstream file
# with the page map added (#418), so only the upstream file's hash is checked (PIN,
# cksumvfs_upstream_sha256). With --write, replace vec1.c, print the SHA-256 to put in PIN
# (vec1_sha256, cksumvfs_upstream_sha256) when the release changes together with libsqlite3-sys,
# and keep the new upstream cksumvfs.c in ./cksumvfs.upstream.c to port its changes by hand.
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
cksum_sha=$(pin cksumvfs_upstream_sha256)

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
curl -fsSLO "https://sqlite.org/$year/sqlite-src-$version.zip"
printf '%s  %s\n' "$src_sha" "sqlite-src-$version.zip" | sha256sum -c --quiet
unzip -q "sqlite-src-$version.zip" "sqlite-src-$version/ext/vec1/vec1.c" "sqlite-src-$version/ext/misc/cksumvfs.c"
fetched="sqlite-src-$version/ext/vec1/vec1.c"
cksum="sqlite-src-$version/ext/misc/cksumvfs.c"
if [ "${1:-}" = "--write" ]; then
  cp "$fetched" "$here/vec1.c"
  cp "$cksum" "$OLDPWD/cksumvfs.upstream.c"
  echo "vec1_sha256=$(sha256sum "$here/vec1.c" | cut -d' ' -f1)"
  echo "cksumvfs_upstream_sha256=$(sha256sum "$cksum" | cut -d' ' -f1)"
  echo "port the changes of cksumvfs.upstream.c (kept in the directory you ran this from) into crates/humemdb/cksumvfs/cksumvfs.c by hand"
  exit 0
fi
cmp "$fetched" "$here/vec1.c"
printf '%s  %s\n' "$vec1_sha" "$here/vec1.c" | sha256sum -c --quiet
printf '%s  %s\n' "$cksum_sha" "$cksum" | sha256sum -c --quiet
echo "vec1/vec1.c is ext/vec1/vec1.c of SQLite source release $version, and the upstream cksumvfs.c of that release is the one PIN names"
