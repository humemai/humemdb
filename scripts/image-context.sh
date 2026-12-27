#!/usr/bin/env bash
# The context of crates/humemdb-server/Dockerfile: the two Linux (glibc) programs of a release,
# unpacked by platform, and the empty folder that becomes /data.
#
#   scripts/image-context.sh FILES_DIR CONTEXT_DIR
set -euo pipefail
[ $# -eq 2 ] || { echo "usage: scripts/image-context.sh FILES_DIR CONTEXT_DIR" >&2; exit 2; }
files=$1 context=$2
mkdir -p "$context/data"
for pair in amd64:x86_64 arm64:aarch64; do
  folder=$context/linux/${pair%:*}
  mkdir -p "$folder"
  tar -xzf "$files"/humemdb-*-"${pair#*:}"-unknown-linux-gnu.tar.gz -C "$folder" --strip-components=1
done
