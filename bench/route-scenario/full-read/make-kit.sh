#!/usr/bin/env bash
# Build the kit folder from a commit: make-kit.sh <commit> <dest-folder> (dest must not exist).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(git -C "$HERE" rev-parse --show-toplevel)"
COMMIT="$(git -C "$REPO" rev-parse --verify "${1:?a commit}^{commit}")"
DEST="${2:?a destination}"
[ ! -e "$DEST" ] || { echo "$DEST exists: a kit is made once, never reused" >&2; exit 1; }
mkdir -p "$DEST/src"
# a member of the workspace since 0.8.0
members=(); [ -z "$(git -C "$REPO" ls-tree "$COMMIT" bench/vector-index)" ] || members=(bench/vector-index)
git -C "$REPO" archive "$COMMIT" Cargo.toml Cargo.lock rust-toolchain.toml README.md LICENSE crates bench/route-scenario bench/overhead bench/crash bench/fuzz "${members[@]}" | tar -x -C "$DEST/src"
for f in kit/run_ab.sh kit/config.env full_read.py; do git -C "$REPO" show "$COMMIT:bench/route-scenario/full-read/$f" >"$DEST/${f#kit/}"; done
chmod +x "$DEST/run_ab.sh"
printf '%s\n' "$COMMIT" >"$DEST/COMMIT"
(cd "$DEST" && find . -type f ! -name SHA256SUMS | sort | xargs sha256sum >SHA256SUMS)
bash -n "$DEST/run_ab.sh"
echo "kit at $DEST, commit $COMMIT"
