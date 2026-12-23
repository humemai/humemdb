#!/usr/bin/env bash
# Build the folder for the study root of the Tower from a commit of this repository:
#   make-kit.sh <commit> <dest-folder>      (dest must not exist; example: ~/humem-drill/repros/humemdb-filtered-timing-<date>)
# src/ is `git archive <commit> Cargo.toml Cargo.lock rust-toolchain.toml crates bench` (the workspace names members under bench/); the folder is hashed last.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(git -C "$HERE" rev-parse --show-toplevel)"
COMMIT="$(git -C "$REPO" rev-parse --verify "${1:?a commit}^{commit}")"
DEST="${2:?a destination}"
[ ! -e "$DEST" ] || { echo "$DEST exists: a kit is made once, never reused" >&2; exit 1; }
mkdir -p "$DEST/src"
git -C "$REPO" archive "$COMMIT" Cargo.toml Cargo.lock rust-toolchain.toml crates bench | tar -x -C "$DEST/src"
git -C "$REPO" show "$COMMIT:bench/filtered-vector-timing/kit/run_ab.sh" > "$DEST/run_ab.sh"
chmod +x "$DEST/run_ab.sh"
printf '%s\n' "$COMMIT" > "$DEST/COMMIT"
git -C "$REPO" show "$COMMIT:bench/filtered-vector-timing/kit/README.txt" | sed "s/@COMMIT@/$COMMIT/g" > "$DEST/README.txt"
(cd "$DEST" && find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS)
bash -n "$DEST/run_ab.sh"
echo "kit at $DEST, commit $COMMIT, $(wc -l < "$DEST/SHA256SUMS") files hashed"
