#!/usr/bin/env bash
# Build the folder for the study root of the Tower from a commit of this repository:
#   make-catchup-kit.sh <commit> <dest-folder>      (dest must not exist; example: ~/humem-drill/repros/humemdb-route-catchup-<date>)
# src/ is `git archive <commit> Cargo.toml Cargo.lock rust-toolchain.toml crates bench/route-calibration`; the folder is hashed last.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(git -C "$HERE" rev-parse --show-toplevel)"
COMMIT="$(git -C "$REPO" rev-parse --verify "${1:?a commit}^{commit}")"
DEST="${2:?a destination}"
[ ! -e "$DEST" ] || { echo "$DEST exists: a kit is made once, never reused" >&2; exit 1; }
mkdir -p "$DEST/src"
git -C "$REPO" archive "$COMMIT" Cargo.toml Cargo.lock rust-toolchain.toml crates bench/route-calibration | tar -x -C "$DEST/src"
for f in run_ab.sh config.env; do git -C "$REPO" show "$COMMIT:bench/route-calibration/kit/$f" > "$DEST/$f"; done
chmod +x "$DEST/run_ab.sh"
printf '%s\n' "$COMMIT" > "$DEST/COMMIT"
git -C "$REPO" show "$COMMIT:bench/route-calibration/kit/README.txt" | sed "s/@COMMIT@/$COMMIT/" > "$DEST/README.txt"
(cd "$DEST" && find . -type f ! -name SHA256SUMS | sort | xargs sha256sum > SHA256SUMS)
bash -n "$DEST/run_ab.sh"
echo "kit at $DEST, commit $COMMIT, $(wc -l < "$DEST/SHA256SUMS") files hashed"
