#!/usr/bin/env bash
# make-kit.sh <commit> <dest>: the kit folder, from <commit> only (nothing from the checkout).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(git -C "$HERE" rev-parse --show-toplevel)"
COMMIT="$(git -C "$REPO" rev-parse --verify "${1:?a commit}^{commit}")"
DEST="${2:?a destination}"
E=docs/research/experiments/duckdb-settings
[ ! -e "$DEST" ] || { echo "$DEST exists: a kit is made once, never reused" >&2; exit 1; }
mkdir -p "$DEST"
git -C "$REPO" show "$COMMIT:$E/run_ab.sh" > "$DEST/run_ab.sh"
{ echo "HUMEMDB_SHA=$COMMIT"; git -C "$REPO" show "$COMMIT:$E/config.env"; } > "$DEST/config.env"
git -C "$REPO" show "$COMMIT:$E/README.txt" | sed "s/@COMMIT@/$COMMIT/" > "$DEST/README.txt"
chmod +x "$DEST/run_ab.sh"
(cd "$DEST" && sha256sum run_ab.sh config.env README.txt > SHA256SUMS)
bash -n "$DEST/run_ab.sh"
echo "kit at $DEST, commit $COMMIT"
