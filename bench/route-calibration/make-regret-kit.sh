#!/usr/bin/env bash
# Build the folder for the study root of the Tower from a commit of this repository:
#   make-regret-kit.sh <commit> <dest-folder>      (dest must not exist)
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(git -C "$HERE" rev-parse --show-toplevel)"
COMMIT="$(git -C "$REPO" rev-parse --verify "${1:?a commit}^{commit}")"
DEST="${2:?a destination}"
[ ! -e "$DEST" ] || { echo "$DEST exists: a kit is made once, never reused" >&2; exit 1; }
mkdir -p "$DEST/src"
git -C "$REPO" archive "$COMMIT" Cargo.toml Cargo.lock rust-toolchain.toml crates bench/route-calibration \
    bench/duckdb-rebuild/make_fixture.py bench/agent-tasks/schema.json bench/agent-tasks/fixtures.json \
    bench/agent-tasks/tasks.jsonl bench/agent-tasks/heldout/fixtures.json bench/agent-tasks/heldout/tasks.jsonl \
    bench/agent-tasks/gate | tar -x -C "$DEST/src"
git -C "$REPO" show "$COMMIT:bench/route-calibration/regret/run_ab.sh" >"$DEST/run_ab.sh"
git -C "$REPO" show "$COMMIT:bench/route-calibration/regret/README.md" >"$DEST/README.md"
chmod +x "$DEST/run_ab.sh"
printf '%s\n' "$COMMIT" >"$DEST/COMMIT"
(cd "$DEST" && find . -type f ! -name SHA256SUMS | sort | xargs sha256sum >SHA256SUMS)
bash -n "$DEST/run_ab.sh"
echo "kit at $DEST, commit $COMMIT, $(wc -l <"$DEST/SHA256SUMS") files hashed"
