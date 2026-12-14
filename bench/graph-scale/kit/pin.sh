#!/usr/bin/env bash
# hdb429 graph-scale kit, local build: pin the humemdb checkout at a commit, build bench/graph-scale from it on the laptop's
# build cores (0-3 under a 6 GB cap, nice 10, the release of rust-toolchain.toml) and write config.env (the run reads it; never
# edit it by hand) and build-info.txt. Fixtures are built by make_fixtures.sh with that binary.
# Usage: bash pin.sh <40-hex commit>
# (kit.env: copy kit.env.example and edit it first; provenance.txt is written by hand.)
# Then: bash make_fixtures.sh (writes fixtures.sha256), and refresh SHA256SUMS:
#   sha256sum run_ab.sh config.env kit.env lanes_idle.py pin.sh make_fixtures.sh fixtures.sha256 build-info.txt provenance.txt >SHA256SUMS
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
commit="${1:?usage: pin.sh <40-hex commit>}"
[[ "$commit" =~ ^[0-9a-f]{40}$ ]] || { echo "not a 40-hex commit: $commit" >&2; exit 2; }
export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"
repo="$HOME/repos/humemai/humemdb"
base="$HOME/build-scratch/hdb429-kit2"
kit="$(basename "$HERE")"
tree="$base/pinned"
target="$base/pinned-target"
mkdir -p "$base"
git -C "$repo" cat-file -e "${commit}^{commit}"
[ -d "$tree" ] || git -C "$repo" worktree add --detach "$tree" "$commit"
[ "$(git -C "$tree" rev-parse HEAD)" = "$commit" ] || { echo "$tree is not at $commit" >&2; exit 2; }
[ -z "$(git -C "$tree" status --porcelain)" ] || { echo "$tree has local changes" >&2; exit 2; }
(cd "$tree" && CARGO_TARGET_DIR="$target" systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 nice -n 10 taskset -c 0-3 cargo build -j 4 --release --locked --manifest-path bench/graph-scale/Cargo.toml)
bin="$target/release/graph-scale"
sum="$(sha256sum "$bin" | cut -d' ' -f1)"
{
    echo "commit $commit"
    echo "source $tree"
    echo "built on $(hostname), $(uname -srm), cores 0-3 under a 6 GB cap, nice 10"
    (cd "$tree" && rustc -vV)
    gcc --version | head -1
    echo "sha256 $sum"
} >"$HERE/build-info.txt"
{
    printf '# the pinned humemdb checkout and its binary (written by pin.sh, not by hand)\n'
    printf 'G_COMMIT=%q\nG_TREE=%q\nG_TARGET=%q\nG_BIN_SHA256=%q\n' "$commit" "$tree" "$target" "$sum"
    printf 'G_DATA=%q\nG_WORK=%q\n' "$base/fixtures" "$base/work-$kit"
} >"$HERE/config.env.new"
mv "$HERE/config.env.new" "$HERE/config.env"
echo "pinned $commit; binary sha256 $sum"
