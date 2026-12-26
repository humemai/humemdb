#!/usr/bin/env bash
# Write the kit folder of the vector index measurements (humemai/humemdb#1081) for one commit of the new index (arm B).
# Usage: bash make_kit.sh <40-hex commit of B> <target folder>
# The kit's scripts are those of HEAD of this checkout. The `build` label of the kit builds B's wheel; A is the published 0.7.0.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
repo="$(git -C "$HERE" rev-parse --show-toplevel)"
usage='usage: make_kit.sh <commit> <target folder>'
commit="${1:?$usage}"
target="${2:?$usage}"
[[ "$commit" =~ ^[0-9a-f]{40}$ ]] || { echo "not a 40-hex commit: $commit" >&2; exit 2; }
git -C "$repo" cat-file -e "${commit}^{commit}" || { echo "unknown commit $commit (fetch first)" >&2; exit 2; }
[ ! -e "$target/SHA256SUMS" ] || { echo "refused: $target already holds a kit; use a new folder" >&2; exit 2; }
mkdir -p "$target"
for f in run_ab.sh measure.py summary.py; do git -C "$repo" show "HEAD:bench/vector-index/kit/$f" >"$target/$f"; done
{
    printf '# the pin of this kit (written by make_kit.sh, not by hand)\n'
    printf 'K_COMMIT_B=%s\nK_REPO=${K_REPO:-https://github.com/humemai/humemdb}\nK_PYTHON=3.14\nK_MATURIN=1.16.0\nK_NUMPY=2.3.5\n' "$commit"
    printf 'K_WHEEL_A_URL=https://files.pythonhosted.org/packages/d9/1d/9136af03f7ad9b81efb5d7102cfb9d51a762c302aeb7fdc81079936d8716/humemdb-0.7.0-cp311-abi3-manylinux_2_28_x86_64.whl\n'
    printf 'K_WHEEL_A_SHA256=87358d8064d1c474371ff43617aa5b2d9077ad51e3e761362cd9f92cd661c6f9\n'
    # Cohere embeddings of Wikipedia, 768 numbers each (the other sizes are made with a fixed seed)
    printf 'K_DATA=${K_DATA:-$HOME/build-scratch/mmdb-data/vectors/wiki-cohere-768}\n'
    printf 'K_BASE_SHA256=57b355849f913305452c8d93a6a271334eb9bd36fef622395bae9e4a8515b9c4\n'
    printf 'K_QUERIES_SHA256=b695b4e50b09a3eecdbb678f0548eabcc5b3bcd9e9a618a0153db218ee5ceffe\n'
    cases=""
    for n in 10000 100000 250000; do for dim in 384 768; do for m in cosine l2; do cases+="$n:$dim:$m "; done; done; done
    printf 'K_CASES="%s"\n' "${cases% }"
    printf 'K_CASES_WRITE="10000:768:cosine 100000:384:cosine 100000:768:cosine 250000:768:cosine"\n'
    printf 'K_CASES_CHURN="100000:768:cosine 250000:768:cosine"\n'
    printf 'K_CASE_CONVERT=100000:384:cosine\nK_SECONDS=10\n'
} >"$target/config.env"
(cd "$target" && sha256sum run_ab.sh measure.py summary.py config.env >SHA256SUMS)
echo "kit written to $target for B = $commit"
