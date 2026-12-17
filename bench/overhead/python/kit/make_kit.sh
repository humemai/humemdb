#!/usr/bin/env bash
# Write the kit folder of the Python overhead rerun (humemai/humemdb#575) for one pinned main commit.
# Usage: bash make_kit.sh <40-hex commit> <target folder>
# The folder gets run_ab.sh, summary.py, the audit and report of THAT commit, the committed run of #575 as the prior
# (prior-r2.jsonl), config.env (the pin) and SHA256SUMS over all of them. Nothing is built here: the `build` label builds the wheel.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
repo="$(git -C "$HERE" rev-parse --show-toplevel)"
commit="${1:?usage: make_kit.sh <40-hex commit> <target folder>}"
target="${2:?usage: make_kit.sh <40-hex commit> <target folder>}"
[[ "$commit" =~ ^[0-9a-f]{40}$ ]] || { echo "not a 40-hex commit: $commit" >&2; exit 2; }
git -C "$repo" cat-file -e "${commit}^{commit}" || { echo "unknown commit $commit (fetch first)" >&2; exit 2; }
[ ! -e "$target/SHA256SUMS" ] || { echo "refused: $target already holds a kit; use a new folder" >&2; exit 2; }
mkdir -p "$target"
cp "$HERE/run_ab.sh" "$HERE/summary.py" "$target/"
git -C "$repo" show "$commit:bench/overhead/python/audit.py" >"$target/audit.py"
git -C "$repo" show "$commit:bench/overhead/python/results/audit-20261215-r2/results.jsonl" >"$target/prior-r2.jsonl"
{
    printf '# the pin of this kit (written by make_kit.sh, not by hand)\n'
    printf 'K_COMMIT=%s\n' "$commit"
    printf 'K_REPO=https://github.com/humemai/humemdb\n'
    printf 'K_PYTHON=3.14\nK_MATURIN=1.16.0\n'
    printf '# operations of the audit that every audit-rN label runs: the Cypher writes of #575 (cypher: autocommit, SET, MERGE, DELETE, schema tables; cypher2: CREATE in a transaction, UNWIND)\n'
    printf 'K_ONLY=cypher,cypher2\nK_SCALE=full\nK_SMOKE_ONLY=cypher,cypher2\n'
    printf 'K_CPUS=0-1\n'
} >"$target/config.env"
(cd "$target" && sha256sum run_ab.sh summary.py audit.py prior-r2.jsonl config.env >SHA256SUMS)
echo "kit written to $target for $commit"
