#!/usr/bin/env bash
# Write the kit folder of the speed test (humemai/humemdb#945): every operation of audit.py for one commit, or for two commits side by side.
# Usage: bash make_kit.sh <40-hex commit> <target folder>
#        bash make_kit.sh <40-hex commit A> <40-hex commit B> <target folder>     (A = before, B = after)
# The audit.py is the one of the (last) commit and runs against every wheel. The folder gets run_ab.sh, summary.py, the audit of THAT
# commit, config.env (the pin) and SHA256SUMS over all of them. Nothing is built here: the `build` label builds the wheels.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
repo="$(git -C "$HERE" rev-parse --show-toplevel)"
usage='usage: make_kit.sh <commit> [<commit B>] <target folder>'
if [ "$#" = 3 ]; then commitA="${1:?$usage}"; shift; else commitA=""; fi
commit="${1:?$usage}"
target="${2:?$usage}"
[[ ! "$target" =~ ^[0-9a-f]{40}$ ]] || { echo "the target folder is missing: $usage" >&2; exit 2; }
for c in ${commitA:+"$commitA"} "$commit"; do
    [[ "$c" =~ ^[0-9a-f]{40}$ ]] || { echo "not a 40-hex commit: $c" >&2; exit 2; }
    git -C "$repo" cat-file -e "${c}^{commit}" || { echo "unknown commit $c (fetch first)" >&2; exit 2; }
done
[ ! -e "$target/SHA256SUMS" ] || { echo "refused: $target already holds a kit; use a new folder" >&2; exit 2; }
mkdir -p "$target"
cp "$HERE/run_ab.sh" "$HERE/summary.py" "$target/"
git -C "$repo" show "$commit:bench/overhead/python/audit.py" >"$target/audit.py"
# every operation of that audit.py: the names in its OPS table
only="$(sed -n '/^OPS = {/,/^}/s/^ *"\([a-z0-9]*\)": op_.*/\1/p' "$target/audit.py" | paste -sd, -)"
[ -n "$only" ] || { echo "no operations found in audit.py of $commit" >&2; exit 2; }
{
    printf '# the pin of this kit (written by make_kit.sh, not by hand)\n'
    printf 'K_COMMIT_A=%s\nK_COMMIT_B=%s\n' "$commitA" "$commit"
    printf 'K_REPO=https://github.com/humemai/humemdb\n'
    printf 'K_PYTHON=3.14\nK_MATURIN=1.16.0\n'
    printf 'K_ONLY=%s\nK_SCALE=full\n' "$only"
} >"$target/config.env"
(cd "$target" && sha256sum run_ab.sh summary.py audit.py config.env >SHA256SUMS)
echo "kit written to $target for ${commitA:+A $commitA, B }$commit"
