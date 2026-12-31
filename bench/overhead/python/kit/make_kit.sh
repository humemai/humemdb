#!/usr/bin/env bash
# Write the kit folder of the speed test (humemai/humemdb#945): selected operations of audit.py for one commit, or for two commits side by side.
# Usage: bash make_kit.sh [--only writes,vec] <40-hex commit A> [<40-hex commit B>] <target folder>
# The audit.py is the one of the (last) commit and runs against every wheel. The folder gets run_ab.sh, summary.py, the audit of THAT
# commit, config.env (the pin) and SHA256SUMS over all of them. Nothing is built here: the `build` label builds the wheels.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
repo="$(git -C "$HERE" rev-parse --show-toplevel)"
usage='usage: make_kit.sh [--only op,op,...] <commit> [<commit B>] <target folder>'
requested=
if [[ ${1:-} == --only ]]; then
    [[ -n ${2:-} ]] || { echo "$usage" >&2; exit 2; }
    requested=$2
    shift 2
elif [[ $# -ge 2 && ${*: -2:1} == --only ]]; then
    [[ -n ${!#} ]] || { echo "$usage" >&2; exit 2; }
    requested=${!#}
    set -- "${@:1:$#-2}"
fi
[[ $# == 2 || $# == 3 ]] || { echo "$usage" >&2; exit 2; }
if [ "$#" = 3 ]; then commitA="${1:?$usage}"; shift; else commitA=""; fi
commit="${1:?$usage}"
target="${2:?$usage}"
[[ $target != --only ]] || { echo "$usage" >&2; exit 2; }
[[ ! "$target" =~ ^[0-9a-f]{40}$ ]] || { echo "the target folder is missing: $usage" >&2; exit 2; }
for c in ${commitA:+"$commitA"} "$commit"; do
    [[ "$c" =~ ^[0-9a-f]{40}$ ]] || { echo "not a 40-hex commit: $c" >&2; exit 2; }
    git -C "$repo" cat-file -e "${c}^{commit}" || { echo "unknown commit $c (fetch first)" >&2; exit 2; }
done
[ ! -e "$target/SHA256SUMS" ] || { echo "refused: $target already holds a kit; use a new folder" >&2; exit 2; }
# Check exact OPS names from the pinned audit before creating any files.
audit="$commit:bench/overhead/python/audit.py"
operations=$(git -C "$repo" show "$audit" | sed -n '/^OPS = {/,/^}/s/^ *"\([a-z0-9]*\)": op_.*/\1/p' | paste -sd, -)
[ -n "$operations" ] || { echo "no operations found in audit.py of $commit" >&2; exit 2; }
# Date comparisons, the server, and the stdio forwarder need newer wheels.
defaults=",$operations,"
defaults=${defaults/,http,/,}
defaults=${defaults/,mcp,/,}
defaults=${defaults/,dates,/,}
defaults=${defaults/,point,/,}
defaults=${defaults#,}
only=${requested:-${defaults%,}}
[[ -n $only ]] || { echo "no embedded operations found" >&2; exit 2; }
if [[ $requested == server ]]; then
    git -C "$repo" cat-file -e "$commit:bench/overhead/python/kit/server.py" || exit 2
elif [[ -n $requested ]]; then
    [[ $only =~ ^[a-z0-9]+(,[a-z0-9]+)*$ ]] || { echo "--only needs a comma-separated list of names" >&2; exit 2; }
    IFS=, read -r -a names <<<"$only"
    seen=
    for op in "${names[@]}"; do
        [[ ,$operations, == *",$op,"* ]] || { echo "unknown operation $op (known: $operations)" >&2; exit 2; }
        [[ ,$seen, != *",$op,"* ]] || { echo "duplicate operation $op" >&2; exit 2; }
        seen+=",$op"
    done
fi
mkdir -p "$target"
cp "$HERE/run_ab.sh" "$HERE/summary.py" "$target/"
git -C "$repo" show "$audit" >"$target/audit.py"
files=(run_ab.sh summary.py audit.py config.env)
if [[ $only == server ]]; then
    git -C "$repo" show "$commit:bench/overhead/python/kit/server.py" >"$target/server.py"
    files+=(server.py)
fi
{
    printf '# the pin of this kit (written by make_kit.sh, not by hand)\n'
    printf 'K_COMMIT_A=%s\nK_COMMIT_B=%s\n' "$commitA" "$commit"
    printf 'K_REPO=https://github.com/humemai/humemdb\n'
    printf 'K_PYTHON=3.14\nK_MATURIN=1.16.0\n'
    printf 'K_ONLY=%s\nK_SCALE=full\n' "$only"
} >"$target/config.env"
(cd "$target" && sha256sum "${files[@]}" >SHA256SUMS)
echo "kit written to $target for ${commitA:+A $commitA, B }$commit"
