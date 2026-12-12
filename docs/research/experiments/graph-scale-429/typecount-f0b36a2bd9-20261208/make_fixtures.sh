#!/usr/bin/env bash
# Build the masters of this kit with the pinned binary (deterministic: the same bytes every time; fixtures.sha256 is the
# check), read-only. They are not in the notes repository (several GB); this script rebuilds them. A fixture that exists
# is kept. Usage: bash make_fixtures.sh
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=config.env
. "$HERE/config.env"
# shellcheck source=kit.env
. "$HERE/kit.env"
mkdir -p "$G_DATA"
bin="$G_TARGET/release/graph-scale"
names=()
for n in $G_SIZES; do
    for d in $G_DESIGNS ${G_AA:-}; do
        f="$G_DATA/$d-$n.db"
        [ -f "$f" ] || { "$bin" make "$d" "$n" "$f.tmp" && mv "$f.tmp" "$f" && chmod a-w "$f"; }
        names+=("$d-$n")
    done
done
for t in ${G_GROWTH:-} ${G_SMOKE_GROWTH:-}; do
    for d in a b-json c c2; do
        f="$G_DATA/growth-$d-$t-100000.db"
        [ -f "$f" ] || { "$bin" make-growth "$d" "$t" 100000 "$f.tmp" && mv "$f.tmp" "$f" && chmod a-w "$f"; }
        names+=("growth-$d-$t-100000")
    done
done
if [ -f "$HERE/fixtures.sha256" ]; then
    (cd "$G_DATA" && sha256sum --quiet -c "$HERE/fixtures.sha256") && echo "fixtures match fixtures.sha256"
else
    (cd "$G_DATA" && printf '%s\n' "${names[@]}" | sort -u | while read -r name; do sha256sum "$name.db"; done) >"$HERE/fixtures.sha256"
    echo "wrote fixtures.sha256"
fi
