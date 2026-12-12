#!/usr/bin/env bash
# Build the masters of the study with the pinned binary (deterministic: the same bytes every time; fixtures.sha256 is the
# check) and make them read-only. They are not in the notes repository (several GB); this script rebuilds them.
# Usage: bash make_fixtures.sh   (about 3 minutes on cores 0-3)
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=config.env
. "$HERE/config.env"
mkdir -p "$G_DATA"
for n in 100000 1000000; do
    for d in a b-json b-jsonb b-genstored b-genvirtual b-typed c c2; do
        f="$G_DATA/$d-$n.db"
        [ -f "$f" ] || { "$G_TARGET/release/graph-scale" make "$d" "$n" "$f.tmp" && mv "$f.tmp" "$f"; }
    done
done
for t in 100 1000; do
    for d in a b-json c c2; do
        f="$G_DATA/growth-$d-$t.db"
        [ -f "$f" ] || { "$G_TARGET/release/graph-scale" make-growth "$d" "$t" "$f.tmp" && mv "$f.tmp" "$f"; }
    done
done
chmod a-w "$G_DATA"/*.db
if [ -f "$HERE/fixtures.sha256" ]; then
    (cd "$G_DATA" && sha256sum --quiet -c "$HERE/fixtures.sha256") && echo "fixtures match fixtures.sha256"
else
    (cd "$G_DATA" && sha256sum ./*.db | sed 's|\./||') >"$HERE/fixtures.sha256"
    echo "wrote fixtures.sha256"
fi
