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
# One preparation at a time per G_DATA (humemdb#553: two at once published an incomplete manifest). The operating system holds
# the lock (flock on fd 9) and drops it when the process ends. Builds go to a private folder in G_DATA (same filesystem, so
# the final mv is atomic) that is removed on exit, so an interrupted build leaves no half file next to a fixture.
exec 9>>"$G_DATA/.make.lock"
flock -n 9 || { echo "refused: another make_fixtures.sh holds $G_DATA/.make.lock" >&2; exit 2; }
tmp="$(mktemp -d "$G_DATA/.make.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT
names=()
# run_ab.sh smoke runs G_SMOKE_SIZES (default 100000), so those fixtures are built too.
for n in $G_SIZES ${G_SMOKE_SIZES:-100000}; do
    for d in $G_DESIGNS ${G_AA-}; do
        f="$G_DATA/$d-$n.db"
        [ -f "$f" ] || { "$bin" make "$d" "$n" "$tmp/x.db" && mv "$tmp/x.db" "$f" && chmod a-w "$f"; }
        names+=("$d-$n")
    done
done
for t in ${G_GROWTH:-} ${G_SMOKE_GROWTH:-}; do
    for d in a b-json c c2; do
        f="$G_DATA/growth-$d-$t-100000.db"
        [ -f "$f" ] || { "$bin" make-growth "$d" "$t" 100000 "$tmp/x.db" && mv "$tmp/x.db" "$f" && chmod a-w "$f"; }
        names+=("growth-$d-$t-100000")
    done
done
if [ -f "$HERE/fixtures.sha256" ]; then
    # A manifest left by an interrupted or narrower preparation must list every requested fixture, or it is refused.
    for name in $(printf '%s\n' "${names[@]}" | sort -u); do
        grep -q "  $name\.db\$" "$HERE/fixtures.sha256" || { echo "refused: fixtures.sha256 does not list $name.db (delete it to rewrite)" >&2; exit 2; }
    done
    (cd "$G_DATA" && sha256sum --quiet -c "$HERE/fixtures.sha256") && echo "fixtures match fixtures.sha256"
else
    (cd "$G_DATA" && printf '%s\n' "${names[@]}" | sort -u | while read -r name; do sha256sum "$name.db"; done) >"$HERE/fixtures.sha256.new"
    mv "$HERE/fixtures.sha256.new" "$HERE/fixtures.sha256" # staged next to its destination: the rename is atomic even when G_DATA is on another filesystem
    echo "wrote fixtures.sha256"
fi
