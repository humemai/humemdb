#!/usr/bin/env bash
# Scripted check of kit/make_fixtures.sh with a fake graph-scale binary (humemdb#553): smoke fixtures are built, a second
# preparation in the same data directory is refused, and a manifest that omits a requested fixture is refused.
# Usage: bash test_make_fixtures.sh (needs flock; works in a temp folder, removed on exit)
set -euo pipefail
SRC="$(cd "$(dirname "$0")" && pwd)/kit/make_fixtures.sh"
T="$(mktemp -d "${TMPDIR:-$HOME/build-scratch}/mkfix-test.XXXXXX")"
trap 'chmod -R u+w "$T"; rm -rf "$T"' EXIT
kit="$T/kit"; mkdir -p "$kit" "$T/target/release"
cp "$SRC" "$kit/make_fixtures.sh"
printf 'G_DATA=%q\nG_TARGET=%q\n' "$T/data" "$T/target" >"$kit/config.env"
printf 'G_DESIGNS="b-json"\nG_AA=""\nG_SIZES="1000"\nG_SMOKE_SIZES="100"\n' >"$kit/kit.env"
# fake binary: "make <design> <n> <out>" or "make-growth <d> <t> <n> <out>"; ${FAKE_SLEEP:-0} seconds of work
printf '#!/usr/bin/env bash\nsleep "${FAKE_SLEEP:-0}"\nfor a; do out="$a"; done\necho "$*" >"$out"\n' >"$T/target/release/graph-scale"
chmod +x "$T/target/release/graph-scale"
fail() { echo "FAIL: $*" >&2; exit 1; }

bash "$kit/make_fixtures.sh" >/dev/null
for f in b-json-1000.db b-json-100.db; do [ -f "$T/data/$f" ] || fail "missing $f (smoke size not built)"; done
[ "$(grep -c . "$kit/fixtures.sha256")" = 2 ] || fail "manifest does not list both sizes"
for d in "$T"/data/.make.??????; do [ ! -e "$d" ] || fail "private work dir left behind"; done

# narrower manifest is refused
grep -v 'b-json-100\.db' "$kit/fixtures.sha256" >"$kit/f.new" && mv "$kit/f.new" "$kit/fixtures.sha256"
if bash "$kit/make_fixtures.sh" >/dev/null 2>"$T/err"; then fail "partial manifest accepted"; fi
grep -q 'does not list b-json-100.db' "$T/err" || fail "wrong refusal: $(cat "$T/err")"
rm "$kit/fixtures.sha256"

# concurrent preparation is refused while the first holds the lock
rm -rf "$T/data"
FAKE_SLEEP=3 bash "$kit/make_fixtures.sh" >/dev/null & first=$!
sleep 1
if bash "$kit/make_fixtures.sh" >/dev/null 2>"$T/err"; then fail "second preparation ran"; fi
grep -q 'another make_fixtures.sh holds' "$T/err" || fail "wrong refusal: $(cat "$T/err")"
wait "$first"
[ "$(grep -c . "$kit/fixtures.sha256")" = 2 ] || fail "manifest incomplete after first run"
echo "ok"
