#!/usr/bin/env bash
# install-from-index.sh UV PROJECT_DIR [VERSION]: the install check of the published package (#226,
# gate 3), run by .github/workflows/install-from-index.yml on each wheel target. In a clean `uv init`
# project, `uv add --no-build humemdb` (`humemdb==VERSION --prerelease allow` for a dev VERSION; a
# VERSION without `dev` must be the one installed), refusing a source build, then
# the quickstart example and the docs snippets, both taken from the git tag of the installed version
# (a page of main may show what a later release does).
set -euxo pipefail
uv="$1"
project="$2"
version="${3:-}"
# the plain command of the docs, `uv add humemdb`, for the newest version (and for a release without
# `dev`, which must then be the one installed); a pinned dev version needs `--prerelease allow`
spec=humemdb
flags=(--no-build)
case "$version" in
  *dev*) spec="humemdb==$version"; flags+=(--prerelease allow) ;;
esac
run() { "$uv" run --project "$project" --no-sync python "$@"; }
"$uv" init --python 3.12 "$project"
"$uv" add --project "$project" "${flags[@]}" "$spec"
run -c "import humemdb; print(humemdb.__version__, humemdb.sqlite_version)"
installed=$(run -c "import humemdb; print(humemdb.__version__)")
if [ -n "$version" ] && [ "$installed" != "$version" ]; then
  echo "asked for $version, installed $installed" >&2
  exit 1
fi
# the quickstart and the docs of the release come from its tag (bare version, no `v`), not from
# this checkout: a page of main may show what a later release does (main's docs run against main's
# build in the docs-commands job). The workflow fetches the tags. The whole tag is unpacked: a list of
# paths misses a file that a later snippet reads (README.md in 0.5.0).
src="$(dirname "$project")/release-src-$$"
rm -rf "$src"
mkdir -p "$src"
git -c safe.directory='*' rev-parse --verify --quiet "refs/tags/$installed^{commit}" >/dev/null \
  || { echo "no tag $installed in this checkout: fetch the tags" >&2; exit 1; }
git -c safe.directory='*' archive "refs/tags/$installed" | (cd "$src" && tar -x)
run "$src/crates/humemdb-python/examples/quickstart.py"
run "$src/docs-site/run_snippets.py" python
ran="the docs snippets of tag $installed pass"
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  echo "| ${TARGET:-local} | \`humemdb==$installed\` | quickstart passes, $ran |" >> "$GITHUB_STEP_SUMMARY"
fi
