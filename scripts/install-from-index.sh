#!/usr/bin/env bash
# install-from-index.sh UV PROJECT_DIR [VERSION]: the install check of the published package (#226,
# gate 3), run by .github/workflows/install-from-index.yml on each wheel target. In a clean `uv init`
# project, `uv add --no-build humemdb` (`humemdb==VERSION --prerelease allow` for a dev VERSION; a
# VERSION without `dev` must be the one installed), refusing a source build, then
# the quickstart example. The docs snippets run too when the installed version is the one of this
# checkout (a page of main may show what a later release does).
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
run crates/humemdb-python/examples/quickstart.py
installed=$(run -c "import humemdb; print(humemdb.__version__)")
if [ -n "$version" ] && [ "$installed" != "$version" ]; then
  echo "asked for $version, installed $installed" >&2
  exit 1
fi
checkout=$("$uv" run --no-project --python 3.12 python -c "import tomllib; print(tomllib.load(open('crates/humemdb-python/pyproject.toml','rb'))['project']['version'])")
if [ "$installed" = "$checkout" ]; then
  run docs-site/run_snippets.py python
  ran="the docs snippets pass"
else
  ran="docs snippets skipped: this checkout is $checkout"
fi
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  echo "| ${TARGET:-local} | \`humemdb==$installed\` | quickstart passes, $ran |" >> "$GITHUB_STEP_SUMMARY"
fi
