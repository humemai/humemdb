#!/usr/bin/env bash
# install-from-index.sh UV PROJECT_DIR [VERSION]: the install check of the published package (#226,
# gate 3), run by .github/workflows/install-from-index.yml on each wheel target. In a clean `uv init`
# project, `uv add --prerelease allow humemdb` (`==VERSION` when given), refusing a source build, then
# the quickstart example. The docs snippets run too when the installed version is the one of this
# checkout (a page of main may show what a later release does).
set -euxo pipefail
uv="$1"
project="$2"
version="${3:-}"
spec=humemdb
if [ -n "$version" ]; then spec="humemdb==$version"; fi
run() { "$uv" run --project "$project" --no-sync python "$@"; }
"$uv" init --python 3.12 "$project"
"$uv" add --project "$project" --no-build --prerelease allow "$spec"
run -c "import humemdb; print(humemdb.__version__, humemdb.sqlite_version)"
run crates/humemdb-python/examples/quickstart.py
installed=$(run -c "import humemdb; print(humemdb.__version__)")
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
