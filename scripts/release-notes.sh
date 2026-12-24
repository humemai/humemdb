#!/usr/bin/env bash
# release-notes.sh TAG: print the part of CHANGELOG.md under "# Changes in TAG", for the GitHub release.
# Links into the repository become full links at that tag, because a release page does not resolve them.
# Exit 1 when the changelog has no such part, so that a release without notes stops before the upload.
set -euo pipefail
tag="${1:?usage: release-notes.sh TAG}"
notes=$(awk -v head="# Changes in $tag" '/^# (Changes in |Unreleased)/ { on = ($0 == head); next } on' "$(dirname "$0")/../CHANGELOG.md")
if [[ ! "$notes" =~ [^[:space:]] ]]; then
  echo "::error::CHANGELOG.md has no text under '# Changes in $tag'" >&2
  exit 1
fi
printf '%s\n' "$notes" | TAG="$tag" perl -pe 's{\]\((?!https?:|mailto:|#)(?:\./)?}{](https://github.com/humemai/humemdb/blob/$ENV{TAG}/}g'
