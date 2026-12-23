#!/usr/bin/env bash
# open-check-issue.sh [--resolve] TITLE BODY_FILE LABEL...: the recurring checks (security.yml, canary.yml) report a
# finding as an issue, not through a model: one open issue for a title, opened with the labels given,
# and the next finding of the same check is a comment on it, so a check that stays red does not
# open an issue a week. With --resolve, the check is green again: the open issue for the title gets
# the body as a comment and is closed, and nothing happens when there is none. DRY_RUN=1 prints what
# it would do.
#
# When a workflow calls it: to open, only when a step that is the check itself failed; with --resolve,
# only when the check ran and passed. After a failed setup step, a skip, or a cancellation it is not
# called: the run is red (or cancelled) and the issue stays as it is (#875). Needs `gh` and GH_TOKEN (the workflow's
# GITHUB_TOKEN, with `issues: write`) and GITHUB_REPOSITORY.
set -euo pipefail
resolve=0
if [ "${1:-}" = --resolve ]; then
  resolve=1
  shift
fi
title="$1"
body="$2"
shift 2
repo="${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is not set}"
run() { if [ "${DRY_RUN:-}" = 1 ]; then printf 'would run:'; printf ' %q' "$@"; printf '\n'; else "$@"; fi; }
number=$(gh issue list --repo "$repo" --state open --search "\"$title\" in:title" --json number,title \
  --jq "[.[] | select(.title == \"$title\")][0].number // empty" 2>/dev/null || true)
if [ "$resolve" = 1 ]; then
  if [ -n "$number" ]; then
    run gh issue comment "$number" --repo "$repo" --body-file "$body"
    run gh issue close "$number" --repo "$repo" --reason completed
  fi
elif [ -n "$number" ]; then
  run gh issue comment "$number" --repo "$repo" --body-file "$body"
else
  labels=()
  for l in "$@"; do labels+=(--label "$l"); done
  run gh issue create --repo "$repo" --assignee tae898 --title "$title" --body-file "$body" "${labels[@]}"
fi
