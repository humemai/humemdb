#!/usr/bin/env bash
# check-release-tag.sh TAG: the tag names of the project are bare versions, with no `v`:
#   0.2.0        a release
#   0.2.0.dev0   a pre-release (devN, N from 0)
#   0.2.0.post1  a post-release (postN, N from 1)
# Never aN, bN, or rcN. The GitHub environments `pypi` and `docs-release` take deployments from tags
# that match [0-9]*.[0-9]*.[0-9]* (their tag policy), a wider set than this one; this script is the
# exact rule, run by the `publish` and docs `release` jobs and tested by the `sdist` job.
set -euo pipefail
tag="${1:?usage: check-release-tag.sh TAG}"
if [[ "$tag" =~ ^[0-9]+\.[0-9]+\.[0-9]+(\.dev[0-9]+|\.post[1-9][0-9]*)?$ ]]; then
  exit 0
fi
echo "::error::the tag '$tag' is not a version: use 0.2.0, 0.2.0.dev0, or 0.2.0.post1, with no v" >&2
exit 1
