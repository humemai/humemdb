#!/bin/sh
# Install uv 0.13.4 into DIR, the folder that holds the uv and uvx binaries (CI uses
# "$RUNNER_TEMP/uv"). Each try downloads the installer to a file and then runs that file, so a
# failed download of the installer, or of the uv archive that the installer fetches, is tried
# again. Five tries, with a wait of 5 seconds times the try number between them.
#
#   sh scripts/install-uv.sh DIR
set -eu

# The Windows twin is scripts/install-uv.ps1; the version is pinned in both files, change both.
uv_version=0.13.4
url="https://astral.sh/uv/$uv_version/install.sh"

if [ "$#" -ne 1 ]; then
  echo "usage: sh scripts/install-uv.sh DIR" >&2
  exit 2
fi
dir=$1

try=1
while [ "$try" -le 5 ]; do
  file=$(mktemp)
  if curl -LsSf --connect-timeout 20 --max-time 120 -o "$file" "$url" &&
    UV_INSTALL_DIR="$dir" UV_NO_MODIFY_PATH=1 sh "$file"; then
    rm -f "$file"
    exit 0
  fi
  rm -f "$file"
  if [ "$try" -lt 5 ]; then
    echo "install-uv.sh: try $try of 5 failed, waiting $((try * 5)) s" >&2
    sleep $((try * 5))
  fi
  try=$((try + 1))
done
echo "install-uv.sh: uv $uv_version was not installed after 5 tries" >&2
exit 1
