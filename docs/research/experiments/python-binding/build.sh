#!/usr/bin/env bash
# Build the measurement probe twice with maturin: a wheel for CPython 3.14 only (full/) and one
# stable-ABI wheel for CPython 3.12 and later (abi3/).
#   ./build.sh OUT_DIR      OUT_DIR is outside the repository; the Cargo target goes there too.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
out="${1:?output directory}"
py="$(UV_PYTHON_PREFERENCE=only-managed uv python find 3.14)"
export CARGO_TARGET_DIR="$out/target"
uvx maturin==1.16.0 build --release --manifest-path "$here/probe/Cargo.toml" --interpreter "$py" --out "$out/full"
uvx maturin==1.16.0 build --release --manifest-path "$here/probe/Cargo.toml" --interpreter "$py" --features abi3 --out "$out/abi3"
