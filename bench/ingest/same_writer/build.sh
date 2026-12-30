#!/usr/bin/env bash
# Build the test binding only in a freshly unpacked HumemDB source archive.
set -euo pipefail
kit=$(cd "$(dirname "$0")" && pwd)
mkdir "${2:?pass a source tar.gz and a new build directory}"
root=$(cd "$2" && pwd)
tar -xzf "$1" -C "$root"
cd "$root"
src=crates/humemdb-python/src
cp "$kit/direct.rs" "$src/"
# Keep the fixture entry point out of every production build.
awk -v method="$kit/method.inc" '
    /^mod arrow_in;$/ { print; print "mod direct;"; mods++; next }
    /^    \/\/\/ Import the rows of an object with / {
        while ((getline line < method) > 0) {print line; lines++}
        print ""
        anchor++
    }
    {print}
    END {if (mods != 1 || anchor != 1 || !lines) exit 1}
' "$src/lib.rs" > "$src/lib.rs.new"
mv "$src/lib.rs.new" "$src/lib.rs"
inc=$(python -c 'import pyarrow; print(pyarrow.get_include())')
lib=$(python -c 'import pyarrow; print(pyarrow.get_library_dirs()[0])')
g++ -std=c++20 -O3 -Wall -Wextra -fPIC -isystem "$inc" -c "$kit/decoder.cc" -o decoder.o
export PYO3_BUILD_EXTENSION_MODULE=1 CARGO_TARGET_DIR="$root/target"
PYO3_PYTHON=$(python -c 'import sys; print(sys.executable)')
export PYO3_PYTHON
cargo rustc --release --locked -p humemdb-python --features humemdb/analytics --lib -- \
    -C "link-arg=$root/decoder.o" -C "link-arg=$lib/libparquet.so.2700" \
    -C "link-arg=$lib/libarrow.so.2700" -C link-arg=-lstdc++
package=crates/humemdb-python/python/humemdb
cp target/release/lib_humemdb.so "$package/_humemdb.abi3.so"
sha256sum "$package/_humemdb.abi3.so" decoder.o
