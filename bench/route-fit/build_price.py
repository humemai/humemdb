"""The price of building the DuckDB copy (humemdb#877) against measured builds.

Usage: build_price.py [worth.rs]. Reads the BUILD_* and CATCHUP_* constants from `worth.rs` and prints, for each build
of `build-times.json`, the predicted time over the measured one, then the share of a table's rows above which the same
price makes a rebuild cheaper than a catch-up (#710). Exit 1 when a prediction is off by a factor of 2 or more. The
constants are never written.

The tables: narrow is an integer key and two integers, ten is ten columns of integers, reals, and text, long is an
integer and a text of 1,000 bytes; "words" in a name means text of pseudo words, mid of 200 bytes. The other files:
vectors is 10,000 narrow rows beside 1,000,000 vec1 vectors, indexes is ten with indexes over most of the file, page1k
and page64k are ten in pages of 1 and 64 KiB, beside is 10,000 narrow rows beside 10,000,000 of ten, and tablesN is N
narrow tables. Rows and bytes of values are what `analytics::copy_size` found.
"""

import json
import pathlib
import re
import sys

here = pathlib.Path(__file__).resolve().parent
src = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else here.parent.parent / "crates/humemdb/src/worth.rs"
text = src.read_text()


def const(name):
    m = re.search(rf"pub const {name}: f64 = ([0-9_.]+);", text)
    if not m:
        sys.exit(f"{name} not found in {src}")
    return float(m.group(1).replace("_", ""))


base, per_table, per_row, per_byte = (
    const(f"BUILD_{n}") for n in ("BASE_NS", "NS_PER_TABLE", "NS_PER_ROW", "NS_PER_BYTE")
)


def price(tables, rows, value_bytes):
    return base + per_table * tables + per_row * rows + per_byte * value_bytes


print("| file | rows | measured s | price s | price / measured | |\n|---|---:|---:|---:|---:|---|")
worst = 1.0
for b in json.loads((here / "build-times.json").read_text())["builds"]:
    seconds = price(b["tables"], b["rows"], b["value_bytes"]) / 1e9
    ratio = seconds / b["median_s"]
    worst = max(worst, ratio, 1 / ratio)
    print(f"| {b['table']} | {b['rows']:,} | {b['median_s']:.2f} | {seconds:.2f} | {ratio:.2f} | {b['use']} |")
print(f"\nworst: {worst:.2f}x")

c_base, c_row, c_change = (const(f"CATCHUP_{n}") for n in ("BASE_NS", "NS_PER_ROW", "NS_PER_CHANGE"))
print("\n| rows | bytes of values a row | changes above which a rebuild is cheaper | share |\n|---:|---:|---:|---:|")
for rows in (1_000_000, 10_000_000):
    for width in (24, 1000):
        pending = (price(1, rows, rows * width) - c_base - c_row * rows) / c_change
        print(f"| {rows:,} | {width:,} | {pending:,.0f} | {pending / rows * 100:.1f}% |")
sys.exit(0 if worst < 2 else 1)
