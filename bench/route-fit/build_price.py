"""The price of building the DuckDB copy (humemdb#877) against measured builds.

Usage: build_price.py [worth.rs]. Reads REBUILD_BASE_NS, BUILD_NS_PER_ROW, and BUILD_NS_PER_PAGE from `worth.rs` and
prints, for each build of `build-times.json`, the predicted time over the measured one, next to the line over rows alone
that was the price before. Exit 1 when a prediction is off by a factor of 2 or more. The constants are never written.
The tables are of 4 KiB pages: narrow is an integer key and two integers, ten is ten columns of integers, reals, and
text, long is an integer and a text of 1,000 bytes; "words" in a name means text of pseudo words, mid of 200 bytes.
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


base, per_row, per_page = const("REBUILD_BASE_NS"), const("BUILD_NS_PER_ROW"), const("BUILD_NS_PER_PAGE")
old_row = const("REBUILD_NS_PER_ROW")
print(
    "| table | rows | measured s | price s | price / measured | rows alone / measured | |\n|---|---:|---:|---:|---:|---:|---|"
)
worst, old_worst = 1.0, 1.0
for b in json.loads((here / "build-times.json").read_text())["builds"]:
    price = (base + per_row * b["rows"] + per_page * (b["file_bytes"] // 4096)) / 1e9
    ratio, old = price / b["median_s"], (base + old_row * b["rows"]) / 1e9 / b["median_s"]
    worst, old_worst = max(worst, ratio, 1 / ratio), max(old_worst, old, 1 / old)
    print(
        f"| {b['table']} | {b['rows']:,} | {b['median_s']:.2f} | {price:.2f} | {ratio:.2f} | {old:.2f} | {b['use']} |"
    )
print(f"\nworst: {worst:.2f}x (rows alone: {old_worst:.2f}x)")
sys.exit(0 if worst < 2 else 1)
