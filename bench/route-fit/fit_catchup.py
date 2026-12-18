"""Check the catch-up constants of `crates/humemdb/src/worth.rs` against the 36 measured cells (humemdb#688).

Usage: fit_catchup.py [worth.rs]. Reads CATCHUP_BASE_NS, CATCHUP_NS_PER_ROW and CATCHUP_NS_PER_CHANGE from the file,
predicts every cell of `catchup-cells.json` (the median of 3 repetitions of the kit humemdb-route-catchup-20261218) as
base + per_row * rows + per_change * logged changes, and prints each ratio predicted / measured. Exit 1 when a cell is
predicted more than 1.5 times too high or too low. The constants are never written.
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


base, per_row, per_change = const("CATCHUP_BASE_NS"), const("CATCHUP_NS_PER_ROW"), const("CATCHUP_NS_PER_CHANGE")
cells = json.loads((here / "catchup-cells.json").read_text())["cells"]
print(f"base {base / 1e6:.2f} ms + {per_row} ns per row + {per_change / 1e3:.2f} us per change, {len(cells)} cells\n")
print("| rows | op | changes | measured ms | predicted ms | predicted / measured |\n|---:|---|---:|---:|---:|---:|")
ratios = []
for c in cells:
    pred = base + per_row * c["rows"] + per_change * c["logged"]
    q = pred / c["median_ns"]
    ratios.append(q)
    print(f"| {c['rows']:,} | {c['op']} | {c['logged']:,} | {c['median_ns'] / 1e6:.1f} | {pred / 1e6:.1f} | {q:.2f} |")
hi, lo = max(ratios), min(ratios)
print(f"\nworst over-prediction {hi:.2f}x, worst under-prediction {1 / lo:.2f}x (predicted {lo:.2f} of measured)")
sys.exit(0 if hi <= 1.5 and 1 / lo <= 1.5 else 1)
