"""The share of a table above which a rebuild of the copy costs less than a catch-up (humemdb#710), from measured numbers.

Usage: rebuild_share.py [worth.rs]. Fits the line base + per_row * rows through the two rebuild medians of
`rebuild-times.json`, reads REBUILD_BASE_NS, REBUILD_NS_PER_ROW and the three CATCHUP_* constants from `worth.rs`, and
prints the number of pending changes above which the rebuild line is lower than the catch-up line, at the two measured
sizes and a few more. Exit 1 when a constant of `worth.rs` is more than 1% off the fit, or when the rebuild line misses
a measured median by more than 1%. The constants are never written.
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


(r1, r2) = json.loads((here / "rebuild-times.json").read_text())["rebuild"]
per_row = (r2["median_s"] - r1["median_s"]) * 1e9 / (r2["rows"] - r1["rows"])
base = r1["median_s"] * 1e9 - per_row * r1["rows"]
c_base, c_row, c_change = const("CATCHUP_BASE_NS"), const("CATCHUP_NS_PER_ROW"), const("CATCHUP_NS_PER_CHANGE")
w_base, w_row = const("REBUILD_BASE_NS"), const("REBUILD_NS_PER_ROW")
print(
    f"fit: rebuild = {base / 1e6:.1f} ms + {per_row:.1f} ns per row; worth.rs: {w_base / 1e6:.1f} ms + {w_row} ns per row"
)
print(f"catch-up = {c_base / 1e6:.2f} ms + {c_row} ns per row + {c_change / 1e3:.1f} us per change\n")
print("| rows | share of the table | pending changes above which a rebuild is cheaper |\n|---:|---:|---:|")
for rows in (100_000, 1_000_000, 10_000_000, 100_000_000):
    pending = (w_base + w_row * rows - c_base - c_row * rows) / c_change
    print(f"| {rows:,} | {pending / rows * 100:.1f}% | {pending:,.0f} |")
bad = []
if abs(w_row / per_row - 1) > 0.01:
    bad.append(f"REBUILD_NS_PER_ROW {w_row} vs fit {per_row:.1f}")
if abs(w_base / base - 1) > 0.01:
    bad.append(f"REBUILD_BASE_NS {w_base} vs fit {base:.0f}")
for r in (r1, r2):
    pred = w_base + w_row * r["rows"]
    if abs(pred / (r["median_s"] * 1e9) - 1) > 0.01:
        bad.append(f"{r['rows']:,} rows: predicted {pred / 1e9:.3f} s, measured {r['median_s']} s")
if bad:
    print("\nNOT consistent:", "; ".join(bad))
    sys.exit(1)
