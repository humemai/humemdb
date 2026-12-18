"""The marks of humemdb#616 on a small lookup, from the files of `route-lookup`: read only.

Usage: summarize.py <file.jsonl> [...]. Per rows, pending changes and reader threads: the median over repetitions of p50 and
p99 of plain SQLite, of the routed lookup (remembered), of the same two with the id written into the SQL (`_inline`), of the routed lookup with the memory off (what a call cost before it),
and the first call of a handle; and whether the mark (at most 10% or at most 1 us slower than SQLite) holds.
"""

import json
import statistics as st
import sys
from collections import defaultdict

rows = []
for p in sys.argv[1:]:
    with open(p) as f:
        rows += [json.loads(x) for x in f if x.strip()]
cells = defaultdict(lambda: defaultdict(list))
for r in rows:
    if "pending" in r:
        cells[(r["rows"], r["pending"], r["threads"])][r["kind"]].append(r)
print(
    "| rows | pending | threads | arm | p50 us | p99 us | over SQLite p50 | mark |\n|---:|---:|---:|---|---:|---:|---:|---|"
)
for key in sorted(cells):
    c = cells[key]

    def med(arm, f):
        # one value per repetition first (an arm may run twice in a repetition), then the median over repetitions
        by_rep = defaultdict(list)
        for x in c[arm]:
            by_rep[x["rep"]].append(x[f])
        return st.median(st.median(v) for v in by_rep.values()) if by_rep else None

    base = med("sqlite", "p50_ns")
    base_inline = med("sqlite_inline", "p50_ns")
    for arm in (
        "sqlite",
        "routed",
        "routed_long",
        "sqlite_inline",
        "routed_inline",
        "routed_inline_long",
        "routed_first",
    ):
        p50, p99 = med(arm, "p50_ns"), med(arm, "p99_ns")
        if p50 is None:
            continue
        # an inlined arm is read against plain SQLite on the same inlined text
        ref = base_inline if arm.endswith(("_inline", "_inline_long")) or arm == "sqlite_inline" else base
        d = p50 - ref
        mark = ""
        if arm in ("routed", "routed_long", "routed_inline", "routed_inline_long"):
            mark = "met" if d <= 0.1 * ref or d <= 1000 else "NOT met"
        print(
            f"| {key[0]:,} | {key[1]:,} | {key[2]} | {arm} | {p50 / 1e3:.2f} | {p99 / 1e3:.2f} | {d / 1e3:+.2f} us ({d / ref * 100:+.0f}%) | {mark} |"
        )
