"""Tables of the catch-up study (humemdb#688) from the files of `catchup-large`: one line per claim file, read-only.

Usage: summarize_catchup.py <file.jsonl> [<file.jsonl> ...]

Per rows and op: the median catch-up time at each pending level (ms), the least-squares line through the medians
(`catchup_fixed` ms, `catchup_per_change` us: the numbers that replace CATCHUP_FIXED and CATCHUP_PER_CHANGE in worth.rs, which
this script never writes), the median rebuild time, and where the line crosses the rebuild (the pending count above which a
rebuild is cheaper). Then what the log costs the writer (plain against logged inserts), how long a writer waited while each
catch-up ran, and the overhead marks of the router on a lookup that stays on SQLite (at most 10% or 1 us; humemdb#616).
"""

import json
import statistics as st
import sys
from collections import defaultdict


def fit(xs, ys):
    n = len(xs)
    mx, my = sum(xs) / n, sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    b = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sxx if sxx else 0.0
    return my - b * mx, b


rows = []
for path in sys.argv[1:]:
    with open(path) as f:
        rows += [json.loads(line) for line in f if line.strip()]
if not rows:
    sys.exit("no lines")
sizes = sorted({r["rows"] for r in rows})
for size in sizes:
    mine = [r for r in rows if r["rows"] == size]
    rebuilds = [r["ns"] for r in mine if r["kind"] == "rebuild"]
    rb = st.median(rebuilds) if rebuilds else None
    print(
        f"\n## {size:,} rows  (rebuild median {rb / 1e9:.2f} s over {len(rebuilds)} runs)"
        if rb
        else f"\n## {size:,} rows"
    )
    for op in ("insert", "update", "mix"):
        cells = defaultdict(list)
        waits = defaultdict(list)
        for r in mine:
            if r["kind"] == "catchup" and r["op"] == op:
                cells[r["pending"]].append(r["catchup_ns"])
                waits[r["pending"]].append((r["p99_ns"], r["max_ns"], r["writes"]))
        if not cells:
            continue
        ks = sorted(cells)
        med = {k: st.median(v) for k, v in cells.items()}
        a, b = fit(ks, [med[k] for k in ks])
        print(f"\n{op}: catch-up by pending changes (median of {len(cells[ks[0]])})\n")
        print("| pending | catch-up ms | per change us | vs rebuild | writer p99 ms | writer max ms | writes |")
        print("|---:|---:|---:|---:|---:|---:|---:|")
        for k in ks:
            w = waits[k]
            print(
                f"| {k:,} | {med[k] / 1e6:.1f} | {med[k] / k / 1e3:.1f} | {'%.2f' % (med[k] / rb) if rb else '-'} | {st.median(x[0] for x in w) / 1e6:.2f} | {max(x[1] for x in w) / 1e6:.2f} | {int(st.median(x[2] for x in w))} |"
            )
        cross = f"{(rb - a) / b:,.0f}" if rb and b > 0 else "n/a"
        print(
            f"\nline through the medians: catchup_fixed {a / 1e6:.2f} ms, catchup_per_change {b / 1e3:.2f} us; rule today 7.35 ms and 29.9 us. A rebuild is cheaper above about {cross} pending changes (the line is extended past the largest level when needed)."
        )
    for kind in ("writer_idle", "writer_plain", "writer_logged"):
        for r in mine:
            if r["kind"] == kind:
                print(
                    f"\n{kind}: p50 {r['p50_ns'] / 1e3:.1f} us, p99 {r['p99_ns'] / 1e3:.1f} us, max {r['max_ns'] / 1e3:.1f} us over {r['writes']} writes"
                )
    for r in mine:
        if r["kind"] == "lookup":
            d = r["routed_p50_ns"] - r["sqlite_p50_ns"]
            pct = d / r["sqlite_p50_ns"] * 100
            ok = pct <= 10 or d <= 1000
            print(
                f"\nlookup with {r['pending']} changes pending (engine {r['engine']}): SQLite p50 {r['sqlite_p50_ns'] / 1e3:.1f} us, routed p50 {r['routed_p50_ns'] / 1e3:.1f} us, +{d / 1e3:.2f} us ({pct:.1f}%), p99 {r['sqlite_p99_ns'] / 1e3:.1f} vs {r['routed_p99_ns'] / 1e3:.1f} us; mark (at most 10% or 1 us): {'met' if ok else 'NOT met'}"
            )
