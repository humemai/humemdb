"""The marks of humemdb#616 on Cypher and on a large read, from the files of `route-cost`: read only.

Usage: summarize.py <file.jsonl> [...]            the tables, with met or NOT met per cell
       summarize.py --check <sections> <file.jsonl>   exit 1 unless every arm of the sections has scored rows

Marks (read as the kit README states before any number exists):
  repeat  Cypher seen before: p50 at most 10% or at most 1 us over the same SQL run directly; judged per repetition,
          and on the median over repetitions; p99 is shown, not judged.
  first   Cypher text seen for the first time: p50 under 10 times the p50 of a new SQL text.
  large   the engine choice on a large read: the median of the paired difference (routed minus the engine it picked,
          run directly) under 1% of the read's own time (`read`, with nothing to catch up). The catch-up (sync) is shown apart and is not in this share.
"""

import json
import statistics as st
import sys
from collections import defaultdict

ARMS = {
    "repeat": [("shape", s, a) for s in ("node", "hop1", "hop2") for a in ("sql", "cypher")],
    "first": [("shape", s, a) for s in ("node", "hop1", "hop2") for a in ("sql", "cypher")],
    "large": [("stmt", s, a) for s in ("g10", "g100", "g1000") for a in ("forced", "routed", "read")],
}


def load(paths):
    rows = []
    for p in paths:
        with open(p) as f:
            rows += [json.loads(x) for x in f if x.strip()]
    return rows


def check(sections, rows):
    bad = []
    if not any(r["kind"] == "done" for r in rows):
        bad.append("no done line")
    for sec in sections.split(","):
        for key, name, arm in ARMS[sec]:
            ok = [
                r
                for r in rows
                if r["kind"] == sec and r.get(key) == name and r["arm"] == arm and r["p50_ns"] > 0 and r["n"] > 0
            ]
            if not ok:
                bad.append(f"{sec} {name} {arm}: no scored row")
        if sec == "large":
            for r in rows:
                if r["kind"] == "large" and r["arm"] == "routed" and "diff_p50_ns" not in r:
                    bad.append("large routed row without a paired difference")
    for b in bad:
        print("CHECK FAILED:", b, file=sys.stderr)
    return 1 if bad else 0


def per_rep(rs, field):
    """One value per repetition (an arm may run twice in one), then the list over repetitions."""
    by = defaultdict(list)
    for r in rs:
        by[r["rep"]].append(r[field])
    return {k: st.median(v) for k, v in sorted(by.items())}


def repeat_table(rows):
    cells = defaultdict(lambda: defaultdict(list))
    for r in rows:
        if r["kind"] == "repeat":
            cells[(r["build"], r["rows"], r["shape"])][r["arm"]].append(r)
    if not cells:
        return
    print("### Cypher seen before, against the SQL it compiles to (mark: at most 10% or at most 1 us over)\n")
    print(
        "| build | rows | shape | SQL p50 us | Cypher p50 us | over SQL | SQL p99 us | Cypher p99 us | reps met | mark |"
    )
    print("|---|---:|---|---:|---:|---:|---:|---:|---:|---|")
    for key in sorted(cells):
        c = cells[key]
        s50, c50 = per_rep(c["sql"], "p50_ns"), per_rep(c["cypher"], "p50_ns")
        s99, c99 = per_rep(c["sql"], "p99_ns"), per_rep(c["cypher"], "p99_ns")
        reps = sorted(set(s50) & set(c50))
        met = [(c50[k] - s50[k]) <= 0.1 * s50[k] or (c50[k] - s50[k]) <= 1000 for k in reps]
        ms, mc = st.median(s50.values()), st.median(c50.values())
        d = mc - ms
        ok = d <= 0.1 * ms or d <= 1000
        print(
            f"| {key[0]} | {key[1]:,} | {key[2]} | {ms / 1e3:.2f} | {mc / 1e3:.2f} | {d / 1e3:+.2f} us ({d / ms * 100:+.0f}%) "
            f"| {st.median(s99.values()) / 1e3:.2f} | {st.median(c99.values()) / 1e3:.2f} | {sum(met)}/{len(met)} | {'met' if ok else 'NOT met'} |"
        )
    print()


def first_table(rows):
    cells = defaultdict(lambda: defaultdict(list))
    for r in rows:
        if r["kind"] == "first":
            cells[(r["build"], r["rows"], r["shape"])][r["arm"]].append(r)
    if not cells:
        return
    print("### A text seen for the first time: Cypher against a new SQL text (mark: under 10 times)\n")
    print(
        "| build | rows | shape | SQL p50 us | Cypher p50 us | times | SQL p99 us | Cypher p99 us | reps met | mark |"
    )
    print("|---|---:|---|---:|---:|---:|---:|---:|---:|---|")
    for key in sorted(cells):
        c = cells[key]
        s50, c50 = per_rep(c["sql"], "p50_ns"), per_rep(c["cypher"], "p50_ns")
        s99, c99 = per_rep(c["sql"], "p99_ns"), per_rep(c["cypher"], "p99_ns")
        reps = sorted(set(s50) & set(c50))
        met = [c50[k] < 10 * s50[k] for k in reps]
        ms, mc = st.median(s50.values()), st.median(c50.values())
        print(
            f"| {key[0]} | {key[1]:,} | {key[2]} | {ms / 1e3:.2f} | {mc / 1e3:.2f} | {mc / ms:.1f}x "
            f"| {st.median(s99.values()) / 1e3:.2f} | {st.median(c99.values()) / 1e3:.2f} | {sum(met)}/{len(met)} | {'met' if mc < 10 * ms else 'NOT met'} |"
        )
    print()


def large_table(rows):
    cells = defaultdict(lambda: defaultdict(list))
    for r in rows:
        if r["kind"] == "large":
            cells[(r["rows"], r["stmt"], r["pending"])][r["arm"]].append(r)
    if not cells:
        return
    print("### The engine choice on a large read (mark: under 1% of the read's time; the sync is apart)\n")
    print(
        "| rows | statement | waiting | picked | read p50 ms | forced p50 ms | routed p50 ms | choice (paired p50) us | share | sync p50 ms | switched | reps met | mark |"
    )
    print("|---:|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for key in sorted(cells):
        c = cells[key]
        f50, r50 = per_rep(c["read"], "p50_ns"), per_rep(c["routed"], "p50_ns")
        dd = per_rep(c["routed"], "diff_p50_ns")
        reps = sorted(set(f50) & set(dd))
        met = [dd[k] < 0.01 * f50[k] for k in reps]
        mf, md = st.median(f50.values()), st.median(dd.values())
        sync = f"{st.median(per_rep(c['sync'], 'p50_ns').values()) / 1e6:.2f}" if c["sync"] else "0 waiting"
        picked = "/".join(sorted({r["picked"] for r in c["routed"]}))
        sw = sum(r["switched"] for r in c["routed"])
        print(
            f"| {key[0]:,} | {key[1]} | {key[2]:,} | {picked} | {mf / 1e6:.2f} | {st.median(per_rep(c['forced'], 'p50_ns').values()) / 1e6:.2f} | {st.median(r50.values()) / 1e6:.2f} | {md / 1e3:+.1f} | {md / mf * 100:+.2f}% "
            f"| {sync} | {sw} | {sum(met)}/{len(met)} | {'met' if md < 0.01 * mf else 'NOT met'} |"
        )
    print()
    print(
        "Read the `read p50 ms` column (the statement's own time, nothing to catch up) against the tier: g10 is meant to be about 10 ms, g100 about 100 ms, g1000 about 1 s on the engine picked."
    )
    print("Where the engine picked is SQLite, the choice is the router's own work on a statement it keeps on SQLite.\n")


if __name__ == "__main__":
    if sys.argv[1] == "--check":
        sys.exit(check(sys.argv[2], load(sys.argv[3:])))
    rows = load(sys.argv[1:])
    repeat_table(rows)
    first_table(rows)
    large_table(rows)
