"""The marks of humemdb#616 on Cypher and on a large read, from the files of `route-cost`: read only.

Usage: summarize.py <file.jsonl> [...]            the tables, with met or NOT met per cell
       summarize.py --check <sections> [--pending 0,1000] <file.jsonl>   exit 1 unless every arm of the sections has scored rows
       (with --pending, every statement at every waiting count has forced, routed and read rows, and sync when it is above 0)

Marks (read as the kit README states before any number exists):
  repeat  Cypher seen before: p50 at most 10% or at most 1 us over the same SQL run directly; judged per repetition,
          and on the median over repetitions; p99 is shown, not judged.
  first   Cypher text seen for the first time: p50 under 10 times the p50 of a new SQL text.
  large   the engine choice on a large read: the paired difference on the large file (routed minus the engine it picked, run
          directly: the worth step) PLUS the paired difference of the whole decision on a 5-row file (`choice`: routed minus
          plain SQLite on unseen texts) under 1% of the read's own time (`read`, with nothing to catch up). Both exist because
          each leaves out something the other has; their sum counts the estimate at most twice, so it is an upper bound.
          The catch-up (sync) is shown apart and is not in this share.
"""

import json
import statistics as st
import sys
from collections import defaultdict

ARMS = {
    "repeat": [("shape", s, a) for s in ("node", "hop1", "hop2") for a in ("sql", "cypher")],
    "first": [("shape", s, a) for s in ("node", "hop1", "hop2") for a in ("sql", "cypher")],
    "large": [("stmt", s, a) for s in ("g10", "g100", "g1000") for a in ("forced", "routed", "read")],
    "choice": [("stmt", s, a) for s in ("g10", "g100", "g1000") for a in ("sqlite", "routed")],
}


def load(paths):
    rows = []
    for p in paths:
        with open(p) as f:
            rows += [json.loads(x) for x in f if x.strip()]
    return rows


def check(sections, rows, pending=None):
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
        if sec == "large" and pending:
            for k in pending:
                for name in ("g10", "g100", "g1000"):
                    for arm in ("forced", "routed", "read") + (("sync",) if k > 0 else ()):
                        ok = [
                            r
                            for r in rows
                            if r["kind"] == "large"
                            and r["stmt"] == name
                            and r["pending"] == k
                            and r["arm"] == arm
                            and r["p50_ns"] > 0
                            and r["n"] > 0
                        ]
                        if not ok:
                            bad.append(f"large {name} {k} waiting {arm}: no scored row")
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
    whole = defaultdict(list)
    for r in rows:
        if r["kind"] == "large":
            cells[(r["rows"], r["stmt"], r["pending"])][r["arm"]].append(r)
        elif r["kind"] == "choice" and r["arm"] == "routed":
            whole[r["stmt"]].append(r)
    if not cells:
        return
    print("### The engine choice on a large read (mark: under 1% of the read's own time; the sync is apart)\n")
    print(
        "`worth step` is routed minus forced on the large file (`forced` already pays the facts, the closed list and the column names, "
        "so the difference is the estimate and the break-even rule with the pending count and the gate). `whole decision` is routed "
        "minus plain SQLite on a 5-row file, on texts never seen: the facts, the closed list, the column names and the estimate, "
        "but not the pending count, the second break-even check or the gate. Each leaves out something the other has. The mark is "
        "judged on their SUM, which counts the estimate at most twice, so it is an upper bound.\n"
    )
    print(
        "| rows | statement | waiting | picked | read p50 ms | forced p50 ms | routed p50 ms | routed p99 ms | worth step us | whole decision us | sum us | share of read | sync p50 ms | pairs dropped (routed ran elsewhere) | reps met | mark |"
    )
    print("|---:|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for key in sorted(cells):
        c = cells[key]
        f50, r50 = per_rep(c["read"], "p50_ns"), per_rep(c["routed"], "p50_ns")
        dd = per_rep(c["routed"], "diff_p50_ns")
        wd = per_rep(whole[key[1]], "diff_p50_ns") if whole[key[1]] else {}
        # per repetition: the worth step of that repetition plus the whole decision of the same repetition
        reps = sorted(set(f50) & set(dd) & set(wd)) if wd else []
        met = [(dd[k] + wd[k]) < 0.01 * f50[k] for k in reps]
        mf, md = st.median(f50.values()), st.median(dd.values())
        mw = st.median(wd.values()) if wd else None
        tot = md + mw if mw is not None else None
        sync = f"{st.median(per_rep(c['sync'], 'p50_ns').values()) / 1e6:.2f}" if c["sync"] else "0 waiting"
        picked = "/".join(sorted({r["picked"] for r in c["routed"]}))
        sw = sum(r["switched"] for r in c["routed"])
        ok = tot is not None and tot < 0.01 * mf
        print(
            f"| {key[0]:,} | {key[1]} | {key[2]:,} | {picked} | {mf / 1e6:.2f} | {st.median(per_rep(c['forced'], 'p50_ns').values()) / 1e6:.2f} "
            f"| {st.median(r50.values()) / 1e6:.2f} | {st.median(per_rep(c['routed'], 'p99_ns').values()) / 1e6:.2f} | {md / 1e3:+.1f} | {'-' if mw is None else f'{mw / 1e3:+.1f}'} "
            f"| {'-' if tot is None else f'{tot / 1e3:+.1f}'} | {'-' if tot is None else f'{tot / mf * 100:+.2f}%'} "
            f"| {sync} | {sw} | {sum(met)}/{len(met)} | {'met' if ok else 'NOT met'} |"
        )
    print()
    print(
        "Read the `read p50 ms` column (the statement's own time, nothing to catch up) against the tier: g10 is meant to be about 10 ms, g100 about 100 ms, g1000 about 1 s on the engine picked."
    )
    print(
        "Where the engine picked is SQLite, the choice is the router's own work on a statement it keeps on SQLite. A `whole decision` cell needs the `choice` section in the same file; without it the mark prints NOT met.\n"
    )


if __name__ == "__main__":
    if sys.argv[1] == "--check":
        # --check <sections> [--pending 0,1000] <files>
        args = sys.argv[3:]
        pend = None
        if args and args[0] == "--pending":
            pend = [int(x) for x in args[1].split(",")]
            args = args[2:]
        sys.exit(check(sys.argv[2], load(args), pend))
    rows = load(sys.argv[1:])
    repeat_table(rows)
    first_table(rows)
    large_table(rows)
