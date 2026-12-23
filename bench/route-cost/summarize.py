"""The marks of humemdb#616 on Cypher and on a large read, from the files of `route-cost`: read only.

Usage: summarize.py <file.jsonl> [...]            the tables, with met or NOT met per cell
       summarize.py --check <sections> [--pending 0,1000] <file.jsonl>   exit 1 unless every arm of the sections has scored rows
       (with --pending, every statement at every waiting count has forced, routed and read rows, and sync when it is above 0)

Marks (read as the kit README states before any number exists):
  repeat  Cypher seen before: p50 at most 10% or at most 1 us over the same SQL run directly; judged per repetition,
          and on the median over repetitions; p99 is shown, not judged.
  first   Cypher text seen for the first time: p50 under 10 times the p50 of a new SQL text.
  large   the engine choice on a large read: the time the router itself timed inside the decision (arm `decision`: the
          facts, the column names and the check that writes the text for DuckDB; the estimate and the first break-even
          check; the gate; never the catch-up or the read), as p50 under 1% of the read's own time (`read`, with nothing to catch
          up). Two measurements of it: `large` (the same text over and over, so a warm statement cache may hide the cost of a
          first-time text) and `choice` (texts never seen, on a 5-row file, with no gate); the cell is judged on the WORSE
          of the two. The routed-minus-forced difference of two whole reads is printed as an extra and is not judged: it is
          noise on a read of this size. The catch-up (sync) is shown apart and is not in this share.
"""

import json
import statistics as st
import sys
from collections import defaultdict

ARMS = {
    "repeat": [("shape", s, a) for s in ("node", "hop1", "hop2") for a in ("sql", "cypher")],
    "first": [("shape", s, a) for s in ("node", "hop1", "hop2") for a in ("sql", "cypher")],
    "large": [("stmt", s, a) for s in ("g10", "g100", "g1000") for a in ("forced", "routed", "read", "decision")],
    "choice": [("stmt", s, a) for s in ("g10", "g100", "g1000") for a in ("sqlite", "routed", "decision")],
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
        if not any(r["kind"] == "mem" and r["section"] == sec and r["peak_rss_kib"] > 0 for r in rows):
            bad.append(f"{sec}: no memory row")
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
                    for arm in ("forced", "routed", "read", "decision") + (("sync",) if k > 0 else ()):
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


def mem_table(rows):
    cells = defaultdict(list)
    for r in rows:
        if r["kind"] == "mem":
            cells[(r["build"], r["rows"], r["section"])].append(r)
    if not cells:
        return
    print("### Memory of the process, per section (no mark)\n")
    print(
        "The peak is reset before each section. `at start` holds what earlier sections left with the allocator. `large` uses both "
        "engines, so its peak is the two together; SQLite alone against the engine choice is in `bench/route-scenario`.\n"
    )
    print("| build | rows | section | at start MiB | peak MiB | at end MiB | reps |")
    print("|---|---:|---|---:|---:|---:|---:|")
    for key in sorted(cells):
        rs = cells[key]
        s, p, e = (st.median(r[f] for r in rs) / 1024 for f in ("start_rss_kib", "peak_rss_kib", "end_rss_kib"))
        print(f"| {key[0]} | {key[1]:,} | {key[2]} | {s:.0f} | {p:.0f} | {e:.0f} | {len(rs)} |")
    print()


def large_table(rows):
    cells = defaultdict(lambda: defaultdict(list))
    whole = defaultdict(list)
    for r in rows:
        if r["kind"] == "large":
            cells[(r["rows"], r["stmt"], r["pending"])][r["arm"]].append(r)
        elif r["kind"] == "choice" and r["arm"] == "decision":
            whole[r["stmt"]].append(r)
    if not cells:
        return
    print("### The engine choice on a large read (mark: under 1% of the read's own time; the sync is apart)\n")
    print(
        "`decision` is the time the router measured inside its own choice on the routed calls of the large file (same text each "
        "call): the facts, the column names and the check that writes the text for DuckDB, then the estimate and the first "
        "break-even check, then the gate (the second check; the first count of the changes waiting is in the estimate, the second one is part of the catch-up). The catch-up and the read are not in it. `unseen` is the same "
        "timer on a 5-row file with texts never seen (no gate, it stops at the cost rule): the statement cache is cold there. The "
        "mark is judged on the WORSE of the two p50 against the read's own p50. `routed - forced` is the difference of two whole "
        "reads: an extra, not judged.\n"
    )
    print(
        "| rows | statement | waiting | picked | read p50 ms | decision p50 us | facts | estimate | gate | decision p99 us | unseen p50 us | worse of the two us | share of read | routed - forced us (extra) | sync p50 ms | pairs dropped (routed ran elsewhere) | reps met | mark |"
    )
    print("|---:|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for key in sorted(cells):
        c = cells[key]
        f50 = per_rep(c["read"], "p50_ns")
        d50 = per_rep(c["decision"], "p50_ns") if c["decision"] else {}
        u50 = per_rep(whole[key[1]], "p50_ns") if whole[key[1]] else {}
        reps = sorted(set(f50) & set(d50) & set(u50))
        met = [max(d50[k], u50[k]) < 0.01 * f50[k] for k in reps]
        mf = st.median(f50.values())
        md = st.median(d50.values()) if d50 else None
        mu = st.median(u50.values()) if u50 else None
        worse = max(md, mu) if md is not None and mu is not None else None

        def part(f):
            return f"{st.median(per_rep(c['decision'], f).values()) / 1e3:.1f}" if c["decision"] else "-"

        p99 = f"{st.median(per_rep(c['decision'], 'p99_ns').values()) / 1e3:.1f}" if c["decision"] else "-"
        dd = per_rep(c["routed"], "diff_p50_ns")
        sync = f"{st.median(per_rep(c['sync'], 'p50_ns').values()) / 1e6:.2f}" if c["sync"] else "0 waiting"
        picked = "/".join(sorted({r["picked"] for r in c["routed"]}))
        sw = sum(r["switched"] for r in c["routed"])
        ok = worse is not None and worse < 0.01 * mf
        print(
            f"| {key[0]:,} | {key[1]} | {key[2]:,} | {picked} | {mf / 1e6:.2f} | {'-' if md is None else f'{md / 1e3:.1f}'} "
            f"| {part('facts_p50_ns')} | {part('estimate_p50_ns')} | {part('gate_p50_ns')} | {p99} "
            f"| {'-' if mu is None else f'{mu / 1e3:.1f}'} | {'-' if worse is None else f'{worse / 1e3:.1f}'} "
            f"| {'-' if worse is None else f'{worse / mf * 100:.2f}%'} | {st.median(dd.values()) / 1e3:+.1f} "
            f"| {sync} | {sw} | {sum(met)}/{len(met)} | {'met' if ok else 'NOT met'} |"
        )
    print()
    print(
        "Read the `read p50 ms` column (the statement's own time, nothing to catch up) against the tier: g10 is meant to be about 10 ms, g100 about 100 ms, g1000 about 1 s on the engine picked."
    )
    print(
        "Where the engine picked is SQLite, the choice is the router's own work on a statement it keeps on SQLite. The `unseen` cell needs the `choice` section in the same file; without it the mark prints NOT met. Where `decision` is large against the read, `facts`, `estimate` and `gate` say where the time goes.\n"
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
    mem_table(rows)
