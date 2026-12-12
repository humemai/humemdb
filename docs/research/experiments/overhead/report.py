"""Tables and rule verdicts for the overhead harness (issue #96).

One run:   uv run --no-project python report.py results/<run> --note ../../cypher-overhead.md
           [--comment comment.md]
A study:   uv run --no-project python report.py --study results/<study>/rep-*
A change:  uv run --no-project python report.py results/<after> --before results/<before>
Timed:     uv run --no-project python report.py --timed results/<study> --note ../../cypher-overhead.md
           [--comment comment.md]
Check:     uv run --no-project python report.py --check <study>     (no tables; CI runs it)

The first form writes the generated tables between the result markers of the note (and the
summary for the issue comment). The second form reads repeated runs of the same parts and
gives, per pair, the median ratio over the repetitions, a bootstrap 95% interval, and the
Mann-Whitney U p-value of the per-repetition medians. The timed form reads a whole study
directory (rep-*, aa-*, host.txt, warm-* and the lane's lane-evidence.json when present) and
writes the study section of the note: host conditions and the validity rule, end to end (cold,
and warm beside it when the study has the warm arm of #131), its parts, execution alone with R3's
verdicts, the A/A check, peak RSS, load time, and file size.
Every figure in the note comes from here.

Every form fails, writing nothing, when an expected pair is missing (#224): the harness marks a
record `expected` before it measures anything, and each directory of an arm that the form reads
must compare each such pair. Results from before the mark are reported as not checked, and `--check` refuses them.
"""

import argparse
import datetime
import glob
import json
import math
import os
import random
import re
import sys

BEGIN, END = "<!-- results:begin -->", "<!-- results:end -->"
STUDY_BEGIN, STUDY_END = "<!-- study:begin -->", "<!-- study:end -->"

# The rule, as written in the note before the first run.
COMPILE_NS, COMPILE_BYTES = 1_000_000, 1 << 20
RATIO, GEOMEAN, SMALL_NS, SMALL_DIFF_NS = 1.25, 1.10, 50_000, 20_000
MEM_FACTOR, MEM_SLACK = 1.5, 65536
PAGE_FACTOR, PAGE_SLACK = 1.1, 4
LABEL_TIME, LABEL_PAGES_PER_TABLE = 2.0, 3


def load(dirs, warm=False):
    """The run and statement records of the cold arm, or with `warm` of the warm arm (#131),
    which a CI run writes beside the cold one."""
    runs, recs = [], []
    for d in dirs:
        for f in sorted(glob.glob(os.path.join(d, "*.jsonl"))):
            for line in open(f, encoding="utf-8"):
                r = json.loads(line)
                if bool(r.get("warm")) != warm:
                    continue
                if r["kind"] == "run":
                    runs.append(r)
                elif r["kind"] == "statement":
                    r["rep"] = d
                    recs.append(r)
    return runs, recs


def compared(r):
    """Both sides of a pair ran, gave the same rows, and were timed."""
    c, h = r.get("compiled", {}), r.get("hand") or {}
    return bool(
        r.get("rows_match")
        and c.get("e2e_ns")
        and h.get("e2e_ns")
        and (r.get("warm") or (c.get("run") and c.get("exec_ns") and h.get("exec_ns")))
    )


def check_pairs(dirs, warm=False, need=frozenset(), strict=False):
    """Exit with an error unless each directory compares every expected pair: those that any of the
    directories marks, and those in `need`. Returns them."""
    recs = load(dirs, warm)[1]
    if recs and not need and not strict and not any("expected" in r for r in recs):
        print(f"not checked for missing pairs, results from before the mark (#224): {', '.join(dirs)}", file=sys.stderr)
        return set()
    need = set(need) | {(r["workload"], r["id"]) for r in recs if r.get("expected")}
    if not need:
        sys.exit(f"not valid: no expected pair in {', '.join(dirs) or 'no directory'}")
    gone = []
    for d in dirs:
        have = {(r["workload"], r["id"]) for r in recs if r["rep"] == d and compared(r)}
        gone += [f"{d}: {w} {i}" for w, i in sorted(need - have)]
    if gone:
        sys.exit(f"not valid: {len(gone)} expected pairs are missing\n" + "\n".join(gone))
    return need


def check_study(d, strict=False):
    """The check of a study directory: every cold (rep-*) and warm (warm-*) directory compares every
    expected pair of the cold arm, and every A/A directory (aa-*, fewer parts) every one of its own."""
    reps, aas, warms = (sorted(glob.glob(os.path.join(d, p + "-*"))) for p in ("rep", "aa", "warm"))
    need = check_pairs(reps, strict=strict)
    if aas:
        check_pairs(aas, strict=strict)
    if warms:
        check_pairs(warms, warm=True, need=need, strict=strict)
    return need


def family(w):
    return w.split("/")[0] if "/" in w else w.split("-")[0]


def size(w):
    return w.split("-")[1] if "-" in w and "/" not in w else ""


def counts(plan):
    c = {"full scans": 0, "temp b-trees": 0, "correlated subqueries": 0, "automatic indexes": 0}
    # a SCAN of a co-routine, a materialized view, or a subquery reads no table
    inner = {
        d.split()[1]
        for d in (x.split("|", 2)[2] for x in plan)
        if d.split()[0] in ("CO-ROUTINE", "MATERIALIZE") and len(d.split()) > 1
    }
    for line in plan:
        d = line.split("|", 2)[2]
        w = d.split()
        if len(w) > 1 and (w[1] in inner or w[1].startswith("(subquery")):
            continue
        if d.startswith("SCAN ") and "INDEX" not in d and "CONSTANT ROW" not in d:
            c["full scans"] += 1
        if "TEMP B-TREE" in d:
            c["temp b-trees"] += 1
        if d.startswith("CORRELATED"):
            c["correlated subqueries"] += 1
        if "AUTOMATIC" in d:
            c["automatic indexes"] += 1
    return c


def sig(plan):
    out = []
    for line in plan:
        w = line.split("|", 2)[2].split()
        if w and w[0] in ("SCAN", "SEARCH", "CO-ROUTINE", "MATERIALIZE") and len(w) > 1:
            del w[1]
        out.append(re.sub(r"\b\d+\b", "#", " ".join(w)))
    return out


def worse(c, h):
    a, b = counts(c), counts(h)
    return [f"+{a[k] - b[k]} {k}" for k in a if a[k] > b[k]]


def paired(recs):
    """Statements with both sides run and the same rows."""
    for r in recs:
        c, h = r.get("compiled", {}), r.get("hand")
        if c.get("run") and h and h.get("exec_ns") and r.get("rows_match"):
            yield r


def ratio(r):
    return r["compiled"]["exec_ns"]["median"] / max(r["hand"]["exec_ns"]["median"], 1)


def us(ns):
    return f"{ns / 1000:,.1f}" if ns < 10_000_000 else f"{ns / 1000:,.0f}"


def gm(xs):
    return math.exp(sum(math.log(x) for x in xs) / len(xs)) if xs else float("nan")


def table(head, rows):
    out = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    out += ["| " + " | ".join(str(x) for x in r) + " |" for r in rows]
    return "\n".join(out)


def compile_table(recs):
    fams = {}
    for r in recs:
        fams.setdefault(family(r["workload"]), []).append(r["compiled"])
    rows = []
    for f, cs in fams.items():
        ok = [c for c in cs if c.get("ok")]
        med = sorted(c["compile_ns"]["median"] for c in ok)
        peak = sorted(c["compile_peak_bytes"] for c in ok)
        if not med:
            continue
        p90 = med[min(len(med) - 1, round(0.9 * (len(med) - 1)))]
        rows.append(
            [
                f,
                len(cs),
                len(cs) - len(ok),
                us(med[len(med) // 2]),
                us(p90),
                us(med[-1]),
                f"{peak[len(peak) // 2] / 1024:,.0f}",
                f"{peak[-1] / 1024:,.0f}",
            ]
        )
    return table(
        ["statements", "n", "refused", "median µs", "p90 µs", "max µs", "peak KiB median", "peak KiB max"], rows
    )


def pair_summary(recs):
    by = {}
    for r in recs:
        if not family(r["workload"]) == "labels":
            by.setdefault(r["workload"], []).append(r)
    rows = []
    for w, rs in by.items():
        ps = list(paired(rs))
        tried = [r for r in rs if r.get("hand") and r["compiled"].get("run")]
        if not tried:
            continue
        rat = [ratio(r) for r in ps]
        top = max(ps, key=ratio) if ps else None
        pg = [(r["compiled"]["run"]["pages_warm"] + 1) / (r["hand"]["pages_warm"] + 1) for r in ps]
        diff = sum(1 for r in ps if sig(r["compiled"]["run"]["plan"]) != sig(r["hand"]["plan"]))
        rows.append(
            [
                w,
                len(ps),
                len(tried) - len(ps),
                f"{gm(rat):.2f}",
                f"{ratio(top):.2f} ({top['id']})" if top else "",
                f"{gm(pg):.2f}",
                diff,
            ]
        )
    return table(
        [
            "workload",
            "pairs",
            "not comparable",
            "time ratio, geomean",
            "highest",
            "pages ratio, geomean",
            "plans differ",
        ],
        rows,
    )


def detail_table(recs):
    rows, idx = [], {}
    for r in paired(recs):
        if family(r["workload"]) in ("tpch", "ldbc"):
            idx[(r["id"], size(r["workload"]))] = r
    for pid in dict.fromkeys(k[0] for k in idx):
        s, lg = idx.get((pid, "small")), idx.get((pid, "large"))
        if not lg:
            continue
        c, h = lg["compiled"], lg["hand"]
        rows.append(
            [
                pid,
                us(c["compile_ns"]["median"]),
                us(s["hand"]["exec_ns"]["median"]) if s else "",
                f"{ratio(s):.2f}" if s else "",
                us(h["exec_ns"]["median"]),
                f"{ratio(lg):.2f}",
                f"{c['run']['pages_warm']}/{h['pages_warm']}",
                f"{c['run']['memory_peak_bytes'] / 1024:,.0f}/{h['memory_peak_bytes'] / 1024:,.0f}",
                ", ".join(worse(c["run"]["plan"], h["plan"]))
                or ("same" if sig(c["run"]["plan"]) == sig(h["plan"]) else "differs, no extra scan"),
            ]
        )
    return table(
        [
            "pair",
            "compile µs",
            "hand µs small",
            "ratio small",
            "hand µs large",
            "ratio large",
            "pages c/h large",
            "memory KiB c/h large",
            "plan, large",
        ],
        rows,
    )


def labels(recs):
    lab = {}
    for r in recs:
        m = re.fullmatch(r"labels-(\w+)-n(\d+)", r["workload"])
        if m and r["compiled"].get("run"):
            lab[(r["id"], m.group(1), int(m.group(2)))] = r
    return lab


def label_table(recs, sz):
    lab, rows = labels(recs), []
    for pid in dict.fromkeys(k[0] for k in lab):
        one = lab.get((pid, sz, 1))
        if not one:
            continue
        t1 = one["compiled"]["exec_ns"]["median"]
        row = [pid, us(t1)]
        for n in (2, 4, 8):
            r = lab.get((pid, sz, n))
            row.append(f"{r['compiled']['exec_ns']['median'] / t1:.2f}" if r else "")
        r8 = lab.get((pid, sz, 8))
        row.append(f"{r8['compiled']['run']['pages_warm']}/{one['compiled']['run']['pages_warm']}" if r8 else "")
        row.append(f"{ratio(r8):.2f}" if r8 and r8.get("hand") and r8["hand"].get("exec_ns") else "")
        rows.append(row)
    return table(
        ["statement", "1 table µs", "2 tables", "4 tables", "8 tables", "pages 8/1", "8 tables, compiled/hand union"],
        rows,
    )


def verdicts(recs):
    rows = []
    ok = [r["compiled"] for r in recs if r["compiled"].get("ok")]
    over = [
        r["id"]
        for r in recs
        if r["compiled"].get("ok")
        and (r["compiled"]["compile_ns"]["median"] > COMPILE_NS or r["compiled"]["compile_peak_bytes"] > COMPILE_BYTES)
    ]
    rows.append(["R1 compile", "median ≤ 1 ms, peak ≤ 1 MiB", len(ok), len(over), ", ".join(sorted(set(over))[:8])])
    ps = list(paired(recs))
    over = sorted({f"{r['id']}" for r in ps if worse(r["compiled"]["run"]["plan"], r["hand"]["plan"])})
    rows.append(
        [
            "R2 plan",
            "no extra scan, temp b-tree, correlated subquery, automatic index",
            len(ps),
            len(over),
            ", ".join(over[:8]),
        ]
    )

    def slow(r):
        h, c = r["hand"]["exec_ns"]["median"], r["compiled"]["exec_ns"]["median"]
        return c - h > SMALL_DIFF_NS if h < SMALL_NS else c / h > RATIO

    over = sorted({f"{r['id']} ({size(r['workload']) or family(r['workload'])})" for r in ps if slow(r)})
    rows.append(["R3 time", "≤ 1.25× (≤ +20 µs under 50 µs)", len(ps), len(over), ", ".join(over[:8])])
    big = [ratio(r) for r in ps if family(r["workload"]) in ("tpch", "ldbc") and size(r["workload"]) == "large"]
    rows.append(
        [
            "R3 geomean",
            "TPC-H and LDBC large ≤ 1.10×",
            len(big),
            int(gm(big) > GEOMEAN) if big else 0,
            f"{gm(big):.2f}" if big else "",
        ]
    )
    over = sorted(
        {
            r["id"]
            for r in ps
            if r["compiled"]["run"]["memory_peak_bytes"] > MEM_FACTOR * r["hand"]["memory_peak_bytes"] + MEM_SLACK
        }
    )
    rows.append(["R4 memory", "≤ 1.5× + 64 KiB", len(ps), len(over), ", ".join(over[:8])])
    over = sorted(
        {r["id"] for r in ps if r["compiled"]["run"]["pages_warm"] > PAGE_FACTOR * r["hand"]["pages_warm"] + PAGE_SLACK}
    )
    rows.append(["R5 pages", "≤ 1.1× + 4", len(ps), len(over), ", ".join(over[:8])])
    lab = labels(recs)
    checked, over = 0, []
    for (pid, sz, n), r in lab.items():
        one = lab.get((pid, sz, 1))
        if n != 8 or not one or sz != "large":
            continue
        checked += 1
        t = r["compiled"]["exec_ns"]["median"] / one["compiled"]["exec_ns"]["median"]
        p = r["compiled"]["run"]["pages_warm"]
        if t > LABEL_TIME or p > PAGE_FACTOR * one["compiled"]["run"]["pages_warm"] + LABEL_PAGES_PER_TABLE * 7:
            over.append(pid)
    rows.append(
        ["L labels", "8 tables ≤ 2× time, ≤ 1.1× + 3 pages per extra table", checked, len(over), ", ".join(over)]
    )
    return table(["rule", "limit", "checked", "over", "which"], rows)


def over(r):
    """The rules R3 to R5 that one pair crosses."""
    c, h = r["compiled"], r["hand"]
    hn, cn = h["exec_ns"]["median"], c["exec_ns"]["median"]
    out = []
    if (cn - hn > SMALL_DIFF_NS) if hn < SMALL_NS else (cn / hn > RATIO):
        out.append("R3")
    if c["run"]["memory_peak_bytes"] > MEM_FACTOR * h["memory_peak_bytes"] + MEM_SLACK:
        out.append("R4")
    if c["run"]["pages_warm"] > PAGE_FACTOR * h["pages_warm"] + PAGE_SLACK:
        out.append("R5")
    return out


def compare(before, after):
    """Pairs over a limit in either run, before and after (a -> b), and the R3 geometric mean."""
    b = {(r["workload"], r["id"]): r for r in paired(before)}
    rows = []
    for r in paired(after):
        o = b.get((r["workload"], r["id"]))
        if not o or not (over(o) or over(r)):
            continue

        def pair(f):
            return f"{f(o)} → {f(r)}"

        rows.append(
            [
                f"`{r['id']}`",
                r["workload"],
                pair(lambda x: f"{ratio(x):.2f}"),
                pair(lambda x: f"{x['compiled']['run']['vm_steps']:,}/{x['hand']['vm_steps']:,}"),
                pair(lambda x: f"{x['compiled']['run']['pages_warm']}/{x['hand']['pages_warm']}"),
                pair(
                    lambda x: (
                        f"{x['compiled']['run']['memory_peak_bytes'] / 1024:,.0f}/{x['hand']['memory_peak_bytes'] / 1024:,.0f}"
                    )
                ),
                ", ".join(over(o)) or "none",
                ", ".join(over(r)) or "none",
            ]
        )

    def big(recs):
        return [
            ratio(r)
            for r in paired(recs)
            if family(r["workload"]) in ("tpch", "ldbc") and size(r["workload"]) == "large"
        ]

    gb, ga = big(before), big(after)
    return (
        table(
            [
                "pair",
                "workload",
                "time c/h",
                "VM steps c/h",
                "pages c/h",
                "memory KiB c/h",
                "over before",
                "over after",
            ],
            rows,
        )
        + f"\n\nR3 geometric mean over the {len(ga)} large TPC-H and LDBC pairs: {gm(gb):.2f} → {gm(ga):.2f} (limit {GEOMEAN:.2f})."
    )


def plan_list(recs):
    out = []
    for r in paired(recs):
        c, h = sig(r["compiled"]["run"]["plan"]), sig(r["hand"]["plan"])
        if c != h:
            out.append(f"- `{r['id']}` ({r['workload']}): compiled `{' / '.join(c)}`; hand `{' / '.join(h)}`")
    return "\n".join(out)


def header(runs, dirs):
    cpus = sorted({r["cpu"] for r in runs})
    sq = sorted({r["sqlite_version"] for r in runs})
    commits = sorted({r["commit"][:10] for r in runs if r["commit"]})
    return (
        f"Generated by `report.py` from `{', '.join(os.path.relpath(d) for d in dirs)}`: "
        f"{len(runs)} parts, commit {', '.join(commits) or 'unknown'}, SQLite {', '.join(sq)}, "
        f"{runs[0]['profile']} build, budget {runs[0]['budget_ms']} ms per pair, on {'; '.join(cpus)}."
    )


def note_block(runs, recs, dirs):
    parts = [
        header(runs, dirs),
        "",
        "Compile time of every statement, warm, median of each statement's runs:",
        "",
        compile_table(recs),
        "",
        "Pairs, compiled against hand-written, on the same connection (ratio = compiled median / hand median; pages = warm page reads):",
        "",
        pair_summary(recs),
        "",
        "TPC-H and LDBC shaped pairs (c/h = compiled/hand):",
        "",
        detail_table(recs),
        "",
        "One label over N tables, large size, compiled time at N tables divided by compiled time at one table:",
        "",
        label_table(recs, "large"),
        "",
        "The same at the small size:",
        "",
        label_table(recs, "small"),
        "",
        "The rule against these figures:",
        "",
        verdicts(recs),
        "",
        "<details><summary>Pairs whose plan differs (aliases and numbers removed)</summary>",
        "",
        plan_list(recs),
        "",
        "</details>",
    ]
    return "\n".join(parts)


def mwu_p(a, b):
    """Two-sided Mann-Whitney U, normal approximation with tie correction."""
    n1, n2 = len(a), len(b)
    allv = sorted((v, i) for i, v in enumerate(a + b))
    ranks, i = [0.0] * (n1 + n2), 0
    ties = 0.0
    while i < len(allv):
        j = i
        while j + 1 < len(allv) and allv[j + 1][0] == allv[i][0]:
            j += 1
        for k in range(i, j + 1):
            ranks[allv[k][1]] = (i + j) / 2 + 1
        t = j - i + 1
        ties += t**3 - t
        i = j + 1
    u = sum(ranks[:n1]) - n1 * (n1 + 1) / 2
    n = n1 + n2
    sd = math.sqrt(n1 * n2 / 12 * ((n + 1) - ties / (n * (n - 1))))
    if sd == 0:
        return 1.0
    z = (abs(u - n1 * n2 / 2) - 0.5) / sd
    return math.erfc(max(z, 0) / math.sqrt(2))


def med(xs):
    return sorted(xs)[len(xs) // 2]


def ratios(by, key, rng):
    """Per pair: the median over the repetitions of each run's median, per side, their ratio,
    a bootstrap 95% interval of that ratio, and the Mann-Whitney p of the two sides."""
    out = []
    for (w, pid), rs in sorted(by.items()):
        rs = [r for r in rs if r["compiled"].get(key) and r["hand"].get(key)]
        if not rs:
            continue
        c = [r["compiled"][key]["median"] for r in rs]
        h = [r["hand"][key]["median"] for r in rs]
        boot = sorted(med([rng.choice(c) for _ in c]) / max(med([rng.choice(h) for _ in h]), 1) for _ in range(2000))
        out.append(
            {
                "w": w,
                "pid": pid,
                "n": len(rs),
                "c": med(c),
                "h": med(h),
                "r": med(c) / max(med(h), 1),
                "lo": boot[50],
                "hi": boot[1949],
                "p": mwu_p(c, h),
                "cs": c,
                "hs": h,
            }
        )
    return out


def ratio_rows(by, key, rng):
    """Per pair: ratio of the medians over the repetitions, bootstrap 95%, Mann-Whitney p."""
    return [
        [
            x["w"],
            x["pid"],
            x["n"],
            us(x["c"]),
            us(x["h"]),
            f"{x['r']:.3f}",
            f"{x['lo']:.3f} to {x['hi']:.3f}",
            f"{x['p']:.3g}",
        ]
        for x in ratios(by, key, rng)
    ]


def part_rows(by):
    """Per pair: the parts of the end-to-end time, median over the repetitions of each run's median."""
    rows = []
    for (w, pid), rs in sorted(by.items()):
        rs = [r for r in rs if r["compiled"].get("e2e_ns") and r["hand"].get("e2e_ns")]
        if not rs:
            continue

        def m(side, key):
            xs = [r[side][key]["median"] for r in rs if r[side].get(key)]
            return us(med(xs)) if xs else "n/a"

        def results(side):
            xs = [r[side]["e2e_run_ns"]["median"] - r[side]["exec_ns"]["median"] for r in rs]
            return us(med(xs))

        rows.append(
            [
                w,
                pid,
                m("compiled", "e2e_compile_ns"),
                m("compiled", "e2e_prepare_ns"),
                m("compiled", "exec_ns"),
                results("compiled"),
                m("hand", "e2e_prepare_ns"),
                m("hand", "exec_ns"),
                results("hand"),
                str(med([r["compiled"]["run"]["pages_warm"] for r in rs])),
                str(med([r["hand"]["pages_warm"] for r in rs])),
            ]
        )
    return rows


def process_rows(dirs):
    """Per part: peak RSS (largest over the repetitions); per workload: load time and file size."""
    rss, loads = {}, {}
    for d in dirs:
        for f in sorted(glob.glob(os.path.join(d, "*.jsonl"))):
            for line in open(f, encoding="utf-8"):
                r = json.loads(line)
                if r["kind"] == "process" and r.get("peak_rss_kib"):
                    rss[r["part"]] = max(rss.get(r["part"], 0), r["peak_rss_kib"])
                elif r["kind"] == "workload" and "load_ns" in r:
                    loads.setdefault(r["workload"], []).append((r["load_ns"], r["file_bytes"]))
    a = [[p, f"{k / 1024:.1f}"] for p, k in sorted(rss.items())]
    b = [
        [w, len(v), f"{med([x[0] for x in v]) / 1e6:.1f}", str(med([x[1] for x in v]))]
        for w, v in sorted(loads.items())
    ]
    return a, b


def study(dirs):
    """End to end first (owner rule of 2026-12-01 on #96), then its parts, then the rule's execution ratio."""
    _, recs = load(dirs)
    by = {}
    for r in paired(recs):
        by.setdefault((r["workload"], r["id"]), []).append(r)
    head = ["workload", "pair", "reps", "compiled µs", "hand µs", "ratio of medians", "bootstrap 95%", "Mann-Whitney p"]
    rss, loads = process_rows(dirs)
    out = [
        "End to end, query in and results out (compile, prepare and bind, step, rows to owned values):",
        "",
        table(head, ratio_rows(by, "e2e_ns", random.Random(96))),
        "",
        "Its parts, µs, median over the repetitions (results = end-to-end step and results minus step alone; "
        "routing and the DuckDB copy are not on this path); pages = warm page reads:",
        "",
        table(
            [
                "workload",
                "pair",
                "c compile",
                "c prepare",
                "c execute",
                "c results",
                "h prepare",
                "h execute",
                "h results",
                "c pages",
                "h pages",
            ],
            part_rows(by),
        ),
        "",
        "Execution alone, the figure rule R3 decides on (step every row, prepared statement):",
        "",
        table(head, ratio_rows(by, "exec_ns", random.Random(96))),
        "",
        "Peak RSS of each part's process, MiB (largest over the repetitions):",
        "",
        table(["part", "peak RSS MiB"], rss),
        "",
        "Load time and file size of each workload (median over the repetitions):",
        "",
        table(["workload", "loads", "load ms", "file bytes"], loads),
    ]
    return "\n".join(out)


def r3_limit(h_ns):
    """R3 for one pair as a ratio: 1.25, or the hand-written median plus 20 µs when it is under 50 µs."""
    return (h_ns + SMALL_DIFF_NS) / h_ns if h_ns < SMALL_NS else RATIO


def call(lo, hi, limit):
    """The reading written before the study: over only when the whole interval is above the limit,
    gray when it contains the limit."""
    return "over" if lo > limit else "within" if hi < limit else "gray"


def geomean_boot(xs, rng):
    """Geometric mean of the ratios of medians, with a bootstrap 95% over each pair's repetitions."""

    def one(x):
        return med([rng.choice(x["cs"]) for _ in x["cs"]]) / max(med([rng.choice(x["hs"]) for _ in x["hs"]]), 1)

    boot = sorted(gm([one(x) for x in xs]) for _ in range(2000))
    return gm([x["r"] for x in xs]), boot[50], boot[1949]


def warm_paired(recs, keys):
    """Warm-arm records (#131) of the pairs that the cold arm compared, with the same rows."""
    for r in recs:
        c, h = r.get("compiled", {}), r.get("hand") or {}
        if (
            r.get("warm")
            and r.get("rows_match")
            and c.get("e2e_ns")
            and h.get("e2e_ns")
            and (r["workload"], r["id"]) in keys
        ):
            yield r


def cache_totals(recs):
    """The program cache over every timed warm pair: compiled calls after the warm-up, and the
    hits, misses, evictions, and bypasses during them."""
    t = {"pairs": 0, "calls": 0, "hits": 0, "misses": 0, "evictions": 0, "bypasses": 0}
    for r in recs:
        ca = (r.get("compiled") or {}).get("cache")
        if not r.get("warm") or not ca:
            continue
        t["pairs"] += 1
        t["calls"] += ca["calls"]
        for k in ("hits", "misses", "evictions", "bypasses"):
            t[k] += ca["during"][k]
    t["all_hit"] = t["pairs"] > 0 and t["hits"] == t["calls"] and t["misses"] == 0
    return t


def reading_rows(xs, big, g, glo, ghi, gcall, what):
    """R3's verdict rows, for the figure named by `what`."""

    def which(c):
        return ", ".join(f"`{x['pid']}` ({x['w']}, {x['r']:.3f})" for x in xs if x["call"] == c) or "none"

    return [
        [
            f"{what}, per pair",
            "≤ 1.25× (≤ +20 µs when the hand-written median is under 50 µs), whole 95% interval",
            len(xs),
            sum(x["call"] == "within" for x in xs),
            sum(x["call"] == "gray" for x in xs),
            sum(x["call"] == "over" for x in xs),
            which("gray"),
            which("over"),
        ],
        [
            f"{what}, geometric mean",
            f"{len(big)} large TPC-H and LDBC pairs ≤ {GEOMEAN:.2f}×, whole 95% interval",
            1,
            int(gcall == "within"),
            int(gcall == "gray"),
            int(gcall == "over"),
            f"{g:.3f} ({glo:.3f} to {ghi:.3f})" if gcall == "gray" else "",
            f"{g:.3f}" if gcall == "over" else "",
        ],
    ]


def host_facts(d):
    """The host conditions and the validity rule of the note: the lane's cores against
    Cpus_allowed_list, and the throttle counters at the start and the end (host.txt)."""
    lines = open(os.path.join(d, "host.txt"), encoding="utf-8").read().splitlines()
    i = next(n for n, x in enumerate(lines) if x.startswith("start "))
    head, tail = lines[:i], lines[i + 1 :]

    def kv(x):
        w = x.split()
        return dict(zip(w[::2], w[1::2]))

    def throttle(ls):
        return {
            x.split()[1]: {k: int(v) for k, v in kv(" ".join(x.split()[2:])).items() if v.isdigit()}
            for x in ls
            if x.startswith("throttle ")
        }

    allowed = next(x.split()[1] for x in head if x.startswith("Cpus_allowed_list"))
    lane = kv(next(x for x in head if x.startswith("lane ")))
    tg = kv(next(x for x in head if x.startswith("no_turbo ")))
    t0, t1 = throttle(head), throttle(tail)
    start, end = lines[i].split()[1], next(x.split()[1] for x in tail if x.startswith("end "))
    wall = (datetime.datetime.fromisoformat(end) - datetime.datetime.fromisoformat(start)).total_seconds()
    grew = any(t1[c].get(k) != v for c in t0 for k, v in t0[c].items())
    deltas = "; ".join(
        f"{c}: core +{t1[c]['core'] - t0[c]['core']:,} events (+{(t1[c]['core_ms'] - t0[c]['core_ms']) / 1000:.1f} s), "
        f"package +{t1[c]['package'] - t0[c]['package']:,} events (+{(t1[c]['package_ms'] - t0[c]['package_ms']) / 1000:.1f} s)"
        for c in sorted(t0)
    )
    text = (
        f"Host: lane `{lane['lane']}`, cores {lane['cpus']} (`Cpus_allowed_list` {allowed}), governor "
        f"`{tg['governor']}`, turbo {'on' if tg['no_turbo'] == '0' else 'off'}, {start} to {end} ({wall / 60:.0f} min)."
    )
    ev = os.path.join(d, "lane-evidence.json")
    if os.path.exists(ev):
        e = json.load(open(ev, encoding="utf-8"))
        text += f" Package temperature {e['pkg_c_start']:.0f} °C at the start and {e['pkg_c_end']:.0f} °C at the end."
        beside = [
            f"`{x['job']}` on lane `{x['host_lane']}` for {x['overlap_s']:.0f} s" for x in e.get("host_co_runners", [])
        ]
        text += f" Beside it on the host: {', '.join(beside) if beside else 'nothing'}."
    text += f" Throttle counters of the lane's cores during the run: {deltas}."
    own, flat = allowed == lane["cpus"], not grew
    valid = (
        f"Validity by the rule written before the run: the cores are the lane's own, {'yes' if own else 'no'}; "
        f"the throttle counters did not grow, {'yes' if flat else 'no'}. "
        + (
            "The run is valid."
            if own and flat
            else "The run is not valid by that rule: its figures are reported, and its verdicts decide nothing."
        )
    )
    return text, valid, own and flat


def timed(d):
    """The study section of the note and the summary for the issue comment, from one study directory."""
    reps = sorted(glob.glob(os.path.join(d, "rep-*")))
    aas = sorted(glob.glob(os.path.join(d, "aa-*")))
    warms = sorted(glob.glob(os.path.join(d, "warm-*")))
    runs, recs = load(reps)
    by = {}
    for r in paired(recs):
        by.setdefault((r["workload"], r["id"]), []).append(r)
    _, aa_recs = load(aas)
    aa_by = {}
    for r in paired(aa_recs):
        aa_by.setdefault((r["workload"], r["id"]), []).append(r)
    head = ["workload", "pair", "reps", "compiled µs", "hand µs", "ratio of medians", "bootstrap 95%", "Mann-Whitney p"]
    e2e, ex = ratios(by, "e2e_ns", random.Random(96)), ratios(by, "exec_ns", random.Random(96))
    for x in ex:
        x["lim"] = r3_limit(x["h"])
        x["call"] = call(x["lo"], x["hi"], x["lim"])
    big = [x for x in ex if family(x["w"]) in ("tpch", "ldbc") and size(x["w"]) == "large"]
    g, glo, ghi = geomean_boot(big, random.Random(96))
    gcall = call(glo, ghi, GEOMEAN)

    def which(xs, c):
        return ", ".join(f"`{x['pid']}` ({x['w']}, {x['r']:.3f})" for x in xs if x["call"] == c) or "none"

    verdict = table(
        ["rule", "limit", "checked", "within", "gray", "over", "which gray", "which over"],
        [
            [
                "R3 time, per pair",
                "≤ 1.25× (≤ +20 µs when the hand-written median is under 50 µs), whole 95% interval",
                len(ex),
                sum(x["call"] == "within" for x in ex),
                sum(x["call"] == "gray" for x in ex),
                sum(x["call"] == "over" for x in ex),
                which(ex, "gray"),
                which(ex, "over"),
            ],
            [
                "R3 geometric mean",
                f"{len(big)} large TPC-H and LDBC pairs ≤ {GEOMEAN:.2f}×, whole 95% interval",
                1,
                int(gcall == "within"),
                int(gcall == "gray"),
                int(gcall == "over"),
                f"{g:.3f} ({glo:.3f} to {ghi:.3f})" if gcall == "gray" else "",
                f"{g:.3f}" if gcall == "over" else "",
            ],
        ],
    )
    comp = {
        k: med([r["compiled"]["e2e_compile_ns"]["median"] for r in rs if r["compiled"].get("e2e_compile_ns")] or [0])
        for k, rs in by.items()
    }
    small = [x for x in e2e if x["h"] < SMALL_NS]
    cs = [comp[(x["w"], x["pid"])] for x in small]
    over125 = [x for x in big if x["r"] > RATIO]
    aa = ratios(aa_by, "e2e_ns", random.Random(96)) + ratios(aa_by, "exec_ns", random.Random(96))
    aa_in = sum(x["lo"] <= 1 <= x["hi"] for x in aa)
    hosttext, valid, _ = host_facts(d)
    rss, loads = process_rows(reps)
    if warms:
        # the warm arm (#131): end to end through the Database API, its cache warmed
        _, warm_recs = load(warms, warm=True)
        warm_by = {}
        for r in warm_paired(warm_recs, by):
            warm_by.setdefault((r["workload"], r["id"]), []).append(r)
        we = ratios(warm_by, "e2e_ns", random.Random(96))
        for x in we:
            x["lim"] = r3_limit(x["h"])
            x["call"] = call(x["lo"], x["hi"], x["lim"])
        wbig = [x for x in we if family(x["w"]) in ("tpch", "ldbc") and size(x["w"]) == "large"]
        wg, wglo, wghi = geomean_boot(wbig, random.Random(96))
        wgcall = call(wglo, wghi, GEOMEAN)
        we_by = {(x["w"], x["pid"]): x for x in we}
        wsmall = [we_by[(x["w"], x["pid"])] for x in small if (x["w"], x["pid"]) in we_by]
        ct = cache_totals(warm_recs)
        wverdict = table(
            ["figure", "limit", "checked", "within", "gray", "over", "which gray", "which over"],
            reading_rows(we, wbig, wg, wglo, wghi, wgcall, "warm end to end"),
        )
        wrss = dict(process_rows(warms)[0])
        rss = [[p, m, wrss.get(p, "")] for p, m in rss]
        wparts = []
        if wsmall:
            wparts.append(
                f"for the same {len(wsmall)} pairs, the compiled side takes {min(x['r'] for x in wsmall):.2f} to "
                f"{max(x['r'] for x in wsmall):.2f} times as long (median {med([x['r'] for x in wsmall]):.2f})."
            )
        if wbig:
            wparts.append(
                f"The geometric mean over the {len(wbig)} large TPC-H and LDBC pairs is {wg:.3f} (bootstrap "
                f"95% {wglo:.3f} to {wghi:.3f})."
            )
        wparts.append(
            f"Read against R3's limits, as a measurement and not a gate: {sum(x['call'] == 'within' for x in we)} of "
            f"{len(we)} pairs within, {sum(x['call'] == 'gray' for x in we)} gray, "
            f"{sum(x['call'] == 'over' for x in we)} over" + (f"; the geometric mean {wgcall}." if wbig else ".")
        )
        warm_bullets = [
            "End to end and warm (the compiled side through the `Database` connection's `cypher()`, its cache of "
            "compiled programs warmed by one untimed call per statement): " + " ".join(wparts),
            (
                f"The cache in the warm arm: {ct['hits']:,} hits in {ct['calls']:,} compiled calls after the warm-up "
                f"({ct['pairs']:,} pair runs), {ct['misses']} misses, {ct['evictions']} evictions, {ct['bypasses']} "
                f"bypasses; every timed call hit the cache: {'yes' if ct['all_hit'] else 'no'}."
            ),
        ]
    header_line = (
        f"Generated by `report.py --timed {os.path.relpath(d)}`: {len(reps)} repetitions of "
        f"{len(runs) // max(len(reps), 1)} parts and {len(aas)} A/A repetitions"
        + (f" and {len(warms)} warm repetitions" if warms else "")
        + ", commit "
        f"{', '.join(sorted({r['commit'][:10] for r in runs}))}, SQLite "
        f"{', '.join(sorted({r['sqlite_version'] for r in runs}))}, {runs[0]['profile']} build, budget "
        f"{runs[0]['budget_ms']} ms per pair, on {'; '.join(sorted({r['cpu'] for r in runs}))}."
    )
    summary = [
        f"End to end and cold (every call compiles; this path has no cache of compiled programs): for the {len(small)} "
        f"pairs whose hand-written end-to-end median is under 50 µs, the compiled side takes {min(x['r'] for x in small):.1f} "
        f"to {max(x['r'] for x in small):.1f} times as long (median {med([x['r'] for x in small]):.1f}), and compile alone "
        f"is {us(min(cs))} to {us(max(cs))} µs of it (median per pair).",
        f"Execution alone (R3): the geometric mean over the {len(big)} large TPC-H and LDBC pairs is {g:.3f} (bootstrap 95% "
        f"{glo:.3f} to {ghi:.3f}, limit {GEOMEAN:.2f}), {gcall}. Large pairs whose ratio of medians is over {RATIO:.2f}: "
        + (
            ", ".join(
                f"`{x['pid']}` {x['r']:.3f} (95% {x['lo']:.3f} to {x['hi']:.3f}, limit {x['lim']:.3f}, {x['call']})"
                for x in over125
            )
            or "none"
        )
        + ".",
        f"A/A arm (hand-written SQL on both sides, large TPC-H and LDBC, end to end and execution): {aa_in} of {len(aa)} "
        f"intervals contain 1.",
    ]
    if warms:
        summary[1:1] = warm_bullets
    if warms:

        def both(x):
            y = we_by.get((x["w"], x["pid"]))
            warm = (
                [
                    us(y["c"]),
                    us(y["h"]),
                    f"{y['r']:.3f} ({y['lo']:.3f} to {y['hi']:.3f})",
                    f"{y['p']:.3g}",
                    f"{y['lim']:.3f}",
                    y["call"],
                ]
                if y
                else ["", "", "not measured", "", "", ""]
            )
            return [
                x["w"],
                x["pid"],
                x["n"],
                us(x["c"]),
                us(x["h"]),
                f"{x['r']:.3f} ({x['lo']:.3f} to {x['hi']:.3f})",
                f"{x['p']:.3g}",
                *warm,
            ]

        e2e_part = [
            "End to end, query in and results out (rows to owned values), cold and warm side by side. Cold: every call "
            "compiles (compile, prepare and bind, step), on the harness's connection. Warm: the compiled side is one "
            "`cypher()` call on a `Database` connection whose cache holds the program; the hand-written side is the "
            "same as cold. Ratio of the medians over the repetitions with its bootstrap 95% interval, the Mann-Whitney "
            "p, and the warm ratio read against R3's limit for the pair (a measurement, not a gate):",
            "",
            table(
                [
                    "workload",
                    "pair",
                    "reps",
                    "cold c µs",
                    "cold h µs",
                    "cold ratio (95%)",
                    "cold p",
                    "warm c µs",
                    "warm h µs",
                    "warm ratio (95%)",
                    "warm p",
                    "R3 limit",
                    "warm reading",
                ],
                [both(x) for x in e2e],
            ),
            "",
            "The warm end-to-end ratios read against R3's limits, in R3's form (a measurement, not a gate):",
            "",
            wverdict,
            "",
        ]
    else:
        e2e_part = [
            "End to end, query in and results out, cold (compile, prepare and bind, step, rows to owned values):",
            "",
            table(
                head,
                [
                    [
                        x["w"],
                        x["pid"],
                        x["n"],
                        us(x["c"]),
                        us(x["h"]),
                        f"{x['r']:.3f}",
                        f"{x['lo']:.3f} to {x['hi']:.3f}",
                        f"{x['p']:.3g}",
                    ]
                    for x in e2e
                ],
            ),
            "",
        ]
    block = "\n".join(
        [
            header_line,
            "",
            hosttext,
            "",
            valid,
            "",
            *[f"- {s}" for s in summary],
            "",
            *e2e_part,
            "Its parts, µs, median over the repetitions (results = end-to-end step and results minus step alone; "
            "routing and the DuckDB copy are not on this path); pages = warm page reads:",
            "",
            table(
                [
                    "workload",
                    "pair",
                    "c compile",
                    "c prepare",
                    "c execute",
                    "c results",
                    "h prepare",
                    "h execute",
                    "h results",
                    "c pages",
                    "h pages",
                ],
                part_rows(by),
            ),
            "",
            "Execution alone, the figure R3 decides on (step every row, prepared statement), with R3's limit as a ratio "
            "for the pair and the reading of its interval:",
            "",
            table(
                head + ["R3 limit", "R3"],
                [
                    [
                        x["w"],
                        x["pid"],
                        x["n"],
                        us(x["c"]),
                        us(x["h"]),
                        f"{x['r']:.3f}",
                        f"{x['lo']:.3f} to {x['hi']:.3f}",
                        f"{x['p']:.3g}",
                        f"{x['lim']:.3f}",
                        x["call"],
                    ]
                    for x in ex
                ],
            ),
            "",
            "R3's verdicts:",
            "",
            verdict,
            "",
            f"A/A check: {aa_in} of {len(aa)} intervals contain 1.",
            "",
            "<details><summary>The A/A arm, end to end and execution alone</summary>",
            "",
            table(head, ratio_rows(aa_by, "e2e_ns", random.Random(96))),
            "",
            table(head, ratio_rows(aa_by, "exec_ns", random.Random(96))),
            "",
            "</details>",
            "",
            "Peak RSS of each part's process, MiB (largest over the repetitions"
            + ("; the warm arm's processes beside the cold arm's" if warms else "")
            + "):",
            "",
            table(["part", "peak RSS MiB"] + (["warm arm"] if warms else []), rss),
            "",
            "Load time and file size of each workload (median over the repetitions):",
            "",
            table(["workload", "loads", "load ms", "file bytes"], loads),
        ]
    )
    e2e_by = {(x["w"], x["pid"]): x for x in e2e}

    def warm_cell(x):
        y = we_by.get((x["w"], x["pid"])) if warms else None
        return [f"{y['r']:.2f}" if y else ""] if warms else []

    comment = (
        "\n".join(
            [
                header_line,
                "",
                hosttext,
                "",
                valid,
                "",
                *[f"- {s}" for s in summary],
                "",
                verdict,
                "",
                *(
                    ["Warm end to end against R3's limits (a measurement, not a gate):", "", wverdict, ""]
                    if warms
                    else []
                ),
                "The large TPC-H and LDBC pairs (c/h = compiled/hand; end to end is cold"
                + (", and warm through the cache" if warms else "")
                + "):",
                "",
                table(
                    ["pair", "end to end c/h"]
                    + (["warm end to end c/h"] if warms else [])
                    + ["execution c/h", "bootstrap 95%", "R3 limit", "R3"],
                    [
                        [
                            f"`{x['pid']}`",
                            f"{e2e_by[(x['w'], x['pid'])]['r']:.2f}" if (x["w"], x["pid"]) in e2e_by else "",
                            *warm_cell(x),
                            f"{x['r']:.3f}",
                            f"{x['lo']:.3f} to {x['hi']:.3f}",
                            f"{x['lim']:.3f}",
                            x["call"],
                        ]
                        for x in big
                    ],
                ),
            ]
        )
        + "\n"
    )
    return block, comment


def splice(path, begin, end, block):
    text = open(path, encoding="utf-8").read()
    head, rest = text.split(begin, 1)
    _, tail = rest.split(end, 1)
    open(path, "w", encoding="utf-8").write(f"{head}{begin}\n{block}\n{end}{tail}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("dirs", nargs="*")
    ap.add_argument("--note")
    ap.add_argument("--comment")
    ap.add_argument("--study", action="store_true")
    ap.add_argument("--timed", help="a timed study's directory: writes the study section of the note")
    ap.add_argument("--before", help="results of the same parts before a change")
    ap.add_argument("--check", help="a study's directory: only fail if an expected pair is missing")
    a = ap.parse_args()
    if a.check:
        n = len(check_study(a.check, strict=True))
        print(f"every expected pair is compared: {n}")
        return
    if a.timed:
        check_study(a.timed)
        block, comment = timed(a.timed)
        if a.note:
            splice(a.note, STUDY_BEGIN, STUDY_END, block)
        if a.comment:
            open(a.comment, "w", encoding="utf-8").write(comment)
        if not a.note and not a.comment:
            print(block)
        return
    if not a.dirs:
        ap.error("give result directories, or --timed")
    check_pairs(a.dirs)
    if a.study:
        print(study(a.dirs))
        return
    runs, recs = load(a.dirs)
    if not runs:
        sys.exit("no runs found")
    block = note_block(runs, recs, a.dirs)
    if a.before:
        before_runs, before = load([a.before])
        print(f"Before: {header(before_runs, [a.before])}\n\nAfter: {header(runs, a.dirs)}\n\n{compare(before, recs)}")
        return
    if a.note:
        splice(a.note, BEGIN, END, block)
    if a.comment:
        open(a.comment, "w", encoding="utf-8").write(
            "\n\n".join(
                [
                    header(runs, a.dirs),
                    pair_summary(recs),
                    detail_table(recs),
                    label_table(recs, "large"),
                    verdicts(recs),
                ]
            )
            + "\n"
        )
    if not a.note and not a.comment:
        print(block)


if __name__ == "__main__":
    main()
