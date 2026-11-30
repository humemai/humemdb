"""Tables and rule verdicts for the overhead harness (issue #96).

One run:   uv run --no-project python report.py results/<run> --note ../../cypher-overhead.md
           [--comment comment.md]
A study:   uv run --no-project python report.py --study results/<study>/rep-*
A change:  uv run --no-project python report.py results/<after> --before results/<before>

The first form writes the generated tables between the result markers of the note (and the
summary for the issue comment). The second form reads repeated runs of the same parts and
gives, per pair, the median ratio over the repetitions, a bootstrap 95% interval, and the
Mann-Whitney U p-value of the per-repetition medians. Every figure in the note comes from here.
"""

import argparse
import glob
import json
import math
import os
import random
import re
import sys

BEGIN, END = "<!-- results:begin -->", "<!-- results:end -->"

# The rule, as written in the note before the first run.
COMPILE_NS, COMPILE_BYTES = 1_000_000, 1 << 20
RATIO, GEOMEAN, SMALL_NS, SMALL_DIFF_NS = 1.25, 1.10, 50_000, 20_000
MEM_FACTOR, MEM_SLACK = 1.5, 65536
PAGE_FACTOR, PAGE_SLACK = 1.1, 4
LABEL_TIME, LABEL_PAGES_PER_TABLE = 2.0, 3


def load(dirs):
    runs, recs = [], []
    for d in dirs:
        for f in sorted(glob.glob(os.path.join(d, "*.jsonl"))):
            for line in open(f, encoding="utf-8"):
                r = json.loads(line)
                if r["kind"] == "run":
                    runs.append(r)
                elif r["kind"] == "statement":
                    r["rep"] = d
                    recs.append(r)
    return runs, recs


def family(w):
    return w.split("/")[0] if "/" in w else w.split("-")[0]


def size(w):
    return w.split("-")[1] if "-" in w and "/" not in w else ""


def counts(plan):
    c = {"full scans": 0, "temp b-trees": 0, "correlated subqueries": 0, "automatic indexes": 0}
    # a SCAN of a co-routine, a materialized view, or a subquery reads no table
    inner = {d.split()[1] for d in (x.split("|", 2)[2] for x in plan)
             if d.split()[0] in ("CO-ROUTINE", "MATERIALIZE") and len(d.split()) > 1}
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
        rows.append([f, len(cs), len(cs) - len(ok), us(med[len(med) // 2]), us(p90), us(med[-1]),
                     f"{peak[len(peak) // 2] / 1024:,.0f}", f"{peak[-1] / 1024:,.0f}"])
    return table(["statements", "n", "refused", "median µs", "p90 µs", "max µs",
                  "peak KiB median", "peak KiB max"], rows)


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
        rows.append([w, len(ps), len(tried) - len(ps), f"{gm(rat):.2f}",
                     f"{ratio(top):.2f} ({top['id']})" if top else "", f"{gm(pg):.2f}", diff])
    return table(["workload", "pairs", "not comparable", "time ratio, geomean", "highest",
                  "pages ratio, geomean", "plans differ"], rows)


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
        rows.append([
            pid,
            us(c["compile_ns"]["median"]),
            us(s["hand"]["exec_ns"]["median"]) if s else "",
            f"{ratio(s):.2f}" if s else "",
            us(h["exec_ns"]["median"]),
            f"{ratio(lg):.2f}",
            f"{c['run']['pages_warm']}/{h['pages_warm']}",
            f"{c['run']['memory_peak_bytes'] / 1024:,.0f}/{h['memory_peak_bytes'] / 1024:,.0f}",
            ", ".join(worse(c["run"]["plan"], h["plan"])) or (
                "same" if sig(c["run"]["plan"]) == sig(h["plan"]) else "differs, no extra scan"),
        ])
    return table(["pair", "compile µs", "hand µs small", "ratio small", "hand µs large",
                  "ratio large", "pages c/h large", "memory KiB c/h large", "plan, large"], rows)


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
    return table(["statement", "1 table µs", "2 tables", "4 tables", "8 tables", "pages 8/1",
                  "8 tables, compiled/hand union"], rows)


def verdicts(recs):
    rows = []
    ok = [r["compiled"] for r in recs if r["compiled"].get("ok")]
    over = [r["id"] for r in recs if r["compiled"].get("ok") and (
        r["compiled"]["compile_ns"]["median"] > COMPILE_NS or r["compiled"]["compile_peak_bytes"] > COMPILE_BYTES)]
    rows.append(["R1 compile", "median ≤ 1 ms, peak ≤ 1 MiB", len(ok), len(over), ", ".join(sorted(set(over))[:8])])
    ps = list(paired(recs))
    over = sorted({f"{r['id']}" for r in ps if worse(r["compiled"]["run"]["plan"], r["hand"]["plan"])})
    rows.append(["R2 plan", "no extra scan, temp b-tree, correlated subquery, automatic index", len(ps), len(over), ", ".join(over[:8])])
    def slow(r):
        h, c = r["hand"]["exec_ns"]["median"], r["compiled"]["exec_ns"]["median"]
        return c - h > SMALL_DIFF_NS if h < SMALL_NS else c / h > RATIO
    over = sorted({f"{r['id']} ({size(r['workload']) or family(r['workload'])})" for r in ps if slow(r)})
    rows.append(["R3 time", "≤ 1.25× (≤ +20 µs under 50 µs)", len(ps), len(over), ", ".join(over[:8])])
    big = [ratio(r) for r in ps if family(r["workload"]) in ("tpch", "ldbc") and size(r["workload"]) == "large"]
    rows.append(["R3 geomean", "TPC-H and LDBC large ≤ 1.10×", len(big), int(gm(big) > GEOMEAN) if big else 0, f"{gm(big):.2f}" if big else ""])
    over = sorted({r["id"] for r in ps if r["compiled"]["run"]["memory_peak_bytes"] > MEM_FACTOR * r["hand"]["memory_peak_bytes"] + MEM_SLACK})
    rows.append(["R4 memory", "≤ 1.5× + 64 KiB", len(ps), len(over), ", ".join(over[:8])])
    over = sorted({r["id"] for r in ps if r["compiled"]["run"]["pages_warm"] > PAGE_FACTOR * r["hand"]["pages_warm"] + PAGE_SLACK})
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
    rows.append(["L labels", "8 tables ≤ 2× time, ≤ 1.1× + 3 pages per extra table", checked, len(over), ", ".join(over)])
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
        rows.append([f"`{r['id']}`", r["workload"],
                     pair(lambda x: f"{ratio(x):.2f}"),
                     pair(lambda x: f"{x['compiled']['run']['vm_steps']:,}/{x['hand']['vm_steps']:,}"),
                     pair(lambda x: f"{x['compiled']['run']['pages_warm']}/{x['hand']['pages_warm']}"),
                     pair(lambda x: f"{x['compiled']['run']['memory_peak_bytes'] / 1024:,.0f}/{x['hand']['memory_peak_bytes'] / 1024:,.0f}"),
                     ", ".join(over(o)) or "none", ", ".join(over(r)) or "none"])
    def big(recs):
        return [ratio(r) for r in paired(recs) if family(r["workload"]) in ("tpch", "ldbc") and size(r["workload"]) == "large"]
    gb, ga = big(before), big(after)
    return (table(["pair", "workload", "time c/h", "VM steps c/h", "pages c/h", "memory KiB c/h", "over before", "over after"], rows)
            + f"\n\nR3 geometric mean over the {len(ga)} large TPC-H and LDBC pairs: {gm(gb):.2f} → {gm(ga):.2f} (limit {GEOMEAN:.2f}).")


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
    return (f"Generated by `report.py` from `{', '.join(os.path.relpath(d) for d in dirs)}`: "
            f"{len(runs)} parts, commit {', '.join(commits) or 'unknown'}, SQLite {', '.join(sq)}, "
            f"{runs[0]['profile']} build, budget {runs[0]['budget_ms']} ms per pair, on {'; '.join(cpus)}.")


def note_block(runs, recs, dirs):
    parts = [header(runs, dirs), "", "Compile time of every statement, warm, median of each statement's runs:", "",
             compile_table(recs), "", "Pairs, compiled against hand-written, on the same connection (ratio = compiled median / hand median; pages = warm page reads):", "",
             pair_summary(recs), "", "TPC-H and LDBC shaped pairs (c/h = compiled/hand):", "", detail_table(recs), "",
             "One label over N tables, large size, compiled time at N tables divided by compiled time at one table:", "",
             label_table(recs, "large"), "", "The same at the small size:", "", label_table(recs, "small"), "",
             "The rule against these figures:", "", verdicts(recs), "",
             "<details><summary>Pairs whose plan differs (aliases and numbers removed)</summary>", "",
             plan_list(recs), "", "</details>"]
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
        ties += t ** 3 - t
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


def ratio_rows(by, key, rng):
    """Per pair: ratio of the medians over the repetitions, bootstrap 95%, Mann-Whitney p."""
    rows = []
    for (w, pid), rs in sorted(by.items()):
        rs = [r for r in rs if r["compiled"].get(key) and r["hand"].get(key)]
        if not rs:
            continue
        c = [r["compiled"][key]["median"] for r in rs]
        h = [r["hand"][key]["median"] for r in rs]
        boot = sorted(med([rng.choice(c) for _ in c]) / max(med([rng.choice(h) for _ in h]), 1) for _ in range(2000))
        rows.append([w, pid, len(rs), us(med(c)), us(med(h)), f"{med(c) / max(med(h), 1):.3f}",
                     f"{boot[50]:.3f} to {boot[1949]:.3f}", f"{mwu_p(c, h):.3g}"])
    return rows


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
        rows.append([w, pid, m("compiled", "e2e_compile_ns"), m("compiled", "e2e_prepare_ns"),
                     m("compiled", "exec_ns"), results("compiled"), m("hand", "e2e_prepare_ns"),
                     m("hand", "exec_ns"), results("hand"),
                     str(med([r["compiled"]["run"]["pages_warm"] for r in rs])),
                     str(med([r["hand"]["pages_warm"] for r in rs]))])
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
    b = [[w, len(v), f"{med([x[0] for x in v]) / 1e6:.1f}", str(med([x[1] for x in v]))] for w, v in sorted(loads.items())]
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
        "End to end, query in and results out (compile, prepare and bind, step, rows to owned values):", "",
        table(head, ratio_rows(by, "e2e_ns", random.Random(96))), "",
        "Its parts, µs, median over the repetitions (results = end-to-end step and results minus step alone; "
        "routing and the DuckDB copy are not on this path); pages = warm page reads:", "",
        table(["workload", "pair", "c compile", "c prepare", "c execute", "c results", "h prepare", "h execute",
               "h results", "c pages", "h pages"], part_rows(by)), "",
        "Execution alone, the figure rule R3 decides on (step every row, prepared statement):", "",
        table(head, ratio_rows(by, "exec_ns", random.Random(96))), "",
        "Peak RSS of each part's process, MiB (largest over the repetitions):", "",
        table(["part", "peak RSS MiB"], rss), "",
        "Load time and file size of each workload (median over the repetitions):", "",
        table(["workload", "loads", "load ms", "file bytes"], loads),
    ]
    return "\n".join(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("dirs", nargs="+")
    ap.add_argument("--note")
    ap.add_argument("--comment")
    ap.add_argument("--study", action="store_true")
    ap.add_argument("--before", help="results of the same parts before a change")
    a = ap.parse_args()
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
        text = open(a.note, encoding="utf-8").read()
        head, rest = text.split(BEGIN, 1)
        _, tail = rest.split(END, 1)
        open(a.note, "w", encoding="utf-8").write(f"{head}{BEGIN}\n{block}\n{END}{tail}")
    if a.comment:
        open(a.comment, "w", encoding="utf-8").write("\n\n".join([
            header(runs, a.dirs), pair_summary(recs), detail_table(recs), label_table(recs, "large"), verdicts(recs)]) + "\n")
    if not a.note and not a.comment:
        print(block)


if __name__ == "__main__":
    main()
