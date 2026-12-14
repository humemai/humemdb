"""Report of the graph-scale study (humemdb#429): tables and validity checks from results.jsonl.

Usage: uv run --no-project python -I -B report.py <results.jsonl> [--growth growth.jsonl] [--env env.txt] [--lanes lanes-start.txt]

Rules, written before any timed run (docs of the kit, README "Validity"):
  V1 every repetition ran with the cores of its lane (env.txt: Cpus_allowed_list equals HUMEM_HOST_CPUS)
  V2 the throttle counters did not grow between the start and the end of the run (env.txt)
  V3 no other lane or job ran at the start (lanes-start.txt: "busy: none")
  V4 A/A: for every design and query with a p50 of at least 100 us, the main and aa medians of p50 differ
     by less than 10 percent; a cell outside is marked noisy and is not read
  V5 every design gives the same answer to every read query (the checksums), else the query is reported
     wrong for that design and not timed
Dry runs and smoke runs measure nothing: the report says so and prints no verdicts.
Statistic: per repetition the p50 and p99 of its samples; the figure is the median of those over the
repetitions of the arm, with a bootstrap 95 percent interval (2000 resamples of the repetitions, seed 429).
"""

import json
import random
import statistics
import sys
from collections import Counter, defaultdict

READS = [
    "point",
    "label_count",
    "filter_idx",
    "filter_noidx",
    "filter_jx",
    "hop1",
    "hop1_all",
    "hop2",
    "anyhop",
    "path13",
    "shortest",
]
WRITES = ["insert", "update"]


def boot(vals, rng):
    if len(vals) < 2:
        return (vals[0], vals[0], vals[0]) if vals else (float("nan"),) * 3
    ms = sorted(statistics.median(rng.choices(vals, k=len(vals))) for _ in range(2000))
    return statistics.median(vals), ms[50], ms[1949]


def family(design):
    """Designs whose answers must be equal: all but the b-sup ones, and the b-sup ones of one share superseded."""
    return "-".join(design.split("-")[:3]) if design.startswith("b-sup") else "base"


def us(x):
    return f"{x / 1000:.1f}" if x < 1e7 else f"{x / 1e6:.0f}k"


def wrong_cells(cell):
    """V5: the cells whose answer differs from the answer of the other designs and arms.

    For every read query and node count, the answer checksums of the main repetitions of each (design, arm) are
    compared inside a family (the b-sup designs of one share superseded; every other design is one family). The
    answer of a family is the one a strict majority of its (design, arm) pairs gives; a pair with another answer,
    or a pair whose repetitions disagree among themselves, is wrong, and when no answer has a strict majority every
    pair of the family is wrong. Returns {(nodes, design, arm, query)}."""
    wrong = set()
    for q in READS:
        for nodes in sorted({k[1] for k in cell}):
            fams = defaultdict(dict)
            for k, v in cell.items():
                if k[0] == "main" and k[1] == nodes and k[4] == q and "checksum" in v:
                    fams[family(k[2])][(k[2], k[3])] = tuple(sorted(set(v["checksum"])))
            for fam in fams.values():
                top, n = Counter(fam.values()).most_common(1)[0]
                for dk, sm in fam.items():
                    if len(sm) != 1 or sm != top or n * 2 <= len(fam):
                        wrong.add((nodes, dk[0], dk[1], q))
    return wrong


def main(argv):
    path = argv[1]
    opt = {argv[i]: argv[i + 1] for i in range(2, len(argv) - 1, 2)}
    rows = [json.loads(line) for line in open(path)]
    rng = random.Random(429)
    cell = defaultdict(lambda: defaultdict(list))  # (group, nodes, design, arm, query) -> field -> per-rep values
    for r in rows:
        group = r["rep"].split("-")[0]
        key = (group, r["nodes"], r["design"], r["arm"], r["query"])
        for f in (
            "p50_ns",
            "p99_ns",
            "vm_steps",
            "fullscan_steps",
            "checksum",
            "first_query_ns",
            "file_bytes",
            "schema_objects",
            "peak_rss_kib",
            "file_bytes_after",
            "unsupported",
        ):
            if f in r:
                cell[key][f].append(r[f])
    out = []
    out.append("# graph-scale report (humemdb#429)\n")
    # V5
    wrong = wrong_cells(cell)
    out.append(
        f"V5 answers: {'all designs agree on every read query' if not wrong else 'WRONG: ' + str(sorted(wrong))}\n"
    )
    for arm in ("sql", "sqla", "hdb", "ladybug", "duckpgq"):
        for nodes in sorted({k[1] for k in cell}):
            qs = [
                q
                for q in READS + WRITES
                if any(k[0] == "main" and k[1] == nodes and k[3] == arm and k[4] == q for k in cell)
            ]
            if not qs:
                continue
            designs = sorted({k[2] for k in cell if k[1] == nodes and k[3] == arm and k[0] == "main"})
            out.append(
                f"\n## {arm} arm, {nodes} nodes: p50 / p99 in microseconds (median over repetitions, 95% interval of the p50), VM steps\n"
            )
            out.append("| query | " + " | ".join(designs) + " |")
            out.append("|---|" + "---|" * len(designs))
            for q in qs:
                cs = []
                for d in designs:
                    v = cell.get(("main", nodes, d, arm, q))
                    if not v:
                        cs.append("n/a")
                    elif "unsupported" in v:
                        cs.append("unsupported")
                    elif (nodes, d, arm, q) in wrong:
                        cs.append("wrong")
                    else:
                        m50, lo, hi = boot(v["p50_ns"], rng)
                        m99 = statistics.median(v["p99_ns"])
                        steps = statistics.median(v["vm_steps"])
                        cs.append(
                            f"{us(m50)} [{us(lo)}-{us(hi)}] / {us(m99)}" + (f", {int(steps)} st" if steps >= 0 else "")
                        )
                out.append(f"| {q} | " + " | ".join(cs) + " |")
            out.append(
                "\n| design | first query after open (us) | file MB | schema objects | peak RSS MB |\n|---|---|---|---|---|"
            )
            for d in designs:
                v = cell.get(("main", nodes, d, arm, "_meta"), {})
                e = cell.get(("main", nodes, d, arm, "_end"), {})
                if v:
                    out.append(
                        f"| {d} | {us(statistics.median(v['first_query_ns']))} | {statistics.median(v['file_bytes']) / 1e6:.1f} (after writes {statistics.median(e.get('file_bytes_after', [0])) / 1e6:.1f}) | {int(statistics.median(v['schema_objects']))} | {statistics.median(e.get('peak_rss_kib', [0])) / 1024:.0f} |"
                    )
    # V4
    out.append("\n## V4 A/A: main against aa, ratio of the median p50 (cells with a p50 of at least 100 us)\n")
    bad = []
    n_aa = 0
    for k, v in sorted(cell.items()):
        if k[0] != "aa" or "p50_ns" not in v:
            continue
        m = cell.get(("main",) + k[1:])
        if not m or "p50_ns" not in m:
            continue
        a, b = statistics.median(m["p50_ns"]), statistics.median(v["p50_ns"])
        if a >= 100_000:
            n_aa += 1
            if not 0.9 < b / a < 1.1:
                bad.append((k[1], k[2], k[3], k[4], round(b / a, 3)))
    out.append(f"{n_aa} cells compared; noisy (outside 0.90 to 1.10): {bad if bad else 'none'}\n")
    if "--growth" in opt:
        g = defaultdict(lambda: defaultdict(list))
        for line in open(opt["--growth"]):
            r = json.loads(line)
            key = (r["types"], r["design"])
            if r["query"] == "_meta":
                for f in ("schema_objects", "first_query_ns", "rss_open_to_first_kib"):
                    g[key][f].append(r[f])
            else:
                g[key][r["query"] + "_p50"].append(r["p50_ns"])
                g[key][r["query"] + "_p99"].append(r["p99_ns"])
                g[key][r["query"] + "_vm"].append(r["vm_steps"])
        out.append("\n## Type count: p50 / p99 in microseconds and VM steps per query, over a fixed number of nodes\n")
        out.append(
            "| types | design | objects | first query (us) | RSS KB | hop1 | hop2 | untyped, label known | untyped, every type | delete one node |"
        )
        out.append("|---|---|---|---|---|---|---|---|---|---|")
        for (t, d), v in sorted(g.items()):
            md = statistics.median

            def q(name):
                if not v.get(name + "_p50"):
                    return "n/a"
                return f"{us(md(v[name + '_p50']))} / {us(md(v[name + '_p99']))}, {int(md(v[name + '_vm']))} st"

            out.append(
                f"| {t} | {d} | {int(md(v['schema_objects']))} | {us(md(v['first_query_ns']))} | {int(md(v['rss_open_to_first_kib']))} | {q('hop1')} | {q('hop2')} | {q('any_label')} | {q('any_all')} | {q('delete')} |"
            )
    # V1 to V3
    out.append("\n## Validity\n")
    if "--env" in opt:
        env = open(opt["--env"]).read()
        counters = {
            when: {ln.split()[2]: ln.split(None, 3)[3] for ln in env.splitlines() if ln.startswith(f"throttle {when} ")}
            for when in ("start", "end")
        }
        start, end = counters["start"], counters["end"]
        grew = [cpu for cpu in start if cpu in end and start[cpu] != end[cpu]]
        unknown = [cpu for snap in (start, end) for cpu, v in snap.items() if "unknown" in v.split()]
        if not start or set(start) != set(end) or unknown:
            # a run needs both readings of every cpu, and a counter that could not be read compares nothing
            out.append(
                f"V2 throttle counters: not checked (start read {len(start)} cpus, end read {len(end)}, unreadable counters on {sorted(set(unknown))})"
            )
        else:
            out.append(
                f"V2 throttle counters: {'grew on ' + str(grew) if grew else 'did not grow'} ({len(start)} cpus read)"
            )
        dry = "dry 1" in env
        out.append(f"dry run: {dry}" + (" (measures nothing)" if dry else ""))
    if "--lanes" in opt:
        busy = [ln for ln in open(opt["--lanes"]).read().splitlines() if ln.startswith("busy:")]
        out.append(f"V3 lane check: {busy[-1] if busy else 'unreadable'}")
    print("\n".join(out))


if __name__ == "__main__":
    main(sys.argv)
