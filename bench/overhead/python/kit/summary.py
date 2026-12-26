"""The one table of the speed test, sorted by ratio: uv run python summary.py RUN_DIR [RUN_DIR ...]

A RUN_DIR is one run of audit.py (it holds results.jsonl), or one audit-rN folder of the kit, which holds
<op>-<pos>-<arm>/results.jsonl: arm B, and with two commits also A, in the order A, B, B, A. Every ratio is a same-process ratio
(HumemDB median / sqlite3 median of the arm's own process). Per (op, size) the halves of an arm are averaged inside a run, and
the table holds the median over the runs. "slowest 5% from" is the 95th percentile: 5 of 100 calls took at least that long (with
the few repetitions of a bulk action it is the slowest one). An action above 3 times plain SQLite is marked.

With two commits the table is sorted by B and adds A: B/A per run, its median, and a verdict, "lower" or "higher" only when
|B/A - 1| is larger than the A/A half spread (how far the two halves of one wheel differ in one run), every run's B/A is on the
same side of 1, and the spread of B/A over the runs is smaller than |B/A - 1|. Nothing is typed by hand."""

import glob
import json
import os
import statistics as st
import sys

MARK = 3.0


def load_run(d):
    """{(op, size): {arm: [result line, ...]}} of one run directory, halves in pos order."""
    files = [
        (os.path.basename(os.path.dirname(p)).rsplit("-", 2)[2], p)
        for p in sorted(glob.glob(os.path.join(d, "*-?-[AB]", "results.jsonl")))
    ] or [("B", os.path.join(d, "results.jsonl"))]
    res = {}
    for arm, p in files:
        with open(p) as f:
            for line in f:
                r = json.loads(line)
                res.setdefault((r["op"], r["size"]), {}).setdefault(arm, []).append(r)
    return res


def mean(halves, side, stat):
    return st.mean(r[side][stat] for r in halves)


def ratio(halves):
    return mean(halves, "hdb", "median") / mean(halves, "base", "median")


def half_spread(halves):
    r = [x["hdb"]["median"] / x["base"]["median"] for x in halves]
    return (max(r) - min(r)) / st.mean(r)


def us(s):
    if s >= 1:
        return "%.2f s" % s
    if s >= 1e-3:
        return "%.2f ms" % (s * 1e3)
    return "%.1f µs" % (s * 1e6)


def compare(per_run):
    """The A side of one row: ratio A, B/A median, verdict."""
    ra = [ratio(r["A"]) for r in per_run]
    ba = [ratio(r["B"]) / a for r, a in zip(per_run, ra)]
    med = st.median(ba)
    spread = (max(ba) - min(ba)) / med
    half = max(half_spread(r[a]) for r in per_run for a in "AB")
    same_side = all(x > 1 for x in ba) or all(x < 1 for x in ba)
    readable = len(ba) > 1 and same_side and abs(med - 1) > half and abs(med - 1) > spread * med
    verdict = ("lower" if med < 1 else "higher") if readable else "unreadable"
    return "%.2f | %.3f | %s" % (st.median(ra), med, verdict)


def per_second(runs, k, arm, side, what):
    return st.median(st.mean(x["throughput"][side][what] for x in r[k][arm]) for r in runs)


def throughput(runs, keys, two):
    """The readers beside a writer: reads and writes per second of B (and of A), and SQLite's rate over HumemDB's."""
    keys = [k for k in keys if "throughput" in runs[0][k]["B"][0]]
    if not keys:
        return
    head = ["action", "what", "HumemDB per second", "SQLite per second", "SQLite / HumemDB", "above 3 times"]
    head += ["HumemDB A per second"] if two else []
    print("\n| %s |" % " | ".join(head))
    print("|%s" % ("---|" * len(head)))
    for k in keys:
        for what in ("reads_s", "writes_s"):
            rate = [per_second(runs, k, "B", side, what) for side in ("hdb", "sqlite3")]
            if not rate[1]:  # no writer in this case
                continue
            x = rate[1] / rate[0] if rate[0] else float("inf")
            mark = "**yes**" if x > MARK else ""
            before = " %.0f |" % per_second(runs, k, "A", "hdb", what) if two else ""
            print("| %s | %s | %.0f | %.0f | %.2f | %s |%s" % (k[0], what[:-2], *rate, x, mark, before))


def main():
    runs = [load_run(d) for d in sys.argv[1:]]
    if not runs:
        sys.exit(__doc__)
    every = dict.fromkeys(k for r in runs for k in r)  # in the order first seen
    arms = sorted({a for r in runs for halves in r.values() for a in halves})
    halves = 2 if arms == ["A", "B"] else 1  # A, B, B, A: two passes of each wheel
    keys = [k for k in every if all(len(r.get(k, {}).get(a, [])) == halves for r in runs for a in arms)]
    rows = []
    for k in keys:
        b = [r[k]["B"] for r in runs]
        cells = [
            us(st.median(mean(h, side, stat) for h in b)) for side in ("hdb", "base") for stat in ("median", "p95")
        ]
        if b[0][0].get("plain") == "bundled":
            cells[2] += " (bundled)"
        rows.append((st.median(ratio(h) for h in b), k, b[0][0].get("group", ""), cells, [r[k] for r in runs]))
    rows.sort(key=lambda row: -row[0])
    two = arms == ["A", "B"]
    head = ["action", "group", "size", "HumemDB median", "slowest 5% from", "SQLite median", "slowest 5% from", "ratio"]
    head += ["above 3 times"] + (["ratio A", "B/A", "verdict"] if two else [])
    print(
        "%d run(s), %d actions, %d above 3 times plain SQLite by latency\n"
        % (len(runs), len(rows), sum(r[0] > MARK for r in rows))
    )
    print(
        "(bundled): that plain side is SQL on the SQLite inside HumemDB, the one that has vector_distance, not the stdlib sqlite3.\n"
    )
    print("| %s |" % " | ".join(head))
    print("|%s" % ("---|" * len(head)))
    for x, (op, size), group, cells, per_run in rows:
        line = [op, group, "{:,}".format(size) if size else "", *cells, "%.2f" % x, "**yes**" if x > MARK else ""]
        before = " %s |" % compare(per_run) if two else ""
        if two and cells[2].endswith("(bundled)"):
            # the plain side runs on each wheel's own SQLite, so B/A says nothing about HumemDB alone
            before = before.rsplit("|", 2)[0] + "| own plain side |"
        print("| %s |%s" % (" | ".join(line), before))
    throughput(runs, keys, two)
    left = [k for k in every if k not in keys]
    if left:
        print("\nLeft out (not scored in every arm of every run): %s" % ", ".join("%s/%s" % k for k in left))


main()
