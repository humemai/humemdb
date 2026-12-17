"""Same-host before/after table of #575 from the ABBA runs of run_ab.sh:
uv run python summary.py [--prior prior.jsonl] RUN_DIR [RUN_DIR ...]

A RUN_DIR holds <op>-<pos>-<arm>/results.jsonl, pos 1..4, arm A (the commit of the #575 table) or B (current main), in the
order A, B, B, A. Every ratio is a same-process ratio (HumemDB median / sqlite3 median of the arm's own process). Per (op, size):
ratio under A and under B (HumemDB and sqlite3 medians of the two halves of an arm averaged first), B/A per run, the median B/A
and its spread over the runs ((max - min) / median), and the A/A spread of the two halves of an arm (|first - second| / mean of
the ratio, the largest over runs and arms). The verdict is "readable" when |B/A - 1| is larger than that half spread, every
run's B/A is on the same side of 1, and the run spread of B/A is smaller than |B/A - 1|; otherwise "unreadable" (a change
that is not larger than what the same wheel does against itself in one run is not claimed). The prior column is the committed
laptop run of #575, another host, shown for orientation only and never compared. Nothing is typed by hand."""

import glob
import json
import os
import statistics as st
import sys


def load(path):
    out = {}
    for line in open(path):
        r = json.loads(line)
        out[(r["op"], r["size"])] = r
    return out


def run_halves(d):
    """{(op, size): {arm: [(hdb, base), (hdb, base)]}} of one run directory, halves in pos order."""
    res = {}
    for p in sorted(glob.glob(os.path.join(d, "*-?-[AB]", "results.jsonl"))):
        parts = os.path.basename(os.path.dirname(p)).rsplit("-", 2)
        arm = parts[2]
        for k, r in load(p).items():
            if r.get("ratio") is None:
                continue
            res.setdefault(k, {}).setdefault(arm, []).append((r["hdb"]["median"], r["base"]["median"]))
    return res


def ratio(halves):
    return st.mean(h for h, _ in halves) / st.mean(b for _, b in halves)


def half_spread(halves):
    r = [h / b for h, b in halves]
    return abs(r[0] - r[1]) / st.mean(r)


def main():
    args = sys.argv[1:]
    prior = {}
    if "--prior" in args:
        i = args.index("--prior")
        prior = load(args[i + 1])
        del args[i : i + 2]
    runs = [run_halves(d) for d in args]
    if len(runs) < 2:
        sys.exit("need at least two runs for a spread")
    keys = [k for k in runs[0] if all(k in r and all(len(r[k].get(a, [])) == 2 for a in "AB") for r in runs)]
    focus = ("cypher_create_node_in_txn", "cypher_unwind_create_10k")
    print(
        "Python overhead audit of #575, wheel A (commit of the #575 table) against wheel B (current main), same host, ABBA, %d runs\n"
        % len(runs)
    )
    print(
        "| op | size | ratio A | ratio B | B/A per run | B/A median | run spread | A/A half spread | verdict | #575 ratio (other host, not compared) |"
    )
    print("|---|---|---|---|---|---|---|---|---|---|")
    for k in sorted(keys, key=lambda k: (k[0] not in focus, k)):
        ra = [ratio(r[k]["A"]) for r in runs]
        rb = [ratio(r[k]["B"]) for r in runs]
        ba = [b / a for a, b in zip(ra, rb)]
        med = st.median(ba)
        rspread = (max(ba) - min(ba)) / med
        half = max(half_spread(r[k][a]) for r in runs for a in "AB")
        same_side = all(x > 1 for x in ba) or all(x < 1 for x in ba)
        readable = same_side and abs(med - 1) > half and abs(med - 1) > rspread * med
        p = prior.get(k)
        print(
            "| %s | %s | %.2f | %.2f | %s | %.3f | %.1f%% | %.1f%% | %s | %s |"
            % (
                "**%s**" % k[0] if k[0] in focus else k[0],
                "{:,}".format(k[1]) if k[1] else "",
                st.median(ra),
                st.median(rb),
                " / ".join("%.3f" % x for x in ba),
                med,
                rspread * 100,
                half * 100,
                ("readable, %s" % ("lower" if med < 1 else "higher")) if readable else "unreadable",
                "%.2f" % p["ratio"] if p and p.get("ratio") else "",
            )
        )
    left = [k for k in runs[0] if k not in keys]
    if left:
        print("\nLeft out (not scored in both arms of every run): %s" % ", ".join("%s/%s" % k for k in left))


main()
