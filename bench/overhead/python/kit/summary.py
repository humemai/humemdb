"""Table of #575 from three runs of audit.py: uv run python summary.py [--prior prior.jsonl] RUN_DIR RUN_DIR RUN_DIR

Per (op, size): the HumemDB and sqlite3 median of every run, the median over the runs, the ratio of those medians, the
ratio of each run, and the run-to-run spread ((max - min) / median) of the ratio. With --prior, the ratio of the committed
run of #575 and the change. Every figure comes from results.jsonl; nothing is typed by hand."""

import json
import os
import statistics as st
import sys


def us(s):
    if s >= 1:
        return "%.2f s" % s
    if s >= 1e-3:
        return "%.2f ms" % (s * 1e3)
    return "%.1f µs" % (s * 1e6)


def load(path):
    out = {}
    for line in open(path):
        r = json.loads(line)
        out[(r["op"], r["size"])] = r
    return out


def main():
    args = sys.argv[1:]
    prior = {}
    if "--prior" in args:
        i = args.index("--prior")
        prior = load(args[i + 1])
        del args[i : i + 2]
    runs = [load(os.path.join(d, "results.jsonl")) for d in args]
    if len(runs) < 2:
        sys.exit("need at least two runs for a spread")
    keys = [k for k in runs[0] if all(k in r for r in runs) and runs[0][k].get("ratio") is not None]
    missing = [k for k in runs[0] if k not in keys]
    focus = ("cypher_create_node_in_txn", "cypher_unwind_create_10k")
    print(
        "Python overhead audit of #575 on %d runs (%s)\n"
        % (len(runs), ", ".join(os.path.basename(os.path.dirname(d.rstrip("/"))) for d in args))
    )
    print("| op | size | HumemDB median | sqlite3 median | ratio | ratio per run | spread | #575 ratio | change |")
    print("|---|---|---|---|---|---|---|---|---|")
    for k in sorted(keys, key=lambda k: (k[0] not in focus, k)):
        h = st.median(r[k]["hdb"]["median"] for r in runs)
        b = st.median(r[k]["base"]["median"] for r in runs)
        ratio = h / b
        per = [r[k]["hdb"]["median"] / r[k]["base"]["median"] for r in runs]
        spread = (max(per) - min(per)) / st.median(per)
        p = prior.get(k)
        pr = p["ratio"] if p and p.get("ratio") else None
        print(
            "| %s%s | %s | %s | %s | %.2f | %s | %.1f%% | %s | %s |"
            % (
                "**%s**" % k[0] if k[0] in focus else k[0],
                "",
                "{:,}".format(k[1]) if k[1] else "",
                us(h),
                us(b),
                ratio,
                " / ".join("%.2f" % x for x in per),
                spread * 100,
                "%.2f" % pr if pr else "",
                "%.2fx lower" % (pr / ratio) if pr and ratio < pr else ("%.2fx higher" % (ratio / pr) if pr else ""),
            )
        )
    if missing:
        print("\nOperations of run 1 missing from another run (left out): %s" % ", ".join("%s/%s" % k for k in missing))
    print(
        "\nSpread above 5%% in the ratio: %s"
        % (", ".join("%s/%s" % k for k in keys if _spread(runs, k) > 0.05) or "none")
    )


def _spread(runs, k):
    per = [r[k]["hdb"]["median"] / r[k]["base"]["median"] for r in runs]
    return (max(per) - min(per)) / st.median(per)


main()
