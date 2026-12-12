"""Apply the pre-registered rule of the Ctrl-C figure (#468) to the result of ctrlc.py.

    python -I ctrlc_score.py OUT.json [--no-rules]

Rule 1: the run has at least 100 repetitions, and each shape has at least 95 figures out of them (a statement that ended without the
signal is no figure). Rule 2: the stop holds when the p99 over the figures is at most 100 ms, and the
report says the p50 and the maximum. A shape over 100 ms is reported as it is. Exit 0 when both
shapes hold, 1 when a shape does not hold or has too few figures, 2 on usage.
"""

import json
import sys

args = [a for a in sys.argv[1:] if not a.startswith("--")]
if len(args) != 1:
    print(__doc__)
    sys.exit(2)
r = json.load(open(args[0]))
print(
    f"humemdb sqlite {r['humemdb_sqlite']}, Python {r['python']}, GIL enabled {r['gil_enabled']}, {r['reps']} repetitions per shape\n"
)
print("| shape | figures | p50 ms | p99 ms | max ms | verdict |\n|---|---:|---:|---:|---:|---|")
bad = False
for name, v in r["results"].items():
    if "--no-rules" in sys.argv:
        verdict = "no rules (smoke)"
    elif r["reps"] < 100 or v["n"] < 0.95 * r["reps"]:
        verdict, bad = "TOO FEW FIGURES", True
    elif v["p99_ms"] <= 100:
        verdict = "holds"
    else:
        verdict, bad = "does not hold", True

    def f(x):
        return "N/A" if x is None else f"{x:.2f}"

    print(f"| {name} | {v['n']} | {f(v['p50_ms'])} | {f(v['p99_ms'])} | {f(v['max_ms'])} | {verdict} |")
sys.exit(1 if bad else 0)
