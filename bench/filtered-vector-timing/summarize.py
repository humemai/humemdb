"""Read the JSON of crates/humemdb/tests/filtered_vector_timing.rs and print the table and the verdict
of the rules in README.md (#160). The rules are written before any run; this file only applies them.

    uv run python -I -B bench/filtered-vector-timing/summarize.py out.json [--no-rules]

`--no-rules` is the smoke mode of CI: the file is parsed and the table printed, no rule is applied,
and nothing is a result.
"""

import json
import math
import sys

DRIFT_LIMIT = 0.10  # two rounds of one plan may differ by this much at 1 percent of rows passing
THRESHOLD_ROWS = 1000  # Options::search_scan_up_to, the value under test
TOLERANCE = 2.0  # the threshold stands when the crossover is within this factor of it


def main(path: str, rules: bool) -> int:
    d = json.load(open(path, encoding="utf-8"))
    shares, rows = d["shares"], d["rows_passing"]
    by_plan: dict[str, list[list[float]]] = {}
    for r in d["rounds"]:
        by_plan.setdefault(r["plan"], []).append(r["median_us"])
    if set(by_plan) != {"scan", "index"} or any(len(v) != 2 for v in by_plan.values()):
        print("INVALID: the rounds are not scan, index, index, scan")
        return 1
    pooled = {
        p: [(a + b) / 2 for a, b in zip(*v)] for p, v in by_plan.items()
    }
    print(f"{d['rows']} rows, {d['queries']} queries, timed={d['timed']}\n")
    print("| share | rows passing | scan us | index us | scan/index |")
    print("|---:|---:|---:|---:|---:|")
    for i, s in enumerate(shares):
        sc, ix = pooled["scan"][i], pooled["index"][i]
        print(f"| {s * 100:g}% | {rows[i]} | {sc:.0f} | {ix:.0f} | {sc / ix:.2f} |")
    if not rules:
        return 0
    if not d["timed"] or d["rows"] < 99000:
        print("\nINVALID: rule 1, a result needs 99,000 rows and HUMEMDB_FVT_TIMED=1")
        return 1
    i1 = shares.index(0.01)
    for p, v in by_plan.items():
        drift = abs(v[0][i1] - v[1][i1]) / min(v[0][i1], v[1][i1])
        print(f"\ndrift of {p} at 1 percent: {drift:.3f}")
        if drift > DRIFT_LIMIT:
            print("INVALID: rule 3, the two rounds of one plan differ by more than 10 percent")
            return 1
    # crossover in rows passing: the first share where scan is slower than index, interpolated in log
    cross = None
    for i in range(len(shares)):
        if pooled["scan"][i] > pooled["index"][i]:
            if i == 0:
                cross = float(rows[0])
            else:
                r0 = pooled["scan"][i - 1] / pooled["index"][i - 1]
                r1 = pooled["scan"][i] / pooled["index"][i]
                f = (0 - math.log(r0)) / (math.log(r1) - math.log(r0))
                cross = math.exp(math.log(rows[i - 1]) + f * (math.log(rows[i]) - math.log(rows[i - 1])))
            break
    if cross is None:
        print(f"\nVERDICT: the scan wins at every share up to {rows[-1]} rows; the threshold is too low")
        return 0
    ratio = cross / THRESHOLD_ROWS
    kept = 1 / TOLERANCE <= ratio <= TOLERANCE
    print(f"\ncrossover at about {cross:.0f} rows passing; threshold {THRESHOLD_ROWS}; ratio {ratio:.2f}")
    print("VERDICT:", "the threshold stands" if kept else f"set search_scan_up_to near {cross:.0f}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], "--no-rules" not in sys.argv))
