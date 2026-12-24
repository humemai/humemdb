"""Read the JSON of crates/humemdb/tests/filtered_vector_timing.rs and print the table and the verdict
of the rules in README.md (#160). The rules are written before any run; this file only applies them.

    uv run python -I -B bench/filtered-vector-timing/summarize.py out.json [more.json] [--no-rules]
    uv run python -I -B bench/filtered-vector-timing/summarize.py --decided run1.json run2.json

`--no-rules` is the smoke mode of CI: the file is parsed and the table printed, no rule is applied,
and nothing is a result.

After the report of each file comes a separate table (Amendment 2 of README.md): at each share, a
plan is the faster one when its slowest round is below the fastest round of the other plan in every
file given. It does not change the verdict of a file. `--decided` prints that table alone.
"""

import json
import math
import sys

DRIFT_LIMIT = 0.10  # two rounds of one plan may differ by this much at 1 percent of rows passing
# the value of Options::search_scan_up_to under test in the registered runs, not today's default (Amendment 2)
THRESHOLD_ROWS = 1000
TOLERANCE = 2.0  # the threshold stands when the crossover is within this factor of it


def decided(paths: list[str]) -> int:
    runs = [json.load(open(p, encoding="utf-8")) for p in paths]
    first = runs[0]
    for p, d in zip(paths, runs):
        if not d["timed"] or d["rows"] < 99000:
            print(f"not decided: {p} is not a result (rule 1)")
            return 1
        if any(d[k] != first[k] for k in ("rows", "queries", "dim", "k", "shares", "rows_passing")):
            print(f"not decided: {p} and {paths[0]} are not runs of one design")
            return 1
        if sorted(r["plan"] for r in d["rounds"]) != ["index", "index", "scan", "scan"]:
            print(f"not decided: {p} does not hold two rounds of each plan")
            return 1
    if len(paths) == 1:
        print("One run only: Amendment 2 decides from every run, so this table alone decides nothing.")
    names = [p.rsplit("/", 1)[-1].removesuffix(".json") for p in paths]
    print("Median query time of a round, in us. Each cell is the two rounds of one plan in one run.\n")
    head = [f"{n} {plan}" for n in names for plan in ("scan", "index")]
    print("| share | rows passing | " + " | ".join(head) + " | faster in every run |")
    print("|---:|---:|" + "---:|" * len(head) + "---|")
    for i, share in enumerate(first["shares"]):
        cells, winners = [], set()
        for d in runs:
            t = {p: [r["median_us"][i] for r in d["rounds"] if r["plan"] == p] for p in ("scan", "index")}
            cells += [", ".join(f"{v:.0f}" for v in t[p]) for p in ("scan", "index")]
            if max(t["scan"]) < min(t["index"]):
                winners.add("scan")
            elif max(t["index"]) < min(t["scan"]):
                winners.add("index")
            else:
                winners.add("not decided")
        winner = winners.pop() if len(winners) == 1 else "not decided"
        row = [f"{share * 100:g}%", str(first["rows_passing"][i]), *cells, winner]
        print("| " + " | ".join(row) + " |")
    return 0


def main(path: str, rules: bool) -> int:
    d = json.load(open(path, encoding="utf-8"))
    shares, rows = d["shares"], d["rows_passing"]
    by_plan: dict[str, list[list[float]]] = {}
    for r in d["rounds"]:
        by_plan.setdefault(r["plan"], []).append(r["median_us"])
    if set(by_plan) != {"scan", "index"} or any(len(v) != 2 for v in by_plan.values()):
        print("INVALID: the rounds are not scan, index, index, scan")
        return 1
    pooled = {p: [(a + b) / 2 for a, b in zip(*v)] for p, v in by_plan.items()}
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
    files = [a for a in sys.argv[1:] if not a.startswith("--")]
    if not files:
        print(__doc__, file=sys.stderr)
        sys.exit(2)
    if "--decided" in sys.argv:
        sys.exit(decided(files))
    rules = "--no-rules" not in sys.argv
    status = 0
    for f in files:
        if len(files) > 1:
            print(f"\n## {f}\n")
        status = max(status, main(f, rules))
    if rules:
        print()
        decided(files)
    sys.exit(status)
