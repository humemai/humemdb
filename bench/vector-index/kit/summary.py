"""`summary.py FOLDER...`, one folder per round: the median of the rounds for each measured number, B/A, and every run."""

import json
import statistics
import sys
from pathlib import Path

# counts that say how a number was taken, not what was measured
NOTES = {"queries", "ops", "searches"}


def main():
    cells = {}
    rounds = sys.argv[1:]
    for r, folder in enumerate(rounds):
        lines = (Path(folder) / "rows.jsonl").read_text().splitlines()
        if not lines:
            sys.exit(f"no rows in {folder}")
        for line in lines:
            row = json.loads(line)
            key = " ".join(f"{k}={v}" for k, v in row["key"].items())
            for name, value in row["val"].items():
                if name in NOTES:
                    continue
                arms = cells.setdefault(row["cell"], {}).setdefault((key, name), {})
                arms.setdefault(row["arm"], [None] * len(rounds))[r] = value
    print(f"# Vector index: A = HumemDB 0.7.0, B = the new index ({len(rounds)} round(s), medians)\n")
    print("Times in ms or s and sizes in MB (10^6 bytes), as the name of the number says. recall and same_share are shares of 1.")
    for cell, lines in cells.items():
        print(f"\n## {cell}\n\n| case | number | A | B | B/A | A runs | B runs |\n|---|---|---|---|---|---|---|")
        for (key, name), arms in lines.items():
            med, runs = {}, {}
            for arm in ("A", "B"):
                have = [v for v in arms.get(arm, []) if v is not None]
                med[arm] = statistics.median(have) if have else None
                runs[arm] = ", ".join("missing" if v is None else f"{v:g}" for v in arms.get(arm, []))
            ratio = f"{med['B'] / med['A']:.3f}" if med["A"] and med["B"] is not None else ""
            shown = {arm: "" if v is None else f"{v:g}" for arm, v in med.items()}
            print(f"| {key} | {name} | {shown['A']} | {shown['B']} | {ratio} | {runs['A']} | {runs['B']} |")


main()
