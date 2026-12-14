"""The table of a tasks gate folder (gate/<date>-<sha>/<model>/{first,heldout}), written from its files.

    uv run --no-project python gate_report.py gate/2026-12-14-458090f

Prints markdown: for each model that has a folder, the tasks right on the first try of each run, the
median, the other verdicts, and the cost and tokens from usage.jsonl. No figure is typed.
"""

import json
import statistics
import sys
from pathlib import Path

SETS = {"first": "first set", "heldout": "held-out set"}


def load(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def main():
    root = Path(sys.argv[1])
    for model_dir in sorted(p for p in root.iterdir() if p.is_dir()):
        rows, cost, tokens = [], 0.0, {"input": 0, "write": 0, "read": 0, "output": 0}
        calls = 0
        for key, label in SETS.items():
            score = json.loads((model_dir / key / "score.json").read_text())
            if sorted(score["runs"]) != ["1", "2", "3"]:
                sys.exit(f"{model_dir / key}: runs {sorted(score['runs'])}, the table needs runs 1, 2 and 3")
            runs = [score["runs"][r] for r in ("1", "2", "3")]
            others = {}
            for r in runs:
                for verdict, n in r["counts"].items():
                    if verdict != "pass":
                        others[verdict] = others.get(verdict, 0) + n
            total = runs[0]["total"]
            passed = [r["passed"] for r in runs]
            rows.append(
                f"| {label} ({total} tasks) | "
                + " | ".join(f"{p} of {total}" for p in passed)
                + f" | {int(statistics.median(passed))} of {total} | {score['task_gate']} | "
                + (", ".join(f"{v} {n}" for v, n in sorted(others.items())) or "none")
                + f" | {len(score['divergences'])} |"
            )
            for u in load(model_dir / key / "usage.jsonl"):
                calls += 1
                cost += u["cost_usd"]
                tokens["input"] += u["input_tokens"]
                tokens["write"] += u.get("cache_write_tokens", 0)
                tokens["read"] += u.get("cache_read_tokens", 0)
                tokens["output"] += u["output_tokens"]
        print(f"### {model_dir.name}\n")
        print("| set | run 1 | run 2 | run 3 | median | gate (80%) | other verdicts | divergences from Neo4j |")
        print("|---|---:|---:|---:|---:|---|---|---:|")
        print("\n".join(rows))
        print(
            f"\nCost: {cost:.2f} USD for the {calls} calls: {tokens['input']:,} uncached input tokens, "
            f"{tokens['write']:,} written to the cache, {tokens['read']:,} read from it, {tokens['output']:,} output tokens.\n"
        )


if __name__ == "__main__":
    main()
