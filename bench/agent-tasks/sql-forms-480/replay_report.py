"""Pass counts of a replay file (replay_a_on_humemdb.py), per documentation arm, by task kind: a table in Markdown."""

import json
import sys
from collections import Counter

rows = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8")]
print("| arm | all | search | index |\n|---|---|---|---|")
for docs, label in (("docs", "with the short reference"), ("none", "without it")):
    sel = [r for r in rows if r["docs"] == docs]

    def n(op=None):
        s = [r for r in sel if op in (None, r["op"])]
        return f"{sum(r['verdict'] == 'right' for r in s)}/{len(s)}"

    print(f"| {label} | {n()} | {n('search')} | {n('index')} |")
print("\nFailures:")
for r in rows:
    if r["verdict"] != "right":
        print(f"- {r['task_id']} run {r['run']} {r['model']}: {r['verdict']}: {r['detail']} | {r['statements']}")
