"""The allowed statements of sql.jsonl whose rows differ from SQLite as listed: is it the order alone?"""

import json
import subprocess
import sys
import tempfile
import os
import collections
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path[:0] = [
    str(REPO / "docs/research/experiments/route-coverage"),
    str(REPO / "docs/research/experiments/sql-extras"),
]
import measure

BIN = os.environ["PROBE"]
rows = [json.loads(l) for l in open("sql.jsonl")]
bad = [r for r in rows if "sqlite_error" not in r and r["own"].get("vs") not in (None, "same")]
print(len(bad), collections.Counter(r["task"] for r in bad), len({r["sql"] for r in bad}))
kinds = collections.Counter()
for r in {r["sql"]: r for r in bad}.values():
    schema = measure.SCHEMA_OF[r["task"]]
    with tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR")) as t:
        t = Path(t)
        measure.build_db(t / "d.db", schema)
        (t / "in").write_text(json.dumps({"key": 0, "sql": r["sql"]}) + "\n")
        subprocess.run([BIN, t / "d.db", t / "in", t / "out"], check=True)
        o = json.loads((t / "out").read_text())
    a, b = o["sqlite"], o["forced"]
    if sorted(map(json.dumps, a)) == sorted(map(json.dumps, b)):
        k = "row order only"
    elif measure.compare(a, b) == "same value":
        k = "same order, type or last digits"
    else:
        k = "order and type/digits"
    kinds[k] += 1
    diff = [(x, y) for x, y in zip(a, b) if x != y][:2]
    print(r["task"], k, len(a), len(b), "order by" in r["sql"].lower(), " ".join(r["sql"].split()), diff)
print(kinds)
