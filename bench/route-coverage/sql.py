"""The analytic SQL statements of the SQL extras count, on both engines: writes sql.jsonl."""

import collections
import json
import subprocess
import sys
import tempfile
import os
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path[:0] = [
    str(REPO / "docs/research/experiments/route-coverage"),
    str(REPO / "docs/research/experiments/sql-extras"),
]
import measure

BIN = os.environ["PROBE"]
OUT = Path("sql.jsonl")
st = measure.statements()
wanted = list(dict.fromkeys((measure.SCHEMA_OF[s["task"]], s["sql"]) for s in st))
found = {}
for layout in measure.LAYOUTS:
    for schema in measure.tasks.SCHEMAS:
        sqls = [q for sc, q in wanted if sc == schema]
        with tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR")) as tmp:
            tmp = Path(tmp)
            measure.build_db(tmp / "data.db", schema if layout == "own" else None)
            (tmp / "in.jsonl").write_text("".join(json.dumps({"key": i, "sql": q}) + "\n" for i, q in enumerate(sqls)))
            subprocess.run([BIN, tmp / "data.db", tmp / "in.jsonl", tmp / "out.jsonl"], check=True)
            out = [json.loads(l) for l in (tmp / "out.jsonl").read_text().splitlines()]
        assert len(out) == len(sqls)
        found.update({(layout, schema, sqls[o["key"]]): o for o in out})
duck = measure.duck(list(dict.fromkeys(q for (_, _, q), o in found.items() if "sqlite" in o)))
rows = []
for s in st:
    r = {"key": s["key"], "task": s["task"], "sql": s["sql"], "heavy": s["task"] not in measure.LOOKUP}
    for lay in measure.LAYOUTS:
        o = found[lay, measure.SCHEMA_OF[s["task"]], s["sql"]]
        if "sqlite" not in o:
            r["sqlite_error"] = o["sqlite_error"]
            continue
        v = {"engine": o.get("engine"), "reason": o.get("reason"), "forced_error": o.get("forced_error")}
        if o.get("engine") == "duckdb":
            v["vs"] = measure.judged(o["sqlite"], o["forced"], s["sql"])
        r[lay] = v
    if "sqlite_error" not in r:
        o = found["own", measure.SCHEMA_OF[s["task"]], s["sql"]]
        d = duck[s["sql"]]
        r["duck"] = "raises" if "error" in d else measure.judged(o["sqlite"], d["rows"], s["sql"])
    rows.append(r)
OUT.write_text("".join(json.dumps(r) + "\n" for r in rows))
ran = [r for r in rows if "sqlite_error" not in r]
heavy = [r for r in ran if r["heavy"]]
print("ran", len(ran), "heavy", len(heavy), "distinct heavy", len({r["sql"] for r in heavy}))
for lay in measure.LAYOUTS:
    for name, ks in (("heavy", heavy), ("all", ran)):
        a = [r for r in ks if r[lay]["engine"] == "duckdb"]
        print(
            lay,
            name,
            "allowed",
            len(a),
            f"{100 * len(a) / len(ks):.1f}%",
            collections.Counter(r[lay]["vs"] for r in a),
            "distinct",
            len({r["sql"] for r in a}),
        )
    print(lay, "forced errors", sum(bool(r[lay]["forced_error"]) for r in ran))
ref = [r for r in heavy if r["own"]["engine"] != "duckdb"]
print("refused heavy", len(ref), collections.Counter(r["duck"] for r in ref))
for reason, n in collections.Counter(r["own"]["reason"] or r["own"]["forced_error"] for r in ref).most_common():
    ex = [r for r in ref if (r["own"]["reason"] or r["own"]["forced_error"]) == reason]
    print(n, len({r["sql"] for r in ex}), sorted({r["task"] for r in ex}), reason)
